//! Replicated columns: the server sends the results of `JOIN`, `ARRAY JOIN`
//! and the captures of lambdas as indexes into distinct rows (revision
//! 54482, `enable_lazy_columns_replication`), and Nullable columns of mostly
//! NULLs sparse (54483).

#![cfg(feature = "tokio_io")]

use std::env;

use clickhouse_rs::{types::Block, ClientHandle, Pool};
use futures_util::TryStreamExt;

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

async fn blocks(client: &mut ClientHandle, query: &str) -> Vec<Block> {
    client
        .query(query)
        .stream_blocks()
        .try_collect()
        .await
        .unwrap()
}

#[tokio::test]
async fn test_join_results() {
    let mut client = client().await;
    for table in ["replicated_left", "replicated_right"] {
        client
            .execute(format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
    }
    client
        .execute(
            "CREATE TABLE replicated_left (
                id UInt32, name String, lc LowCardinality(String), tags Array(UInt8),
                t DateTime64(3, 'UTC'), n Nullable(Int64), u UUID
            ) ENGINE = Memory",
        )
        .await
        .unwrap();
    client
        .execute("CREATE TABLE replicated_right (id UInt32, k UInt8) ENGINE = Memory")
        .await
        .unwrap();
    // Forty left rows of four keys, nine right rows of three: the left side
    // is probed, and each of its rows with a key 0-2 comes three times.
    client
        .execute(
            "INSERT INTO replicated_left SELECT number, concat(repeat('x', 64), toString(number)), \
             concat('lc', toString(number % 4)), range(number % 4 + 20), \
             fromUnixTimestamp64Milli(toInt64(number) - 1, 'UTC'), \
             if(number % 4 = 1, NULL, -toInt64(number)), generateUUIDv4(number) \
             FROM numbers(40)",
        )
        .await
        .unwrap();
    client
        .execute("INSERT INTO replicated_right SELECT number % 3, number FROM numbers(9)")
        .await
        .unwrap();

    let query = "SELECT l.id AS id, l.name AS name, l.lc AS lc, l.tags AS tags, \
                 toUnixTimestamp64Milli(l.t) AS t, l.n AS n, l.u AS u, toString(l.u) AS u_text \
                 FROM replicated_left AS l LEFT JOIN replicated_right AS r ON l.id % 4 = r.id";
    type Row = (u32, String, String, Vec<u8>, i64, Option<i64>);
    let mut got: Vec<Row> = Vec::new();
    for block in blocks(&mut client, query).await {
        for row in 0..block.row_count() {
            got.push((
                block.get(row, "id").unwrap(),
                block.get(row, "name").unwrap(),
                block.get(row, "lc").unwrap(),
                block.get(row, "tags").unwrap(),
                block.get(row, "t").unwrap(),
                block.get(row, "n").unwrap(),
            ));
            let u: uuid::Uuid = block.get(row, "u").unwrap();
            let u_text: String = block.get(row, "u_text").unwrap();
            assert_eq!(u.to_string(), u_text);
        }
    }
    // Unsorted on the server, which would expand them.
    got.sort_by_key(|row| row.0);
    let mut expected: Vec<Row> = Vec::new();
    for id in 0..40_u32 {
        let key = id % 4;
        let n = (key != 1).then_some(-i64::from(id));
        let row: Row = (
            id,
            format!("{}{id}", "x".repeat(64)),
            format!("lc{key}"),
            (0..key as u8 + 20).collect(),
            i64::from(id) - 1,
            n,
        );
        expected.extend(std::iter::repeat_n(row, if key == 3 { 1 } else { 3 }));
    }
    assert_eq!(got, expected);

    // The right side of a RIGHT JOIN, Nullable with join_use_nulls.
    let query = "SELECT r.k AS k, l.name AS name FROM replicated_left AS l \
                 RIGHT JOIN replicated_right AS r ON l.id = r.id \
                 SETTINGS join_use_nulls = 1";
    let mut got: Vec<(u8, Option<String>)> = Vec::new();
    for block in blocks(&mut client, query).await {
        for row in 0..block.row_count() {
            got.push((
                block.get(row, "k").unwrap(),
                block.get(row, "name").unwrap(),
            ));
        }
    }
    got.sort();
    let expected: Vec<(u8, Option<String>)> = (0..9)
        .map(|k| (k, Some(format!("{}{}", "x".repeat(64), k % 3))))
        .collect();
    assert_eq!(got, expected);

    for table in ["replicated_left", "replicated_right"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

#[tokio::test]
async fn test_join_results_round_trip() {
    // Replicated columns of every shape, read and inserted back: the server
    // finds the same rows, also a map's duplicate keys.
    let mut client = client().await;
    for table in ["round_left", "round_right", "round_copy"] {
        client
            .execute(format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
    }
    let columns = "id UInt32, dts Array(DateTime('UTC')), m Map(String, UInt8), \
                   n Nullable(String), sa SimpleAggregateFunction(anyLast, String)";
    for table in ["round_left", "round_copy"] {
        client
            .execute(format!("CREATE TABLE {table} ({columns}) ENGINE = Memory"))
            .await
            .unwrap();
    }
    client
        .execute("CREATE TABLE round_right (id UInt32) ENGINE = Memory")
        .await
        .unwrap();
    client
        .execute(
            "INSERT INTO round_left SELECT number, \
             [toDateTime(number, 'UTC'), toDateTime(number * 1000, 'UTC')], \
             map(concat('k', toString(number % 3)), number, concat('k', toString(number % 3)), number + 1), \
             if(number % 3 = 0, NULL, repeat('n', 50)), repeat('a', number + 40) \
             FROM numbers(40)",
        )
        .await
        .unwrap();
    client
        .execute("INSERT INTO round_right SELECT number % 3 FROM numbers(9)")
        .await
        .unwrap();

    let select = "SELECT l.id AS id, l.dts AS dts, l.m AS m, l.n AS n, l.sa AS sa \
                  FROM round_left AS l LEFT JOIN round_right AS r ON l.id % 4 = r.id";
    let mut rows = 0;
    for block in blocks(&mut client, select).await {
        rows += block.row_count();
        client.insert("round_copy", block).await.unwrap();
    }
    assert_eq!(rows, 100);

    let hash = "sum(cityHash64(id, dts, m, n, sa)) AS h, sum(length(mapKeys(m))) AS keys";
    let copied = client
        .query(format!("SELECT {hash} FROM round_copy"))
        .fetch_all()
        .await
        .unwrap();
    let original = client
        .query(format!("SELECT {hash} FROM ({select})"))
        .fetch_all()
        .await
        .unwrap();
    let (h1, k1): (Option<u64>, u64) =
        (copied.get(0, "h").unwrap(), copied.get(0, "keys").unwrap());
    let (h2, k2): (Option<u64>, u64) = (
        original.get(0, "h").unwrap(),
        original.get(0, "keys").unwrap(),
    );
    assert!(h1.is_some());
    assert_eq!(k1, 200, "two keys a row, the same one twice");
    assert_eq!((h1, k1), (h2, k2));

    for table in ["round_left", "round_right", "round_copy"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

#[tokio::test]
async fn test_array_join_and_lambdas() {
    let mut client = client().await;
    // The other columns of ARRAY JOIN repeat for every element.
    let query = "SELECT s, x, n FROM (SELECT concat('s', toString(number)) AS s, \
                 range(number + 1) AS arr, toNullable(number) AS n FROM numbers(3)) \
                 ARRAY JOIN arr AS x ORDER BY s, x";
    let mut got: Vec<(String, u64, Option<u64>)> = Vec::new();
    for block in blocks(&mut client, query).await {
        for row in 0..block.row_count() {
            got.push((
                block.get(row, "s").unwrap(),
                block.get(row, "x").unwrap(),
                block.get(row, "n").unwrap(),
            ));
        }
    }
    let expected: Vec<(String, u64, Option<u64>)> =
        [(0, 0), (1, 0), (1, 1), (2, 0), (2, 1), (2, 2)]
            .into_iter()
            .map(|(s, x)| (format!("s{s}"), x, Some(s)))
            .collect();
    assert_eq!(got, expected);

    // A lambda's captures.
    let query = "SELECT arrayMap(x -> concat(s, toString(x)), [1, 2]) AS a FROM \
                 (SELECT concat('v', toString(number)) AS s FROM numbers(2)) ORDER BY a";
    let mut got: Vec<Vec<String>> = Vec::new();
    for block in blocks(&mut client, query).await {
        for row in 0..block.row_count() {
            got.push(block.get(row, "a").unwrap());
        }
    }
    assert_eq!(got, [vec!["v01", "v02"], vec!["v11", "v12"]]);
}

#[tokio::test]
async fn test_sparse_nullable_columns() {
    let mut client = client().await;
    // MergeTree keeps Nullable columns sparse only with this setting, where
    // the server has it.
    let block = client
        .query("SELECT count() AS c FROM system.merge_tree_settings WHERE name = 'nullable_serialization_version'")
        .fetch_all()
        .await
        .unwrap();
    let known: u64 = block.get(0, "c").unwrap();
    let allow = if known > 0 {
        ", nullable_serialization_version = 'allow_sparse'"
    } else {
        ""
    };
    client
        .execute("DROP TABLE IF EXISTS sparse_nullable")
        .await
        .unwrap();
    client
        .execute(format!(
            "CREATE TABLE sparse_nullable (id UInt32, n Nullable(UInt64), s Nullable(String))
             ENGINE = MergeTree ORDER BY id
             SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5{allow}"
        ))
        .await
        .unwrap();
    client
        .execute(
            "INSERT INTO sparse_nullable SELECT number, \
             if(number % 100 = 7, number, NULL), if(number % 100 = 7, toString(number), NULL) \
             FROM numbers(10000)",
        )
        .await
        .unwrap();
    let mut count = 0_u32;
    let query = "SELECT id, n, s FROM sparse_nullable ORDER BY id";
    for block in blocks(&mut client, query).await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            let n: Option<u64> = block.get(row, "n").unwrap();
            let s: Option<String> = block.get(row, "s").unwrap();
            let set = id % 100 == 7;
            assert_eq!(n, set.then_some(u64::from(id)), "row {id}");
            assert_eq!(s, set.then(|| id.to_string()), "row {id}");
            count += 1;
        }
    }
    assert_eq!(count, 10_000);
    client.execute("DROP TABLE sparse_nullable").await.unwrap();
}
