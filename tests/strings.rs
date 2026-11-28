//! String columns in both directions. From revision 54492 the server sends
//! and expects every String, also inside Nullable, Array, Map and
//! SimpleAggregateFunction, as the end offsets of its rows and then all its
//! bytes; a LowCardinality dictionary keeps a length before each string.

#![cfg(feature = "tokio_io")]

use std::{collections::HashMap, env};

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

/// A hash of every row of `table` with its NULLs, summed, and the row
/// count, both by the server.
async fn digest(client: &mut ClientHandle, table: &str) -> (u64, u64) {
    let block = client
        .query(format!(
            "SELECT sum(cityHash64(toString(tuple(*)))) AS h, count() AS c FROM {table}"
        ))
        .fetch_all()
        .await
        .unwrap();
    (block.get(0, "h").unwrap(), block.get(0, "c").unwrap())
}

const COLUMNS: &str = "id UInt32, s String, n Nullable(String), a Array(String), \
                       aa Array(Array(String)), m Map(String, Array(String)), \
                       lc LowCardinality(String), \
                       sa SimpleAggregateFunction(anyLast, String), f FixedString(3)";

#[tokio::test]
async fn test_strings_round_trip() {
    let mut client = client().await;
    for table in ["strings_source", "strings_copy"] {
        client
            .execute(format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
        client
            .execute(format!("CREATE TABLE {table} ({COLUMNS}) ENGINE = Memory"))
            .await
            .unwrap();
    }
    // Empty strings, zero bytes, multibyte text and a few strings of more
    // than a MiB among short ones.
    client
        .execute(
            "INSERT INTO strings_source SELECT number, \
             if(number % 7 = 0, '', concat('s', toString(number), '\\0é')), \
             if(number % 3 = 0, NULL, repeat('x', number % 5)), \
             arrayMap(j -> concat('a', toString(number), '-', toString(j)), range(number % 4)), \
             [range(number % 2), []]::Array(Array(String)), \
             map(concat('k', toString(number % 3)), [toString(number), '']), \
             concat('lc', toString(number % 10)), \
             if(number % 500 = 1, concat(repeat('z', 1000000), repeat('y', 500000)), toString(number)), \
             substring(concat(toString(number), 'abc'), 1, 3) \
             FROM numbers(3000)",
        )
        .await
        .unwrap();

    // What the client reads is what the server has.
    let mut rows = 0;
    for block in blocks(&mut client, "SELECT * FROM strings_source").await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            let s: String = block.get(row, "s").unwrap();
            let expected = if id.is_multiple_of(7) {
                String::new()
            } else {
                format!("s{id}\0é")
            };
            assert_eq!(s, expected, "row {id}");
            let n: Option<String> = block.get(row, "n").unwrap();
            assert_eq!(
                n,
                (!id.is_multiple_of(3)).then(|| "x".repeat(id as usize % 5))
            );
            let a: Vec<String> = block.get(row, "a").unwrap();
            let expected: Vec<String> = (0..id % 4).map(|j| format!("a{id}-{j}")).collect();
            assert_eq!(a, expected, "row {id}");
            let lc: String = block.get(row, "lc").unwrap();
            assert_eq!(lc, format!("lc{}", id % 10));
            let sa: String = block.get(row, "sa").unwrap();
            let expected = if id % 500 == 1 {
                "z".repeat(1_000_000) + &"y".repeat(500_000)
            } else {
                id.to_string()
            };
            assert_eq!(sa, expected, "row {id}");
            rows += 1;
        }
    }
    assert_eq!(rows, 3000);

    // Written back, the server finds the same rows.
    for block in blocks(&mut client, "SELECT * FROM strings_source").await {
        client.insert("strings_copy", block).await.unwrap();
    }
    let source = digest(&mut client, "strings_source").await;
    assert_eq!(source.1, 3000);
    assert_eq!(digest(&mut client, "strings_copy").await, source);

    for table in ["strings_source", "strings_copy"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

#[tokio::test]
async fn test_strings_from_rust() {
    let mut client = client().await;
    let columns = "id UInt32, s String, n Nullable(String), a Array(String), \
                   m Map(String, UInt32), lc LowCardinality(String)";
    for table in ["strings_rust", "strings_sql"] {
        client
            .execute(format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
        client
            .execute(format!("CREATE TABLE {table} ({columns}) ENGINE = Memory"))
            .await
            .unwrap();
    }
    let rows = 1000_u32;
    let ids: Vec<u32> = (0..rows).collect();
    let block = Block::new()
        .column("id", ids.clone())
        .column(
            "s",
            ids.iter()
                .map(|i| {
                    if i.is_multiple_of(5) {
                        String::new()
                    } else {
                        format!("s{i}")
                    }
                })
                .collect::<Vec<_>>(),
        )
        .column(
            "n",
            ids.iter()
                .map(|i| (!i.is_multiple_of(3)).then(|| "n".repeat(*i as usize % 4)))
                .collect::<Vec<_>>(),
        )
        .column(
            "a",
            ids.iter()
                .map(|i| (0..i % 3).map(|j| format!("{i}.{j}")).collect::<Vec<_>>())
                .collect::<Vec<_>>(),
        )
        .column(
            "m",
            ids.iter()
                .map(|i| HashMap::from([(format!("k{}", i % 2), *i)]))
                .collect::<Vec<_>>(),
        )
        .column(
            "lc",
            ids.iter()
                .map(|i| format!("lc{}", i % 7))
                .collect::<Vec<_>>(),
        );
    client.insert("strings_rust", block).await.unwrap();
    client
        .execute(format!(
            "INSERT INTO strings_sql SELECT number, \
             if(number % 5 = 0, '', concat('s', toString(number))), \
             if(number % 3 = 0, NULL, repeat('n', number % 4)), \
             arrayMap(j -> concat(toString(number), '.', toString(j)), range(number % 3)), \
             map(concat('k', toString(number % 2)), toUInt32(number)), \
             concat('lc', toString(number % 7)) \
             FROM numbers({rows})"
        ))
        .await
        .unwrap();
    let sql = digest(&mut client, "strings_sql").await;
    assert_eq!(sql.1, u64::from(rows));
    assert_eq!(digest(&mut client, "strings_rust").await, sql);

    for table in ["strings_rust", "strings_sql"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}
