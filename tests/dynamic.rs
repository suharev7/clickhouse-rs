//! `Dynamic` columns: a value of any type or NULL in each row, read as an
//! `Option` of the row's type, written back with their types, inserted from
//! a column of one type, a Variant or a Dynamic of another limit, and
//! gathered from replicated results.

#![cfg(feature = "tokio_io")]

use std::env;

use chrono::{NaiveDate, TimeZone};
use chrono_tz::Tz;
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

async fn recreate(client: &mut ClientHandle, table: &str, columns: &str) {
    client
        .execute(format!("DROP TABLE IF EXISTS {table}"))
        .await
        .unwrap();
    client
        .execute(format!("CREATE TABLE {table} ({columns}) ENGINE = Memory"))
        .await
        .unwrap();
}

/// A hash of the rows of `query` with the types of their values, summed,
/// and the row count; `types` are the expressions of the types.
async fn digest(client: &mut ClientHandle, query: &str, types: &str) -> (u64, u64) {
    let block = client
        .query(format!(
            "SELECT sum(cityHash64(toString(tuple(*)), {types})) AS h, count() AS c \
             FROM ({query})"
        ))
        .fetch_all()
        .await
        .unwrap();
    (block.get(0, "h").unwrap(), block.get(0, "c").unwrap())
}

async fn drop_tables(client: &mut ClientHandle, tables: &[&str]) {
    for table in tables {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

const COLUMNS: &str = "id UInt32, d Dynamic, ad Array(Dynamic), md Map(String, Dynamic), \
                       d2 Dynamic(max_types=2)";

const TYPES: &str = "dynamicType(d), toString(arrayMap(x -> dynamicType(x), ad)), \
                     dynamicType(md['k']), dynamicType(d2)";

/// The row `id` of `dynamic_source`: a string, a number, an array, a date or
/// NULL, and Dynamics in an array and a map.
const VALUES: &str = "SELECT number, \
                      multiIf(number % 5 = 0, concat('s', toString(number))::Dynamic, \
                              number % 5 = 1, number::Dynamic, \
                              number % 5 = 2, range(number % 4)::Array(UInt8)::Dynamic, \
                              number % 5 = 3, (toDate('2020-01-01') + number)::Dynamic, \
                              NULL::Dynamic), \
                      [number::Dynamic, toString(number)::Dynamic, NULL::Dynamic], \
                      map('k', if(number % 2 = 0, number::Dynamic, toFloat64(number)::Dynamic)), \
                      if(number % 2 = 0, toInt8(number % 100)::Dynamic, 'x'::Dynamic) \
                      FROM numbers(2000)";

#[tokio::test]
async fn test_dynamic_round_trip() {
    let mut client = client().await;
    for table in ["dynamic_source", "dynamic_copy"] {
        recreate(&mut client, table, COLUMNS).await;
    }
    client
        .execute(format!("INSERT INTO dynamic_source {VALUES}"))
        .await
        .unwrap();

    let mut rows = 0;
    for block in blocks(&mut client, "SELECT * FROM dynamic_source").await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            match id % 5 {
                0 => {
                    let s: Option<String> = block.get(row, "d").unwrap();
                    assert_eq!(s, Some(format!("s{id}")));
                }
                1 => {
                    let n: Option<u64> = block.get(row, "d").unwrap();
                    assert_eq!(n, Some(u64::from(id)));
                }
                2 => {
                    let a: Option<Vec<u8>> = block.get(row, "d").unwrap();
                    assert_eq!(a, Some((0..(id % 4) as u8).collect()));
                }
                3 => {
                    let date: Option<NaiveDate> = block.get(row, "d").unwrap();
                    let first = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();
                    assert_eq!(date, Some(first + chrono::Days::new(u64::from(id))));
                }
                _ => {
                    let none: Option<String> = block.get(row, "d").unwrap();
                    assert_eq!(none, None);
                }
            }
            if id.is_multiple_of(2) {
                let n: Option<i8> = block.get(row, "d2").unwrap();
                assert_eq!(n, Some((id % 100) as i8));
            } else {
                let s: Option<String> = block.get(row, "d2").unwrap();
                assert_eq!(s.as_deref(), Some("x"));
            }
            // A row of another type is not one of this type.
            if id.is_multiple_of(5) {
                assert!(block.get::<Option<u64>, _>(row, "d").is_err());
            }
            rows += 1;
        }
    }
    assert_eq!(rows, 2000);

    for block in blocks(&mut client, "SELECT * FROM dynamic_source").await {
        client.insert("dynamic_copy", block).await.unwrap();
    }
    let source = digest(&mut client, "SELECT * FROM dynamic_source", TYPES).await;
    assert_eq!(source.1, 2000);
    assert_eq!(
        digest(&mut client, "SELECT * FROM dynamic_copy", TYPES).await,
        source
    );
    drop_tables(&mut client, &["dynamic_source", "dynamic_copy"]).await;
}

#[tokio::test]
async fn test_dynamic_from_columns() {
    let mut client = client().await;
    let columns = "id UInt32, d Dynamic";
    for table in ["dynamic_rust", "dynamic_sql"] {
        recreate(&mut client, table, columns).await;
    }
    // Strings, numbers with NULLs and times, a block of each.
    let strings = Block::new()
        .column("id", (0..100_u32).collect::<Vec<_>>())
        .column("d", (0..100).map(|i| format!("s{i}")).collect::<Vec<_>>());
    client.insert("dynamic_rust", strings).await.unwrap();
    let numbers = Block::new()
        .column("id", (100..200_u32).collect::<Vec<_>>())
        .column(
            "d",
            (100..200_u64)
                .map(|i| (!i.is_multiple_of(3)).then_some(i))
                .collect::<Vec<_>>(),
        );
    client.insert("dynamic_rust", numbers).await.unwrap();
    let times = Block::new()
        .column("id", (200..300_u32).collect::<Vec<_>>())
        .column(
            "d",
            (200..300_i64)
                .map(|i| Tz::UTC.timestamp_opt(1_700_000_000 + i, 0).unwrap())
                .collect::<Vec<_>>(),
        );
    client.insert("dynamic_rust", times).await.unwrap();
    // A Variant, its alternatives the types.
    let variants = "SELECT (300 + number)::UInt32 AS id, \
                    if(number % 2 = 0, number::Variant(String, UInt64), \
                       toString(number)::Variant(String, UInt64)) AS d \
                    FROM numbers(100)";
    for block in blocks(&mut client, variants).await {
        client.insert("dynamic_rust", block).await.unwrap();
    }
    // A Dynamic of another limit.
    let limited = "SELECT (400 + number)::UInt32 AS id, \
                   if(number % 2 = 0, toInt8(number)::Dynamic(max_types=2), \
                      'x'::Dynamic(max_types=2)) AS d \
                   FROM numbers(100)";
    for block in blocks(&mut client, limited).await {
        client.insert("dynamic_rust", block).await.unwrap();
    }
    client
        .execute(
            "INSERT INTO dynamic_sql SELECT number, \
             multiIf(number < 100, concat('s', toString(number))::Dynamic, \
                     number < 200, if(number % 3 = 0, NULL, number)::Dynamic, \
                     toDateTime(1700000000 + number)::Dynamic) \
             FROM numbers(300)",
        )
        .await
        .unwrap();
    client
        .execute(format!("INSERT INTO dynamic_sql {variants}"))
        .await
        .unwrap();
    client
        .execute(format!("INSERT INTO dynamic_sql {limited}"))
        .await
        .unwrap();
    let sql = digest(&mut client, "SELECT * FROM dynamic_sql", "dynamicType(d)").await;
    assert_eq!(sql.1, 500);
    assert_eq!(
        digest(&mut client, "SELECT * FROM dynamic_rust", "dynamicType(d)").await,
        sql
    );
    drop_tables(&mut client, &["dynamic_rust", "dynamic_sql"]).await;
}

#[tokio::test]
async fn test_replicated_dynamic() {
    // The Dynamic columns of the left side of a JOIN come replicated.
    let mut client = client().await;
    recreate(&mut client, "dynamic_left", COLUMNS).await;
    recreate(&mut client, "dynamic_right", "id UInt32").await;
    recreate(&mut client, "dynamic_joined", COLUMNS).await;
    client
        .execute(format!("INSERT INTO dynamic_left {VALUES}"))
        .await
        .unwrap();
    client
        .execute("INSERT INTO dynamic_right SELECT number % 3 FROM numbers(9)")
        .await
        .unwrap();
    let query = "SELECT l.id AS id, l.d AS d, l.ad AS ad, l.md AS md, l.d2 AS d2 \
                 FROM dynamic_left AS l LEFT JOIN dynamic_right AS r ON l.id % 4 = r.id";
    let mut rows = 0;
    for block in blocks(&mut client, query).await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            if id % 5 == 1 {
                let n: Option<u64> = block.get(row, "d").unwrap();
                assert_eq!(n, Some(u64::from(id)));
            }
        }
        rows += block.row_count();
        client.insert("dynamic_joined", block).await.unwrap();
    }
    // Keys 0-2 meet three rows each, key 3 none.
    assert_eq!(rows, 500 * 3 * 3 + 500);
    let joined = digest(&mut client, query, TYPES).await;
    assert_eq!(
        digest(&mut client, "SELECT * FROM dynamic_joined", TYPES).await,
        joined
    );
    drop_tables(
        &mut client,
        &["dynamic_left", "dynamic_right", "dynamic_joined"],
    )
    .await;
}

#[tokio::test]
async fn test_values_past_the_limit() {
    // Of a Dynamic of one type, the server keeps the values of the other
    // types with their types in binary in its shared variant; they are read
    // as values of their types, and written back as such.
    let mut client = client().await;
    for table in ["dynamic_limited", "dynamic_limited_copy"] {
        recreate(&mut client, table, "id UInt32, d Dynamic(max_types=1)").await;
    }
    client
        .execute(
            "INSERT INTO dynamic_limited SELECT number, multiIf( \
             number % 7 = 0, number::Dynamic, \
             number % 7 = 1, concat('s', toString(number))::Dynamic, \
             number % 7 = 2, (number / 4)::Dynamic, \
             number % 7 = 3, [number, NULL]::Array(Nullable(Int64))::Dynamic, \
             number % 7 = 4, toDateTime64(1700000000 + number, 3, 'UTC')::Dynamic, \
             number % 7 = 5, map('k', number)::Dynamic, \
             NULL::Dynamic) FROM numbers(700)",
        )
        .await
        .unwrap();
    let texts = "SELECT id, toString(d) AS t FROM dynamic_limited ORDER BY id";
    let mut expected = Vec::new();
    for block in blocks(&mut client, texts).await {
        for row in 0..block.row_count() {
            expected.push(block.get::<String, _>(row, "t").unwrap());
        }
    }
    let mut rows = 0;
    for block in blocks(&mut client, "SELECT * FROM dynamic_limited ORDER BY id").await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            match id % 7 {
                0 => assert_eq!(
                    block.get::<Option<u64>, _>(row, "d").unwrap(),
                    Some(u64::from(id))
                ),
                1 => {
                    let s: Option<String> = block.get(row, "d").unwrap();
                    assert_eq!(s, Some(format!("s{id}")));
                }
                2 => {
                    let f: Option<f64> = block.get(row, "d").unwrap();
                    assert_eq!(f, Some(f64::from(id) / 4.0));
                }
                6 => assert_eq!(block.get::<Option<String>, _>(row, "d").unwrap(), None),
                _ => assert!(!expected[id as usize].is_empty()),
            }
            rows += 1;
        }
        client.insert("dynamic_limited_copy", block).await.unwrap();
    }
    assert_eq!(rows, 700);
    let source = digest(
        &mut client,
        "SELECT * FROM dynamic_limited",
        "dynamicType(d)",
    )
    .await;
    assert_eq!(source.1, 700);
    assert_eq!(
        digest(
            &mut client,
            "SELECT * FROM dynamic_limited_copy",
            "dynamicType(d)"
        )
        .await,
        source
    );
    drop_tables(&mut client, &["dynamic_limited", "dynamic_limited_copy"]).await;
}

#[tokio::test]
async fn test_nested_dynamic_round_trip() {
    // A Dynamic of Array(Dynamic), and a Variant of it: each inner Dynamic
    // has its structure in the prefix of the outer one.
    let mut client = client().await;
    let columns = "id UInt32, d Dynamic, v Variant(Array(Dynamic), UInt64)";
    for table in ["dynamic_nested", "dynamic_nested_copy"] {
        recreate(&mut client, table, columns).await;
    }
    client
        .execute(
            "INSERT INTO dynamic_nested SELECT number, \
             if(number % 2 = 0, [number::Dynamic, toString(number)::Dynamic]::Dynamic, \
                number::Dynamic), \
             if(number % 3 = 0, [toString(number)::Dynamic]::Variant(Array(Dynamic), UInt64), \
                number::Variant(Array(Dynamic), UInt64)) \
             FROM numbers(300)",
        )
        .await
        .unwrap();
    let mut rows = 0;
    for block in blocks(&mut client, "SELECT * FROM dynamic_nested").await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            if !id.is_multiple_of(2) {
                let n: Option<u64> = block.get(row, "d").unwrap();
                assert_eq!(n, Some(u64::from(id)));
            }
            if !id.is_multiple_of(3) {
                let n: Option<u64> = block.get(row, "v").unwrap();
                assert_eq!(n, Some(u64::from(id)));
            }
            rows += 1;
        }
        client.insert("dynamic_nested_copy", block).await.unwrap();
    }
    assert_eq!(rows, 300);
    let types = "dynamicType(d), toString(arrayMap(x -> dynamicType(x), d.`Array(Dynamic)`)), \
                 variantType(v), toString(arrayMap(x -> dynamicType(x), v.`Array(Dynamic)`))";
    let source = digest(&mut client, "SELECT * FROM dynamic_nested", types).await;
    assert_eq!(source.1, 300);
    assert_eq!(
        digest(&mut client, "SELECT * FROM dynamic_nested_copy", types).await,
        source
    );
    drop_tables(&mut client, &["dynamic_nested", "dynamic_nested_copy"]).await;
}

#[tokio::test]
async fn test_types_beside_shared_values_stay_as_they_are() {
    // The column's own type keeps its zone, and values past the limit of
    // types with times in arrays, or maps with keys twice, are written back
    // as they came.
    let mut client = client().await;
    for table in ["dynamic_beside", "dynamic_beside_copy"] {
        recreate(&mut client, table, "id UInt32, d Dynamic(max_types=1)").await;
    }
    client
        .execute(
            "INSERT INTO dynamic_beside SELECT number, multiIf( \
             number % 3 = 0, toDateTime(1700000000 + number, 'Asia/Tokyo')::Dynamic, \
             number % 3 = 1, [toDateTime(1700000000 + number, 'UTC')]::Dynamic, \
             map('k', number, 'k', number + 1)::Dynamic) FROM numbers(300)",
        )
        .await
        .unwrap();
    for block in blocks(&mut client, "SELECT * FROM dynamic_beside").await {
        client.insert("dynamic_beside_copy", block).await.unwrap();
    }
    let shared = client
        .query("SELECT countIf(isDynamicElementInSharedData(d)) AS s FROM dynamic_beside")
        .fetch_all()
        .await
        .unwrap();
    assert!(shared.get::<u64, _>(0, "s").unwrap() > 0);
    let source = digest(
        &mut client,
        "SELECT * FROM dynamic_beside",
        "dynamicType(d)",
    )
    .await;
    assert_eq!(source.1, 300);
    assert_eq!(
        digest(
            &mut client,
            "SELECT * FROM dynamic_beside_copy",
            "dynamicType(d)"
        )
        .await,
        source
    );
    drop_tables(&mut client, &["dynamic_beside", "dynamic_beside_copy"]).await;
}
