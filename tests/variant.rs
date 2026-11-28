//! `Variant` columns: a value of one of the types or NULL in each row, read
//! as an `Option` of the row's type, written back as they came, inserted
//! from a column of one of the types, and gathered from replicated results.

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

/// A hash of every row of `table` with its NULLs, summed, and the row count.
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

const COLUMNS: &str = "id UInt32, v Variant(Array(UInt8), String, UInt64), \
                       lv Variant(Int32, LowCardinality(String))";

/// The row `id` of `variant_source`: a string, a number, an array or NULL.
const VALUES: &str = "SELECT number, \
                      multiIf(number % 4 = 0, concat('s', toString(number))::Variant(Array(UInt8), String, UInt64), \
                              number % 4 = 1, number::Variant(Array(UInt8), String, UInt64), \
                              number % 4 = 2, range(number % 5)::Array(UInt8)::Variant(Array(UInt8), String, UInt64), \
                              NULL), \
                      if(number % 3 = 0, toInt32(-number)::Variant(Int32, LowCardinality(String)), \
                         concat('lc', toString(number % 7))::Variant(Int32, LowCardinality(String))) \
                      FROM numbers(2000)";

#[tokio::test]
async fn test_variant_round_trip() {
    let mut client = client().await;
    for table in ["variant_source", "variant_copy"] {
        recreate(&mut client, table, COLUMNS).await;
    }
    client
        .execute(format!("INSERT INTO variant_source {VALUES}"))
        .await
        .unwrap();

    let mut rows = 0;
    for block in blocks(&mut client, "SELECT * FROM variant_source").await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            match id % 4 {
                0 => {
                    let s: Option<String> = block.get(row, "v").unwrap();
                    assert_eq!(s, Some(format!("s{id}")));
                }
                1 => {
                    let n: Option<u64> = block.get(row, "v").unwrap();
                    assert_eq!(n, Some(u64::from(id)));
                }
                2 => {
                    let a: Option<Vec<u8>> = block.get(row, "v").unwrap();
                    assert_eq!(a, Some((0..(id % 5) as u8).collect()));
                }
                _ => {
                    let none: Option<String> = block.get(row, "v").unwrap();
                    assert_eq!(none, None);
                }
            }
            if id.is_multiple_of(3) {
                let n: Option<i32> = block.get(row, "lv").unwrap();
                assert_eq!(n, Some(-(id as i32)));
            } else {
                let s: Option<String> = block.get(row, "lv").unwrap();
                assert_eq!(s, Some(format!("lc{}", id % 7)));
            }
            // A row of another alternative is not one of this type.
            if id.is_multiple_of(4) {
                assert!(block.get::<Option<u64>, _>(row, "v").is_err());
            }
            rows += 1;
        }
    }
    assert_eq!(rows, 2000);

    for block in blocks(&mut client, "SELECT * FROM variant_source").await {
        client.insert("variant_copy", block).await.unwrap();
    }
    let source = digest(&mut client, "variant_source").await;
    assert_eq!(source.1, 2000);
    assert_eq!(digest(&mut client, "variant_copy").await, source);

    // Into Variants with more alternatives, the same rows.
    let wider = "id UInt32, v Variant(Array(UInt8), Int8, String, UInt64), \
                 lv Variant(Int32, LowCardinality(String), UUID)";
    recreate(&mut client, "variant_wider", wider).await;
    for block in blocks(&mut client, "SELECT * FROM variant_source").await {
        client.insert("variant_wider", block).await.unwrap();
    }
    assert_eq!(digest(&mut client, "variant_wider").await, source);
    client.execute("DROP TABLE variant_wider").await.unwrap();

    for table in ["variant_source", "variant_copy"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

#[tokio::test]
async fn test_variant_from_a_column_of_one_type() {
    let mut client = client().await;
    let columns = "id UInt32, v Variant(String, UInt64)";
    for table in ["variant_rust", "variant_sql"] {
        recreate(&mut client, table, columns).await;
    }
    // Strings in one block, numbers with NULLs in another.
    let strings = Block::new()
        .column("id", (0..100_u32).collect::<Vec<_>>())
        .column("v", (0..100).map(|i| format!("s{i}")).collect::<Vec<_>>());
    client.insert("variant_rust", strings).await.unwrap();
    let numbers = Block::new()
        .column("id", (100..200_u32).collect::<Vec<_>>())
        .column(
            "v",
            (100..200_u64)
                .map(|i| (!i.is_multiple_of(3)).then_some(i))
                .collect::<Vec<_>>(),
        );
    client.insert("variant_rust", numbers).await.unwrap();
    client
        .execute(
            "INSERT INTO variant_sql SELECT number, \
             if(number < 100, concat('s', toString(number))::Variant(String, UInt64), \
                if(number % 3 = 0, NULL, number::Variant(String, UInt64))) \
             FROM numbers(200)",
        )
        .await
        .unwrap();
    let sql = digest(&mut client, "variant_sql").await;
    assert_eq!(sql.1, 200);
    assert_eq!(digest(&mut client, "variant_rust").await, sql);

    for table in ["variant_rust", "variant_sql"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

#[tokio::test]
async fn test_replicated_variant() {
    // The Variant column of the left side of a JOIN comes replicated.
    let mut client = client().await;
    recreate(&mut client, "variant_left", COLUMNS).await;
    recreate(&mut client, "variant_right", "id UInt32").await;
    client
        .execute(format!("INSERT INTO variant_left {VALUES}"))
        .await
        .unwrap();
    client
        .execute("INSERT INTO variant_right SELECT number % 3 FROM numbers(9)")
        .await
        .unwrap();
    let query = "SELECT l.id AS id, l.v AS v, l.lv AS lv FROM variant_left AS l \
                 LEFT JOIN variant_right AS r ON l.id % 4 = r.id";
    recreate(&mut client, "variant_joined", COLUMNS).await;
    let mut rows = 0;
    for block in blocks(&mut client, query).await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            if id % 4 == 1 {
                let n: Option<u64> = block.get(row, "v").unwrap();
                assert_eq!(n, Some(u64::from(id)));
            }
        }
        rows += block.row_count();
        client.insert("variant_joined", block).await.unwrap();
    }
    // Keys 0-2 meet three rows each, key 3 none.
    assert_eq!(rows, 500 * 3 * 3 + 500);
    let original = client
        .query(format!(
            "SELECT sum(cityHash64(toString(tuple(*)))) AS h FROM ({query})"
        ))
        .fetch_all()
        .await
        .unwrap();
    let h: u64 = original.get(0, "h").unwrap();
    assert_eq!(
        digest(&mut client, "variant_joined").await,
        (h, rows as u64)
    );

    for table in ["variant_left", "variant_right", "variant_joined"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}
