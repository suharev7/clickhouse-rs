//! Sparse columns: MergeTree keeps a column of mostly defaults sparse, and
//! the server sends it sparse to clients of revision 54465 and later.

#![cfg(feature = "tokio_io")]

use std::env;

use clickhouse_rs::{types::Block, ClientHandle, Pool};

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

#[tokio::test]
async fn test_sparse_columns() {
    let mut client = client().await;
    client
        .execute("DROP TABLE IF EXISTS sparse_columns")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE sparse_columns (
                id UInt32, n UInt64, s String, d Date,
                dt DateTime('UTC'), dt64 DateTime64(3, 'UTC')
            ) ENGINE = MergeTree ORDER BY id
            SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5",
        )
        .await
        .unwrap();
    // One row in a hundred has values; the rest are defaults.
    client
        .execute(
            "INSERT INTO sparse_columns SELECT number, \
             if(number % 100 = 7, number, 0), if(number % 100 = 7, toString(number), ''), \
             if(number % 100 = 7, toDate('2026-11-28'), toDate(0)), \
             toDateTime(if(number % 100 = 7, number, 0), 'UTC'), \
             fromUnixTimestamp64Milli(toInt64(if(number % 100 = 7, -number, 0)), 'UTC') \
             FROM numbers(10000)",
        )
        .await
        .unwrap();

    // The part keeps them sparse.
    let kinds = client
        .query(
            "SELECT groupArray(serialization_kind) AS kinds FROM system.parts_columns \
             WHERE database = currentDatabase() AND table = 'sparse_columns' AND active \
             AND column IN ('n', 's', 'd', 'dt', 'dt64')",
        )
        .fetch_all()
        .await
        .unwrap();
    let kinds: Vec<String> = kinds.get(0, "kinds").unwrap();
    assert_eq!(kinds, vec!["Sparse"; 5], "the server stores them sparse");

    let blocks: Vec<Block> = {
        use futures_util::TryStreamExt;
        client
            .query("SELECT id, n, s, d, dt, dt64 FROM sparse_columns ORDER BY id")
            .stream_blocks()
            .try_collect()
            .await
            .unwrap()
    };
    let mut rows = 0_u64;
    for block in &blocks {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            let set = id % 100 == 7;
            let n: u64 = block.get(row, "n").unwrap();
            assert_eq!(n, if set { u64::from(id) } else { 0 }, "row {id}");
            let s: String = block.get(row, "s").unwrap();
            assert_eq!(
                s,
                if set { id.to_string() } else { String::new() },
                "row {id}"
            );
            let d: chrono::NaiveDate = block.get(row, "d").unwrap();
            let expected = if set { "2026-11-28" } else { "1970-01-01" };
            assert_eq!(d.to_string(), expected, "row {id}");
            let dt: chrono::DateTime<chrono_tz::Tz> = block.get(row, "dt").unwrap();
            assert_eq!(
                dt.timestamp(),
                if set { i64::from(id) } else { 0 },
                "row {id}"
            );
            // Before the epoch, with a fraction: -id milliseconds.
            let dt64: chrono::DateTime<chrono_tz::Tz> = block.get(row, "dt64").unwrap();
            let millis = if set { -i64::from(id) } else { 0 };
            assert_eq!(dt64.timestamp_millis(), millis, "row {id}");
            rows += 1;
        }
    }
    assert_eq!(rows, 10_000);

    // Only the defaults, and only the values.
    let block = client
        .query("SELECT sum(n) AS total, count() AS c FROM sparse_columns WHERE n = 0")
        .fetch_all()
        .await
        .unwrap();
    let c: u64 = block.get(0, "c").unwrap();
    assert_eq!(c, 9_900);
    let block = client
        .query("SELECT n FROM sparse_columns WHERE n > 0 ORDER BY n LIMIT 2")
        .fetch_all()
        .await
        .unwrap();
    let n: u64 = block.get(1, "n").unwrap();
    assert_eq!(n, 107);

    client.execute("DROP TABLE sparse_columns").await.unwrap();
}
