//! A DateTime64 before 1970 with a fraction of a second reads as that
//! instant, and a DateTime64 column read from the server can be inserted.

use std::env;

use chrono::DateTime;
use chrono_tz::Tz;
use clickhouse_rs::{types::Block, Pool};
use futures_util::TryStreamExt;

#[tokio::test]
async fn test_datetime64_before_the_epoch() {
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| "tcp://localhost:9000".into());
    let mut client = Pool::new(url).get_handle().await.unwrap();
    let blocks: Vec<Block> = client
        .query(
            "SELECT fromUnixTimestamp64Milli(toInt64(-1), 'UTC') AS t, \
             fromUnixTimestamp64Micro(toInt64(-1500000), 'UTC') AS u",
        )
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();
    let block = blocks.into_iter().next().unwrap();
    let t: DateTime<Tz> = block.get(0, "t").unwrap();
    assert_eq!(t.timestamp_millis(), -1);
    let u: DateTime<Tz> = block.get(0, "u").unwrap();
    assert_eq!(u.timestamp_micros(), -1_500_000);

    // The block read goes back as it came.
    client
        .execute("DROP TABLE IF EXISTS datetime64_round_trip")
        .await
        .unwrap();
    client
        .execute("CREATE TABLE datetime64_round_trip (t DateTime64(3, 'UTC'), u DateTime64(6, 'UTC')) ENGINE = Memory")
        .await
        .unwrap();
    client.insert("datetime64_round_trip", block).await.unwrap();
    let block = client
        .query("SELECT toUnixTimestamp64Milli(t) AS t, toUnixTimestamp64Micro(u) AS u FROM datetime64_round_trip")
        .fetch_all()
        .await
        .unwrap();
    let (t, u): (i64, i64) = (block.get(0, "t").unwrap(), block.get(0, "u").unwrap());
    assert_eq!((t, u), (-1, -1_500_000));
    client
        .execute("DROP TABLE datetime64_round_trip")
        .await
        .unwrap();
}
