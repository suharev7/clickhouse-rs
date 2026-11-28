//! Time and Time64: read from the server as `chrono::Duration`, negative and
//! past 24 hours, and inserted from durations.

#![cfg(feature = "tokio_io")]

use std::env;

use chrono::Duration;
use clickhouse_rs::{row, Block, ClientHandle, Pool};

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

fn hms(h: i64, m: i64, s: i64) -> Duration {
    Duration::hours(h) + Duration::minutes(m) + Duration::seconds(s)
}

#[tokio::test]
async fn test_times_from_the_server() {
    let mut client = client().await;
    let block = client
        .query(
            "SELECT CAST('-12:34:56', 'Time') AS t, CAST('100:00:00.123456', 'Time64(6)') AS t6, \
             CAST('999:59:59', 'Time') AS max, CAST(NULL, 'Nullable(Time)') AS null, \
             [CAST('01:00:00', 'Time'), CAST('-00:00:01', 'Time')] AS arr, toUInt8(5) AS canary, \
             toString(t) AS t_text, toString(t6) AS t6_text",
        )
        .fetch_all()
        .await
        .unwrap();

    assert_eq!(
        block.get_column("t").unwrap().sql_type().to_string(),
        "Time"
    );
    assert_eq!(
        block.get_column("t6").unwrap().sql_type().to_string(),
        "Time64(6)"
    );
    let t: Duration = block.get(0, "t").unwrap();
    assert_eq!(t, -hms(12, 34, 56));
    let t6: Duration = block.get(0, "t6").unwrap();
    assert_eq!(t6, hms(100, 0, 0) + Duration::microseconds(123_456));
    let max: Duration = block.get(0, "max").unwrap();
    assert_eq!(max, hms(999, 59, 59));
    let null: Option<Duration> = block.get(0, "null").unwrap();
    assert_eq!(null, None);
    let arr: Vec<Duration> = block.get(0, "arr").unwrap();
    assert_eq!(arr, vec![hms(1, 0, 0), -Duration::seconds(1)]);
    let canary: u8 = block.get(0, "canary").unwrap();
    assert_eq!(canary, 5);

    // The server prints them as we do (see the unit tests of the text).
    let t_text: String = block.get(0, "t_text").unwrap();
    assert_eq!(t_text, "-12:34:56");
    let t6_text: String = block.get(0, "t6_text").unwrap();
    assert_eq!(t6_text, "100:00:00.123456");
}

#[tokio::test]
async fn test_time_round_trip() {
    let mut client = client().await;
    client
        .execute("DROP TABLE IF EXISTS time_round_trip")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE time_round_trip (
                id UInt32, t Time, t3 Time64(3), t9 Time64(9), n Nullable(Time64(6)),
                plain Nullable(Time) DEFAULT NULL
            ) ENGINE = Memory",
        )
        .await
        .unwrap();

    // Durations make Time64(9) columns, which go into the table's types
    // when no digit is lost.
    let t = vec![-hms(12, 34, 56), Duration::zero(), hms(999, 59, 59)];
    let t3 = vec![
        Duration::milliseconds(-1),
        Duration::milliseconds(1_500),
        hms(25, 0, 0),
    ];
    let t9 = vec![
        Duration::nanoseconds(1),
        -Duration::nanoseconds(123_456_789),
        hms(1, 2, 3),
    ];
    let n = vec![Some(Duration::microseconds(7)), None, Some(-hms(0, 0, 1))];
    let block = Block::new()
        .column("id", vec![0_u32, 1, 2])
        .column("t", t.clone())
        .column("t3", t3.clone())
        .column("t9", t9.clone())
        .column("n", n.clone());
    client.insert("time_round_trip", block).await.unwrap();

    let block = client
        .query("SELECT t, t3, t9, n FROM time_round_trip ORDER BY id")
        .fetch_all()
        .await
        .unwrap();
    for row in 0..3 {
        let read: Duration = block.get(row, "t").unwrap();
        assert_eq!(read, t[row], "row {row}");
        let read: Duration = block.get(row, "t3").unwrap();
        assert_eq!(read, t3[row], "row {row}");
        let read: Duration = block.get(row, "t9").unwrap();
        assert_eq!(read, t9[row], "row {row}");
        let read: Option<Duration> = block.get(row, "n").unwrap();
        assert_eq!(read, n[row], "row {row}");
    }

    // A fraction of a second does not go into a Time column.
    let block = Block::new()
        .column("id", vec![3_u32])
        .column("t", vec![Duration::milliseconds(1_500)])
        .column("t3", vec![Duration::zero()])
        .column("t9", vec![Duration::zero()])
        .column("n", vec![None::<Duration>]);
    let err = client.insert("time_round_trip", block).await.unwrap_err();
    assert!(err.to_string().contains("does not fit"), "{err}");

    // Rows of durations.
    let mut block = Block::new();
    block
        .push(row! { id: 4_u32, t: hms(2, 0, 0), t3: Duration::milliseconds(5), t9: Duration::zero() })
        .unwrap();
    client.insert("time_round_trip", block).await.unwrap();
    let block = client
        .query("SELECT t, t3 FROM time_round_trip WHERE id = 4")
        .fetch_all()
        .await
        .unwrap();
    let read: (Duration, Duration) = (block.get(0, "t").unwrap(), block.get(0, "t3").unwrap());
    assert_eq!(read, (hms(2, 0, 0), Duration::milliseconds(5)));

    // Plain durations go into a nullable time column.
    let block = Block::new()
        .column("id", vec![5_u32])
        .column("plain", vec![Duration::seconds(7)]);
    client.insert("time_round_trip", block).await.unwrap();
    let block = client
        .query("SELECT plain FROM time_round_trip WHERE id = 5")
        .fetch_all()
        .await
        .unwrap();
    let read: Option<Duration> = block.get(0, "plain").unwrap();
    assert_eq!(read, Some(Duration::seconds(7)));

    client.execute("DROP TABLE time_round_trip").await.unwrap();
}
