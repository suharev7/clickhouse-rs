//! Intervals: every unit read from the server, columns of them inserted, and
//! a unit that does not match the column's.

#![cfg(feature = "tokio_io")]

use std::{env, str::FromStr};

use clickhouse_rs::{
    row,
    types::{Interval, IntervalKind, SqlType, Value},
    Block, ClientHandle, Options, Pool,
};
use either::Either;

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

const KINDS: [IntervalKind; 11] = [
    IntervalKind::Nanosecond,
    IntervalKind::Microsecond,
    IntervalKind::Millisecond,
    IntervalKind::Second,
    IntervalKind::Minute,
    IntervalKind::Hour,
    IntervalKind::Day,
    IntervalKind::Week,
    IntervalKind::Month,
    IntervalKind::Quarter,
    IntervalKind::Year,
];

#[tokio::test]
async fn test_intervals_from_the_server() {
    let mut client = client().await;
    // One column of every unit, with a count of its position, negated for odd ones.
    let columns: Vec<String> = KINDS
        .iter()
        .enumerate()
        .map(|(i, kind)| {
            let count = if i % 2 == 1 { -(i as i64) } else { i as i64 };
            format!("toInterval{kind}({count}) AS c{i}")
        })
        .collect();
    let query = format!(
        "SELECT {}, CAST(NULL, 'Nullable(IntervalDay)') AS null, \
         CAST(INTERVAL 3 HOUR, 'Nullable(IntervalHour)') AS some, \
         [INTERVAL 1 DAY, INTERVAL -2 DAY] AS arr, toString(INTERVAL -7 YEAR) AS text, \
         toUInt8(9) AS canary",
        columns.join(", ")
    );
    let block = client.query(query).fetch_all().await.unwrap();

    for (i, kind) in KINDS.iter().enumerate() {
        let name = format!("c{i}");
        let column = block.get_column(name.as_str()).unwrap();
        assert_eq!(column.sql_type().to_string(), format!("Interval{kind}"));
        let count = if i % 2 == 1 { -(i as i64) } else { i as i64 };
        let interval: Interval = block.get(0, name.as_str()).unwrap();
        assert_eq!(interval, Interval::new(count, *kind));
    }
    let null: Option<Interval> = block.get(0, "null").unwrap();
    assert_eq!(null, None);
    let some: Option<Interval> = block.get(0, "some").unwrap();
    assert_eq!(some, Some(Interval::new(3, IntervalKind::Hour)));
    let arr: Vec<Interval> = block.get(0, "arr").unwrap();
    assert_eq!(
        arr,
        vec![
            Interval::new(1, IntervalKind::Day),
            Interval::new(-2, IntervalKind::Day)
        ]
    );
    // The server prints the count alone, as we do.
    let text: String = block.get(0, "text").unwrap();
    assert_eq!(
        text,
        Value::from(Interval::new(-7, IntervalKind::Year)).to_string()
    );
    let canary: u8 = block.get(0, "canary").unwrap();
    assert_eq!(canary, 9);
}

#[tokio::test]
async fn test_interval_round_trip() {
    let mut client = client().await;
    client
        .execute("DROP TABLE IF EXISTS interval_round_trip")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE interval_round_trip (
                id UInt32, s IntervalSecond, d Nullable(IntervalDay)
            ) ENGINE = Memory",
        )
        .await
        .unwrap();

    let s: Vec<Interval> = [5, -1, i64::MAX]
        .into_iter()
        .map(|n| Interval::new(n, IntervalKind::Second))
        .collect();
    let d = vec![Some(Interval::new(-3, IntervalKind::Day)), None, None];
    let block = Block::new()
        .column("id", vec![0_u32, 1, 2])
        .column("s", s.clone())
        .column("d", d.clone());
    client.insert("interval_round_trip", block).await.unwrap();

    // Rows of intervals.
    let mut block = Block::new();
    block
        .push(row! { id: 3_u32, s: Interval::new(60, IntervalKind::Second) })
        .unwrap();
    client.insert("interval_round_trip", block).await.unwrap();

    let block = client
        .query("SELECT s, d, toInt64(s) AS raw FROM interval_round_trip ORDER BY id")
        .fetch_all()
        .await
        .unwrap();
    for row in 0..3 {
        let read: Interval = block.get(row, "s").unwrap();
        assert_eq!(read, s[row], "row {row}");
        let raw: i64 = block.get(row, "raw").unwrap();
        assert_eq!(raw, s[row].count, "row {row}: the server's count");
        let read: Option<Interval> = block.get(row, "d").unwrap();
        assert_eq!(read, d[row], "row {row}");
    }
    let read: Interval = block.get(3, "s").unwrap();
    assert_eq!(read, Interval::new(60, IntervalKind::Second));

    // Minutes do not go into a column of seconds.
    let block = Block::new()
        .column("id", vec![4_u32])
        .column("s", vec![Interval::new(1, IntervalKind::Minute)])
        .column("d", vec![None::<Interval>]);
    assert!(client.insert("interval_round_trip", block).await.is_err());

    // Only NULLs have no unit of their own and go into a column of days.
    let block = Block::new()
        .column("id", vec![5_u32, 6])
        .column("s", vec![Interval::new(1, IntervalKind::Second); 2])
        .column("d", vec![None::<Interval>; 2]);
    client.insert("interval_round_trip", block).await.unwrap();
    let block = client
        .query("SELECT count() AS n FROM interval_round_trip WHERE id >= 5 AND d IS NULL")
        .fetch_all()
        .await
        .unwrap();
    let n: u64 = block.get(0, "n").unwrap();
    assert_eq!(n, 2);

    client
        .execute("DROP TABLE interval_round_trip")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_low_cardinality_intervals() {
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| "tcp://localhost:9000".into());
    let options = Options::from_str(&url).unwrap().with_setting(
        "allow_suspicious_low_cardinality_types",
        1,
        true,
    );
    let mut client = Pool::new(options).get_handle().await.unwrap();
    client
        .execute("DROP TABLE IF EXISTS interval_low_cardinality")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE interval_low_cardinality (
                id UInt32, l LowCardinality(IntervalDay)
            ) ENGINE = Memory",
        )
        .await
        .unwrap();
    let days: Vec<Interval> = [3, -3, 3]
        .into_iter()
        .map(|n| Interval::new(n, IntervalKind::Day))
        .collect();
    let block = Block::new()
        .column("id", vec![0_u32, 1, 2])
        .column("l", days.clone());
    client
        .insert("interval_low_cardinality", block)
        .await
        .unwrap();
    client
        .execute("INSERT INTO interval_low_cardinality SELECT 3, INTERVAL 1 DAY")
        .await
        .unwrap();

    let block = client
        .query("SELECT l FROM interval_low_cardinality ORDER BY id")
        .fetch_all()
        .await
        .unwrap();
    for (row, day) in days.iter().enumerate() {
        let read: Interval = block.get(row, "l").unwrap();
        assert_eq!(read, *day, "row {row}");
    }
    let read: Interval = block.get(3, "l").unwrap();
    assert_eq!(read, Interval::new(1, IntervalKind::Day));

    client
        .execute("DROP TABLE interval_low_cardinality")
        .await
        .unwrap();
}

#[test]
fn test_a_null_of_another_unit() {
    // A NULL read from a column of seconds goes into a column of days.
    let mut block = Block::new().column("d", vec![Some(Interval::new(1, IntervalKind::Day))]);
    let null = Value::Nullable(Either::Left(SqlType::Interval(IntervalKind::Second).into()));
    block.push(vec![("d".to_string(), null)]).unwrap();
    let read: Option<Interval> = block.get(1, "d").unwrap();
    assert_eq!(read, None);
}

#[test]
#[should_panic(expected = "intervals of different units")]
fn test_a_column_of_mixed_units() {
    let _ = Block::new().column(
        "i",
        vec![
            Interval::new(1, IntervalKind::Second),
            Interval::new(1, IntervalKind::Day),
        ],
    );
}
