//! Date32: dates from 1900 to 2299, read from the server, inserted from
//! `NaiveDate`s and iterated.

#![cfg(feature = "tokio_io")]

use std::env;

use chrono::NaiveDate;
use clickhouse_rs::{row, Block, ClientHandle, Pool};
use futures_util::TryStreamExt;

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

fn date(y: i32, m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, d).unwrap()
}

#[tokio::test]
async fn test_date32_from_the_server() {
    let mut client = client().await;
    let block = client
        .query(
            "SELECT toDate32('1900-01-01') AS min, toDate32('2299-12-31') AS max, \
             toDate32('1969-12-31') AS before, CAST(NULL, 'Nullable(Date32)') AS null, \
             [toDate32('1950-05-05'), toDate32('2200-02-02')] AS arr, \
             toLowCardinality(toDate32('1960-01-01')) AS lc, toUInt8(7) AS canary \
             SETTINGS allow_suspicious_low_cardinality_types = 1",
        )
        .fetch_all()
        .await
        .unwrap();

    assert_eq!(
        block.get_column("min").unwrap().sql_type().to_string(),
        "Date32"
    );
    let min: NaiveDate = block.get(0, "min").unwrap();
    assert_eq!(min, date(1900, 1, 1));
    let max: NaiveDate = block.get(0, "max").unwrap();
    assert_eq!(max, date(2299, 12, 31));
    let before: NaiveDate = block.get(0, "before").unwrap();
    assert_eq!(before, date(1969, 12, 31));
    let null: Option<NaiveDate> = block.get(0, "null").unwrap();
    assert_eq!(null, None);
    let arr: Vec<NaiveDate> = block.get(0, "arr").unwrap();
    assert_eq!(arr, vec![date(1950, 5, 5), date(2200, 2, 2)]);
    let lc: NaiveDate = block.get(0, "lc").unwrap();
    assert_eq!(lc, date(1960, 1, 1));
    let canary: u8 = block.get(0, "canary").unwrap();
    assert_eq!(canary, 7);
}

#[tokio::test]
async fn test_date32_round_trip() {
    let mut client = client().await;
    client
        .execute("DROP TABLE IF EXISTS date32_round_trip")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE date32_round_trip (
                id UInt32, d Date32, n Nullable(Date32), a Array(Date32), plain Date
            ) ENGINE = Memory",
        )
        .await
        .unwrap();

    // Dates before 1970 make a Date32 column; dates Date can hold make a
    // Date column, which widens to the table's Date32.
    let d = vec![date(1900, 1, 1), date(1969, 12, 31), date(2299, 12, 31)];
    let n = vec![Some(date(2000, 1, 1)), None, Some(date(1970, 1, 1))];
    let a = vec![
        vec![date(1950, 1, 1)],
        vec![],
        vec![date(2026, 11, 28), date(2100, 1, 1)],
    ];
    let plain = vec![date(1970, 1, 1), date(2026, 11, 28), date(2149, 6, 6)];
    let block = Block::new()
        .column("id", vec![0_u32, 1, 2])
        .column("d", d.clone())
        .column("n", n.clone())
        .column("a", a.clone())
        .column("plain", plain.clone());
    client.insert("date32_round_trip", block).await.unwrap();

    let query = "SELECT id, d, n, a, plain, toString(d) AS text FROM date32_round_trip ORDER BY id";
    let block = client.query(query).fetch_all().await.unwrap();
    for row in 0..3 {
        let read: NaiveDate = block.get(row, "d").unwrap();
        assert_eq!(read, d[row], "row {row}");
        let text: String = block.get(row, "text").unwrap();
        assert_eq!(read.to_string(), text, "row {row}");
        let read: Option<NaiveDate> = block.get(row, "n").unwrap();
        assert_eq!(read, n[row], "row {row}");
        let read: Vec<NaiveDate> = block.get(row, "a").unwrap();
        assert_eq!(read, a[row], "row {row}");
        let read: NaiveDate = block.get(row, "plain").unwrap();
        assert_eq!(read, plain[row], "row {row}");
    }

    // The fast iterator reads the 32-bit days.
    let blocks: Vec<Block> = client
        .query(query)
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();
    let iterated: Vec<NaiveDate> = blocks
        .iter()
        .flat_map(|b| b.get_column("d").unwrap().iter::<NaiveDate>().unwrap())
        .collect();
    assert_eq!(iterated, d);

    // A date Date cannot hold does not go into a Date column.
    let block = Block::new()
        .column("id", vec![3_u32])
        .column("d", vec![date(2000, 1, 1)])
        .column("n", vec![None::<NaiveDate>])
        .column("a", vec![Vec::<NaiveDate>::new()])
        .column("plain", vec![date(1960, 1, 1)]);
    assert!(client.insert("date32_round_trip", block).await.is_err());

    // A row of an old date is a Date32 row.
    let mut block = Block::new();
    block
        .push(row! { id: 4_u32, d: date(1901, 2, 3), n: Some(date(1902, 3, 4)), plain: date(2001, 1, 1) })
        .unwrap();
    client.insert("date32_round_trip", block).await.unwrap();
    let block = client
        .query("SELECT d, n FROM date32_round_trip WHERE id = 4")
        .fetch_all()
        .await
        .unwrap();
    let read: (NaiveDate, Option<NaiveDate>) =
        (block.get(0, "d").unwrap(), block.get(0, "n").unwrap());
    assert_eq!(read, (date(1901, 2, 3), Some(date(1902, 3, 4))));

    client
        .execute("DROP TABLE date32_round_trip")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_date_maps_widen() {
    use std::collections::HashMap;

    let mut client = client().await;
    client
        .execute("DROP TABLE IF EXISTS date32_maps")
        .await
        .unwrap();
    client
        .execute("CREATE TABLE date32_maps (m Map(Date, Date32)) ENGINE = Memory")
        .await
        .unwrap();
    // The map is Map(Date, Date); only its values widen to Date32.
    let map = HashMap::from([(date(2000, 1, 1), date(2026, 11, 28))]);
    let mut block = Block::new();
    block.push(row! { m: map.clone() }).unwrap();
    client.insert("date32_maps", block).await.unwrap();
    let block = client
        .query("SELECT m FROM date32_maps")
        .fetch_all()
        .await
        .unwrap();
    let read: HashMap<NaiveDate, NaiveDate> = block.get(0, "m").unwrap();
    assert_eq!(read, map);
    client.execute("DROP TABLE date32_maps").await.unwrap();
}
