//! `LowCardinality` inside `Nullable`, `Array` and `Map`: inserted, read back
//! and compared, and read from values the server builds itself.

#![cfg(feature = "tokio_io")]

use std::{collections::HashMap, env, str::FromStr};

use clickhouse_rs::{types::Complex, Block, ClientHandle, Options, Pool};

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    let options = Options::from_str(&url).unwrap().with_setting(
        "allow_suspicious_low_cardinality_types",
        1,
        true,
    );
    Pool::new(options).get_handle().await.unwrap()
}

async fn round_trip(
    client: &mut ClientHandle,
    table: &str,
    column_type: &str,
    block: Block,
) -> Block<Complex> {
    client
        .execute(format!("DROP TABLE IF EXISTS {table}"))
        .await
        .unwrap();
    client
        .execute(format!(
            "CREATE TABLE {table} (id UInt32, v {column_type}) ENGINE = Memory"
        ))
        .await
        .unwrap();
    client.insert(table, block).await.unwrap();
    let result = client
        .query(format!("SELECT id, v FROM {table} ORDER BY id"))
        .fetch_all()
        .await
        .unwrap();
    client.execute(format!("DROP TABLE {table}")).await.unwrap();
    result
}

#[tokio::test]
async fn test_low_cardinality_nullable_string() {
    let mut client = client().await;
    let values = vec![Some("a"), None, Some(""), Some("b"), None, Some("a")];
    let block = Block::new()
        .column("id", (0..values.len() as u32).collect::<Vec<_>>())
        .column("v", values.clone());
    let result = round_trip(
        &mut client,
        "lc_nullable_string",
        "LowCardinality(Nullable(String))",
        block,
    )
    .await;

    let read: Vec<Option<String>> = (0..result.row_count())
        .map(|i| result.get(i, "v").unwrap())
        .collect();
    let expected: Vec<Option<String>> = values.iter().map(|v| v.map(str::to_owned)).collect();
    assert_eq!(read, expected);

    let nulls: u64 = client
        .query("SELECT countIf(v IS NULL) AS n FROM (SELECT CAST(arrayJoin([NULL, 'x', NULL]), 'LowCardinality(Nullable(String))') AS v)")
        .fetch_all()
        .await
        .unwrap()
        .get(0, "n")
        .unwrap();
    assert_eq!(nulls, 2);
}

#[tokio::test]
async fn test_array_of_low_cardinality() {
    let mut client = client().await;
    let values = vec![vec!["a", "b"], vec![], vec!["a"], vec!["c", "c", "b"]];
    let block = Block::new()
        .column("id", (0..values.len() as u32).collect::<Vec<_>>())
        .column("v", values.clone());
    let result = round_trip(
        &mut client,
        "lc_array",
        "Array(LowCardinality(String))",
        block,
    )
    .await;

    let read: Vec<Vec<String>> = (0..result.row_count())
        .map(|i| result.get(i, "v").unwrap())
        .collect();
    let expected: Vec<Vec<String>> = values
        .iter()
        .map(|row| row.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(read, expected);
}

#[tokio::test]
async fn test_values_built_by_the_server() {
    let mut client = client().await;

    let block = client
        .query("SELECT [toLowCardinality('a'), toLowCardinality('b'), toLowCardinality('a')] AS v")
        .fetch_all()
        .await
        .unwrap();
    let v: Vec<String> = block.get(0, "v").unwrap();
    assert_eq!(v, vec!["a", "b", "a"]);

    let block = client
        .query(
            "SELECT CAST([1, 2, 1], 'Array(LowCardinality(UInt8))') AS bytes, \
             CAST(['ab', 'cd'], 'Array(LowCardinality(FixedString(2)))') AS fixed",
        )
        .fetch_all()
        .await
        .unwrap();
    let bytes: Vec<u8> = block.get(0, "bytes").unwrap();
    assert_eq!(bytes, vec![1, 2, 1]);
    let fixed: Vec<String> = block.get(0, "fixed").unwrap();
    assert_eq!(fixed, vec!["ab", "cd"]);

    // A column after the array shows the reader stayed in step with the stream.
    let block = client
        .query(
            "SELECT CAST(['x', NULL, 'y'], 'Array(LowCardinality(Nullable(String)))') AS v, \
             toUInt8(42) AS canary",
        )
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        block.columns()[0].sql_type().to_string(),
        "Array(LowCardinality(Nullable(String)))"
    );
    let canary: u8 = block.get(0, "canary").unwrap();
    assert_eq!(canary, 42);

    let block = client
        .query("SELECT map(toLowCardinality('k1'), 1, toLowCardinality('k2'), 2) AS v")
        .fetch_all()
        .await
        .unwrap();
    let v: HashMap<String, u8> = block.get(0, "v").unwrap();
    assert_eq!(
        v,
        HashMap::from([("k1".to_string(), 1), ("k2".to_string(), 2)])
    );

    // Several rows, so that the dictionary and the keys span the whole block.
    let block = client
        .query("SELECT toLowCardinality(toString(number % 3)) AS v FROM numbers(10)")
        .fetch_all()
        .await
        .unwrap();
    let v: Vec<String> = (0..block.row_count())
        .map(|i| block.get(i, "v").unwrap())
        .collect();
    let expected: Vec<String> = (0..10).map(|n| (n % 3).to_string()).collect();
    assert_eq!(v, expected);
}

#[tokio::test]
async fn test_values_that_do_not_fit_are_an_error() {
    let mut client = client().await;
    let cases: Vec<(&str, &str, Block)> = vec![
        (
            "lc_no_nulls",
            "LowCardinality(String)",
            Block::new()
                .column("id", vec![1_u32, 2])
                .column("v", vec![Some("a"), None]),
        ),
        (
            "lc_array_of_numbers",
            "Array(LowCardinality(String))",
            Block::new()
                .column("id", vec![1_u32])
                .column("v", vec![vec![1_u32, 2]]),
        ),
        (
            "lc_array_of_floats",
            "Array(LowCardinality(Float64))",
            Block::new()
                .column("id", vec![1_u32])
                .column("v", vec![vec![1.5_f64]]),
        ),
    ];
    for (table, column_type, block) in cases {
        client
            .execute(format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
        client
            .execute(format!(
                "CREATE TABLE {table} (id UInt32, v {column_type}) ENGINE = Memory"
            ))
            .await
            .unwrap();
        let result = client.insert(table, block).await;
        assert!(
            result.is_err(),
            "{column_type} accepted values it cannot hold"
        );
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

#[tokio::test]
async fn test_date_times_outside_a_plain_column_are_an_error() {
    use chrono::TimeZone;
    use chrono_tz::Tz::UTC;

    let mut client = client().await;
    let moment = UTC.with_ymd_and_hms(2026, 11, 28, 12, 0, 0).unwrap();
    for (table, column_type, block) in [
        (
            "lc_nullable_datetime",
            "LowCardinality(Nullable(DateTime))",
            Block::new()
                .column("id", vec![1_u32])
                .column("v", vec![Some(moment)]),
        ),
        (
            "lc_array_datetime",
            "Array(LowCardinality(DateTime))",
            Block::new()
                .column("id", vec![1_u32])
                .column("v", vec![vec![moment]]),
        ),
    ] {
        client
            .execute(format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
        client
            .execute(format!(
                "CREATE TABLE {table} (id UInt32, v {column_type}) ENGINE = Memory"
            ))
            .await
            .unwrap();
        assert!(client.insert(table, block).await.is_err(), "{column_type}");
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}
