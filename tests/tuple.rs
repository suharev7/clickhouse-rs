//! Tuple columns: values the server builds (nested in arrays and maps, the
//! geo types, LowCardinality and Nullable elements), inserted Rust tuples,
//! and rows built with `row!`.

#![cfg(feature = "tokio_io")]

use std::{collections::HashMap, env};

use clickhouse_rs::{row, types::Decimal, Block, ClientHandle, Pool};

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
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

#[tokio::test]
async fn test_tuples_built_by_the_server() {
    let mut client = client().await;
    let block = client
        .query(
            "SELECT CAST((1, 'x'), 'Tuple(a UInt8, b String)') AS named, \
             [(1, 'a'), (2, 'b')] AS arr, \
             map('k', (1, 2.5)) AS m, \
             CAST((1.5, 2.5), 'Point') AS p, \
             CAST([(0, 0), (1, 0), (1, 1)], 'Ring') AS ring, \
             CAST([[(0, 0), (1, 0), (1, 1)]], 'Polygon') AS polygon, \
             CAST([[[(2, 2), (3, 2), (3, 3)]], []], 'MultiPolygon') AS multi, \
             tuple(toLowCardinality('lc'), CAST(NULL, 'Nullable(UInt8)')) AS lc, \
             toUInt8(42) AS canary",
        )
        .fetch_all()
        .await
        .unwrap();

    let named = block.get_column("named").unwrap();
    assert_eq!(named.sql_type().to_string(), "Tuple(a UInt8, b String)");
    let named: (u8, String) = block.get(0, "named").unwrap();
    assert_eq!(named, (1, "x".to_string()));

    let arr: Vec<(u8, String)> = block.get(0, "arr").unwrap();
    assert_eq!(arr, vec![(1, "a".to_string()), (2, "b".to_string())]);

    let m: HashMap<String, (u8, f64)> = block.get(0, "m").unwrap();
    assert_eq!(m, HashMap::from([("k".to_string(), (1, 2.5))]));

    let p: (f64, f64) = block.get(0, "p").unwrap();
    assert_eq!(p, (1.5, 2.5));
    let ring: Vec<(f64, f64)> = block.get(0, "ring").unwrap();
    assert_eq!(ring, vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)]);
    assert_eq!(
        block.get_column("polygon").unwrap().sql_type().to_string(),
        "Array(Array(Tuple(Float64, Float64)))"
    );
    let polygon: Vec<Vec<(f64, f64)>> = block.get(0, "polygon").unwrap();
    assert_eq!(polygon, vec![vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)]]);
    let multi: Vec<Vec<Vec<(f64, f64)>>> = block.get(0, "multi").unwrap();
    assert_eq!(
        multi,
        vec![vec![vec![(2.0, 2.0), (3.0, 2.0), (3.0, 3.0)]], vec![]]
    );

    // The LowCardinality element's key version comes before the data, so
    // the columns after it stay in step.
    let lc: (String, Option<u8>) = block.get(0, "lc").unwrap();
    assert_eq!(lc, ("lc".to_string(), None));
    let canary: u8 = block.get(0, "canary").unwrap();
    assert_eq!(canary, 42);
}

#[tokio::test]
async fn test_tuple_round_trip() {
    let mut client = client().await;
    recreate(
        &mut client,
        "tuple_round_trip",
        "id UInt32, t Tuple(UInt8, String), \
         named Tuple(a Nullable(UInt32), b String), \
         d Tuple(Decimal(9, 2), Int64)",
    )
    .await;

    let t = vec![(1_u8, "a"), (2, "b"), (3, "")];
    let named = vec![(Some(10_u32), "x"), (None, "y"), (Some(30), "x")];
    let d = vec![
        (Decimal::new(12_345, 2), -1_i64),
        (Decimal::new(-5, 2), 0),
        (Decimal::new(0, 2), i64::MAX),
    ];
    let block = Block::new()
        .column("id", vec![0_u32, 1, 2])
        .column("t", t.clone())
        .column("named", named.clone())
        .column("d", d.clone());
    // The Rust tuples are unnamed and Decimal(18, 2); each element is cast
    // to the table's element type.
    client.insert("tuple_round_trip", block).await.unwrap();

    let block = client
        .query("SELECT t, named, d, toString(d.1) AS d1 FROM tuple_round_trip ORDER BY id")
        .fetch_all()
        .await
        .unwrap();
    for row in 0..3 {
        let read: (u8, String) = block.get(row, "t").unwrap();
        assert_eq!(read, (t[row].0, t[row].1.to_string()), "row {row}");
        let read: (Option<u32>, String) = block.get(row, "named").unwrap();
        assert_eq!(read, (named[row].0, named[row].1.to_string()), "row {row}");
        let read: (Decimal, i64) = block.get(row, "d").unwrap();
        assert_eq!(read, d[row], "row {row}");
    }
    let d1: String = block.get(0, "d1").unwrap();
    assert_eq!(d1, "123.45");

    client.execute("DROP TABLE tuple_round_trip").await.unwrap();
}

#[tokio::test]
async fn test_tuple_rows() {
    let mut client = client().await;
    recreate(
        &mut client,
        "tuple_rows",
        "n UInt32, t Tuple(UInt8, String)",
    )
    .await;

    let mut block = Block::new();
    block.push(row! { n: 1_u32, t: (7_u8, "seven") }).unwrap();
    block.push(row! { n: 2_u32, t: (8_u8, "eight") }).unwrap();
    client.insert("tuple_rows", block).await.unwrap();

    let block = client
        .query("SELECT n, t FROM tuple_rows ORDER BY n")
        .fetch_all()
        .await
        .unwrap();
    let rows: Vec<(u32, (u8, String))> = (0..block.row_count())
        .map(|row| (block.get(row, "n").unwrap(), block.get(row, "t").unwrap()))
        .collect();
    assert_eq!(
        rows,
        vec![(1, (7, "seven".to_string())), (2, (8, "eight".to_string()))]
    );

    client.execute("DROP TABLE tuple_rows").await.unwrap();
}

#[tokio::test]
async fn test_tuples_inside_arrays() {
    use std::sync::Arc;

    use clickhouse_rs::types::{SqlType, Value};

    let mut client = client().await;
    recreate(
        &mut client,
        "tuple_arrays",
        "n UInt32, a Array(Tuple(id UInt8, label String))",
    )
    .await;

    // Unnamed tuples in an array go into an array of named tuples.
    let tuple_type: &'static SqlType =
        SqlType::Tuple(vec![(None, &SqlType::UInt8), (None, &SqlType::String)]).into();
    let array = |items: Vec<(u8, &str)>| {
        Value::Array(
            tuple_type,
            Arc::new(items.into_iter().map(Value::from).collect()),
        )
    };
    let mut block = Block::new();
    block
        .push(vec![
            ("n".to_string(), Value::UInt32(1)),
            ("a".to_string(), array(vec![(1, "one"), (2, "two")])),
        ])
        .unwrap();
    block
        .push(vec![
            ("n".to_string(), Value::UInt32(2)),
            ("a".to_string(), array(vec![])),
        ])
        .unwrap();
    client.insert("tuple_arrays", block).await.unwrap();

    let block = client
        .query("SELECT a FROM tuple_arrays ORDER BY n")
        .fetch_all()
        .await
        .unwrap();
    let a: Vec<(u8, String)> = block.get(0, "a").unwrap();
    assert_eq!(a, vec![(1, "one".to_string()), (2, "two".to_string())]);
    let a: Vec<(u8, String)> = block.get(1, "a").unwrap();
    assert!(a.is_empty());
    client.execute("DROP TABLE tuple_arrays").await.unwrap();
}

#[tokio::test]
async fn test_tuple_element_casts() {
    use std::sync::Arc;

    use clickhouse_rs::types::{SqlType, Value};

    let mut client = client().await;
    recreate(
        &mut client,
        "tuple_casts",
        "a Array(Tuple(FixedString(4))), ip Tuple(IPv4)",
    )
    .await;

    // A cast inside an array is the same as at the top: String to FixedString.
    let string_tuple: &'static SqlType = SqlType::Tuple(vec![(None, &SqlType::String)]).into();
    let mut block = Block::new();
    block
        .push(vec![
            (
                "a".to_string(),
                Value::Array(string_tuple, Arc::new(vec![Value::from(("abcd",))])),
            ),
            ("ip".to_string(), Value::from(("10.0.0.1",))),
        ])
        .unwrap();
    client.insert("tuple_casts", block).await.unwrap();
    let block = client
        .query("SELECT a, toString(ip.1) AS ip FROM tuple_casts")
        .fetch_all()
        .await
        .unwrap();
    let a: Vec<(String,)> = block.get(0, "a").unwrap();
    assert_eq!(a, vec![("abcd".to_string(),)]);
    let ip: String = block.get(0, "ip").unwrap();
    assert_eq!(ip, "10.0.0.1");

    client.execute("DROP TABLE tuple_casts").await.unwrap();
}
