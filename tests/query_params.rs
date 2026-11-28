//! Query parameters: values bound to `{name:Type}` placeholders reach the
//! server as the values they are, whatever their text holds.

#![cfg(feature = "tokio_io")]

use std::{env, sync::Arc};

use chrono::{NaiveDate, TimeZone};
use chrono_tz::Tz;
use clickhouse_rs::{
    types::{Decimal, Query, SqlType, Value},
    ClientHandle, Pool,
};
use uuid::Uuid;

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

#[tokio::test]
async fn test_scalar_params() {
    let mut client = client().await;
    let tricky = "it's a \\ back\tslash\nand 'quotes'; DROP TABLE x --";
    let berlin: Tz = "Europe/Berlin".parse().unwrap();
    let time = berlin.with_ymd_and_hms(2026, 3, 29, 2, 30, 0).single();
    // 02:30 does not exist in Berlin that day: take an instant that does.
    let time = time.unwrap_or_else(|| berlin.with_ymd_and_hms(2026, 3, 29, 3, 30, 0).unwrap());
    let query = Query::new(
        "SELECT {n:UInt32} AS n, {i:Int64} AS i, {f:Float64} AS f, {s:String} AS s, \
         {d:Date} AS d, {t:DateTime('UTC')} AS t, {b:Bool} AS b, {u:UUID} AS u, \
         {dec:Decimal(9, 3)} AS dec, \
         {none:Nullable(String)} AS none, {missing:Nullable(UInt8)} AS missing",
    )
    .param("n", 0_u32)
    .param("n", 4_000_000_000_u32)
    .param("i", i64::MIN)
    .param("f", -0.1_f64)
    .param("s", tricky)
    .param("d", NaiveDate::from_ymd_opt(2026, 11, 28).unwrap())
    .param("t", time)
    .param("b", true)
    .param(
        "u",
        Uuid::parse_str("01234567-89ab-cdef-0123-456789abcdef").unwrap(),
    )
    .param("dec", Decimal::of(-12.345_f64, 3))
    .param("none", None::<String>);
    let block = client.query(query).fetch_all().await.unwrap();

    let n: u32 = block.get(0, "n").unwrap();
    assert_eq!(n, 4_000_000_000, "the last binding of a name wins");
    let i: i64 = block.get(0, "i").unwrap();
    assert_eq!(i, i64::MIN);
    let f: f64 = block.get(0, "f").unwrap();
    assert_eq!(f, -0.1);
    let s: String = block.get(0, "s").unwrap();
    assert_eq!(s, tricky);
    let d: NaiveDate = block.get(0, "d").unwrap();
    assert_eq!(d, NaiveDate::from_ymd_opt(2026, 11, 28).unwrap());
    let t: chrono::DateTime<Tz> = block.get(0, "t").unwrap();
    assert_eq!(t.timestamp(), time.timestamp(), "the same instant");
    let b: bool = block.get(0, "b").unwrap();
    assert!(b);
    let u: Uuid = block.get(0, "u").unwrap();
    assert_eq!(u.to_string(), "01234567-89ab-cdef-0123-456789abcdef");
    let dec: Decimal = block.get(0, "dec").unwrap();
    assert_eq!(dec, Decimal::of(-12.345_f64, 3));
    let none: Option<String> = block.get(0, "none").unwrap();
    assert_eq!(none, None);
    let missing: Option<u8> = block.get(0, "missing").unwrap();
    assert_eq!(missing, None, "an unbound Nullable parameter");
}

/// An array of `values` of the element type `element`.
fn array(element: &str, values: Vec<Value>) -> Value {
    let element: SqlType = match element {
        "UInt8" => SqlType::UInt8,
        "Nullable(Int32)" => SqlType::Nullable(SqlType::Int32.into()),
        _ => SqlType::Array(SqlType::UInt8.into()),
    };
    Value::Array(element.into(), Arc::new(values))
}

#[tokio::test]
async fn test_composite_params() {
    let mut client = client().await;
    let strings = vec!["a\tb".to_string(), "c\\d".to_string(), "it's".to_string()];
    let query = Query::new(
        "SELECT {a:Array(String)} AS a, toString({n:Array(Nullable(Int32))}) AS n, \
         toString({nested:Array(Array(UInt8))}) AS nested",
    )
    .param("a", strings.clone())
    .param(
        "n",
        array(
            "Nullable(Int32)",
            vec![
                Value::from(Some(-1_i32)),
                Value::from(None::<i32>),
                Value::from(Some(3_i32)),
            ],
        ),
    )
    .param(
        "nested",
        array(
            "Array(UInt8)",
            vec![
                array("UInt8", vec![Value::UInt8(1), Value::UInt8(2)]),
                array("UInt8", vec![]),
            ],
        ),
    );
    let block = client.query(query).fetch_all().await.unwrap();

    let a: Vec<String> = block.get(0, "a").unwrap();
    assert_eq!(a, strings);
    let n: String = block.get(0, "n").unwrap();
    assert_eq!(n, "[-1,NULL,3]");
    let nested: String = block.get(0, "nested").unwrap();
    assert_eq!(nested, "[[1,2],[]]");
}

#[tokio::test]
async fn test_params_in_execute_and_errors() {
    let mut client = client().await;
    client
        .execute("DROP TABLE IF EXISTS query_params")
        .await
        .unwrap();
    client
        .execute("CREATE TABLE query_params (id UInt32, name String) ENGINE = Memory")
        .await
        .unwrap();
    for (id, name) in [(1_u32, "one"), (2, "two'two")] {
        let insert = Query::new("INSERT INTO query_params VALUES ({id:UInt32}, {name:String})")
            .param("id", id)
            .param("name", name);
        client.execute(insert).await.unwrap();
    }
    let query =
        Query::new("SELECT name FROM query_params WHERE id = {id:UInt32}").param("id", 2_u32);
    let block = client.query(query).fetch_all().await.unwrap();
    let name: String = block.get(0, "name").unwrap();
    assert_eq!(name, "two'two");

    client.execute("DROP TABLE query_params").await.unwrap();

    // A value that is not of the placeholder's type is the server's error,
    // and so is a parameter that is not bound.
    let query = Query::new("SELECT {id:UInt8} AS id").param("id", "abc");
    let err = client.query(query).fetch_all().await.unwrap_err();
    assert!(err.to_string().contains("id"), "{err}");
    let mut client = self::client().await;
    let err = client
        .query("SELECT {id:UInt8} AS id")
        .fetch_all()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("id"), "{err}");
}

#[tokio::test]
async fn test_a_query_that_cannot_be_sent() {
    use futures_util::StreamExt;
    use std::time::Duration;

    // An empty name would end the list of parameters: the query is not sent,
    // the stream ends after the error instead of waiting for a reply, and the
    // connection serves the next query.
    let mut client = client().await;
    let nameless = Query::new("SELECT 1 AS one").param("", 1_u8);
    {
        let mut stream = client.query(nameless.clone()).stream_blocks();
        let err = stream.next().await.unwrap().unwrap_err();
        assert!(err.to_string().contains("needs a name"), "{err}");
        let next = tokio::time::timeout(Duration::from_secs(10), stream.next()).await;
        assert!(
            next.is_ok(),
            "the stream waits for a reply that never comes"
        );
    }
    let err = client.execute(nameless).await.unwrap_err();
    assert!(err.to_string().contains("needs a name"), "{err}");
    let mut client = self::client().await;
    let block = client.query("SELECT 1 AS one").fetch_all().await.unwrap();
    let one: u8 = block.get(0, "one").unwrap();
    assert_eq!(one, 1);
}
