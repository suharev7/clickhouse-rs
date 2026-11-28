//! A query the server answers with an exception is an error, and the handle
//! serves the next query on a new connection.

#![cfg(feature = "tokio_io")]

use std::env;

use clickhouse_rs::{ClientHandle, Pool};
use futures_util::StreamExt;

fn pool() -> Pool {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    Pool::new(env::var("DATABASE_URL").unwrap_or_else(|_| default.into()))
}

async fn one(client: &mut ClientHandle) -> u8 {
    let block = client.query("SELECT 1 AS one").fetch_all().await.unwrap();
    block.get(0, "one").unwrap()
}

#[tokio::test]
async fn test_queries_after_server_errors() {
    let pool = pool();
    let mut client = pool.get_handle().await.unwrap();

    // An error before any data.
    let err = client
        .query("SELECT throwIf(1) AS x")
        .fetch_all()
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("throwIf") || err.to_string().contains("FUNCTION_THROW"),
        "{err}"
    );
    assert_eq!(one(&mut client).await, 1);

    // An error after some blocks of data.
    let mut stream = client
        .query("SELECT throwIf(number = 5) AS x FROM numbers(10) SETTINGS max_block_size = 1")
        .stream_blocks();
    let mut failed = false;
    while let Some(block) = stream.next().await {
        if block.is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed);
    drop(stream);
    assert_eq!(one(&mut client).await, 1);

    // An error of execute.
    assert!(client.execute("SELECT throwIf(1)").await.is_err());
    assert_eq!(one(&mut client).await, 1);

    // Several errors in a row.
    for _ in 0..3 {
        assert!(client.query("SELECT throwIf(1)").fetch_all().await.is_err());
    }
    assert_eq!(one(&mut client).await, 1);

    // The connection goes back to the pool and serves the next handle.
    drop(client);
    let mut client = pool.get_handle().await.unwrap();
    assert_eq!(one(&mut client).await, 1);
}

#[tokio::test]
async fn test_queries_after_server_errors_without_ping() {
    // Without a ping before each query, a handle whose connection ended with
    // an error still opens a new one.
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    let pool = Pool::new(format!("{url}&ping_before_query=false"));
    let mut client = pool.get_handle().await.unwrap();
    for _ in 0..2 {
        assert!(client.query("SELECT throwIf(1)").fetch_all().await.is_err());
        assert_eq!(one(&mut client).await, 1);
        assert!(client.execute("SELECT throwIf(1)").await.is_err());
        assert_eq!(one(&mut client).await, 1);
    }
}
