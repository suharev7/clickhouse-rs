//! The native protocol at the client's revision: what the server reads of
//! the client info, and the packets it sends besides data.

#![cfg(feature = "tokio_io")]

use std::{
    env,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

use clickhouse_rs::{Block, ClientHandle, Options, Pool};

fn url() -> String {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    env::var("DATABASE_URL").unwrap_or_else(|_| default.into())
}

async fn client_with(options: Options) -> ClientHandle {
    Pool::new(options).get_handle().await.unwrap()
}

/// A marker no other query has, to find this one in the query log.
fn marker(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}_{nanos}")
}

#[tokio::test]
async fn test_the_server_reads_the_client_info() {
    let mut client = client_with(Options::from_str(&url()).unwrap()).await;
    let marker = marker("client_info");
    client
        .query(format!("SELECT 1 AS {marker}"))
        .fetch_all()
        .await
        .unwrap();
    client.execute("SYSTEM FLUSH LOGS").await.unwrap();

    let block = client
        .query(format!(
            "SELECT client_revision, client_name, toUInt8(interface) AS interface, is_initial_query, \
             distributed_depth, toUInt8(abs(dateDiff('second', initial_query_start_time, now())) < 600) AS recent \
             FROM system.query_log WHERE type = 'QueryFinish' AND query LIKE '%{marker}%' \
             AND query NOT LIKE '%query_log%'"
        ))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(block.row_count(), 1, "{block:?}");
    let revision: u32 = block.get(0, "client_revision").unwrap();
    assert_eq!(revision, 54483);
    let name: String = block.get(0, "client_name").unwrap();
    assert_eq!(name, "Rust SQLDriver");
    let interface: u8 = block.get(0, "interface").unwrap();
    assert_eq!(interface, 1, "TCP");
    let initial: u8 = block.get(0, "is_initial_query").unwrap();
    assert_eq!(initial, 1);
    let depth: u64 = block.get(0, "distributed_depth").unwrap();
    assert_eq!(depth, 0);
    let recent: u8 = block.get(0, "recent").unwrap();
    assert_eq!(recent, 1, "the initial query start time");
}

#[tokio::test]
async fn test_logs_and_profile_events_between_data() {
    // The server sends its logs at this level, and profile events while a
    // query runs; the client reads past both.
    let options = Options::from_str(&url())
        .unwrap()
        .with_setting("send_logs_level", "trace", true);
    let mut client = client_with(options).await;

    let block = client
        .query("SELECT number, sleepEachRow(0.05) AS s FROM numbers(6) SETTINGS max_block_size = 1")
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(block.row_count(), 6);
    let sum: u64 = client
        .query("SELECT sum(number) AS s FROM numbers(10000000)")
        .fetch_all()
        .await
        .unwrap()
        .get(0, "s")
        .unwrap();
    assert_eq!(sum, 49_999_995_000_000);

    // Inserts get profile events too.
    client
        .execute("DROP TABLE IF EXISTS protocol_insert")
        .await
        .unwrap();
    client
        .execute("CREATE TABLE protocol_insert (n UInt64, s String) ENGINE = Memory")
        .await
        .unwrap();
    let n: Vec<u64> = (0..100_000).collect();
    let s: Vec<String> = n.iter().map(|n| n.to_string()).collect();
    let block = Block::new().column("n", n).column("s", s);
    client.insert("protocol_insert", block).await.unwrap();
    let count: u64 = client
        .query("SELECT count() AS c FROM protocol_insert")
        .fetch_all()
        .await
        .unwrap()
        .get(0, "c")
        .unwrap();
    assert_eq!(count, 100_000);
    client.execute("DROP TABLE protocol_insert").await.unwrap();

    // The connection is still in step for the next query.
    client.ping().await.unwrap();
}

#[tokio::test]
async fn test_server_that_requires_chunked_packets_is_an_error() {
    // Hello from a server at revision 54470 that sends and takes only
    // chunked packets: name, major, minor, revision, time zone, display name,
    // patch, framing, no password rules, nonce.
    let mut hello = vec![0x00, 10];
    hello.extend_from_slice(b"ClickHouse");
    hello.extend_from_slice(&[26, 11, 0xC6, 0xA9, 0x03]);
    for text in ["UTC", "server"] {
        hello.push(text.len() as u8);
        hello.extend_from_slice(text.as_bytes());
    }
    hello.push(1);
    for text in ["chunked", "chunked"] {
        hello.push(text.len() as u8);
        hello.extend_from_slice(text.as_bytes());
    }
    hello.push(0);
    hello.extend_from_slice(&[0; 8]);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 1024];
            let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut request).await;
            let _ = tokio::io::AsyncWriteExt::write_all(&mut socket, &hello).await;
            // Keep the connection open: the client gives up, not the server.
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        }
    });

    let pool = Pool::new(format!(
        "tcp://127.0.0.1:{port}?connection_timeout=5s&ping_timeout=5s&send_retries=0"
    ));
    let err = pool.get_handle().await.unwrap_err();
    assert!(err.to_string().contains("chunked"), "{err}");
}
