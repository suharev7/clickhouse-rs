//! A reply that arrives in small pieces: a fake server sends a block of
//! several frames a few hundred bytes at a time, with pauses, and the client
//! reads it whole.

#![cfg(feature = "tokio_io")]

use std::time::Duration;

use clickhouse_rs::Pool;
use clickhouse_rs_cityhash_sys::city_hash_128;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ROWS: u64 = 20_000;

fn uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn string(out: &mut Vec<u8>, text: &str) {
    uvarint(out, text.len() as u64);
    out.extend_from_slice(text.as_bytes());
}

/// A block at revision 54000: block info, then a UInt64 and a String column.
fn block() -> Vec<u8> {
    let mut out = Vec::new();
    // Not an overflow, bucket -1, end of the info.
    out.extend_from_slice(&[1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0]);
    uvarint(&mut out, 2);
    uvarint(&mut out, ROWS);
    string(&mut out, "n");
    string(&mut out, "UInt64");
    for n in 0..ROWS {
        out.extend_from_slice(&n.to_le_bytes());
    }
    string(&mut out, "s");
    string(&mut out, "String");
    for n in 0..ROWS {
        string(&mut out, &format!("row {n}"));
    }
    out
}

/// `data` in LZ4 frames (method 0x82) of at most `size` bytes each, after
/// their CityHash128.
fn frames(data: &[u8], size: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in data.chunks(size) {
        let compressed = lz4::block::compress(chunk, None, false).unwrap();
        let mut frame = vec![0x82];
        frame.extend_from_slice(&(9 + compressed.len() as u32).to_le_bytes());
        frame.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        frame.extend_from_slice(&compressed);
        let hash = city_hash_128(&frame);
        out.extend_from_slice(&hash.lo.to_le_bytes());
        out.extend_from_slice(&hash.hi.to_le_bytes());
        out.extend_from_slice(&frame);
    }
    out
}

/// A server at revision 54000 that answers a Hello, Pings, and a query with
/// a Data packet sent in pieces of `piece` bytes, then the end of the stream.
async fn fake_server(compressed: bool, piece: usize) -> u16 {
    let mut hello = vec![0x00];
    string(&mut hello, "ClickHouse");
    hello.extend_from_slice(&[26, 11]);
    uvarint(&mut hello, 54000);
    let mut data = vec![1];
    string(&mut data, "");
    let body = block();
    if compressed {
        data.extend(frames(&body, 64 * 1024));
    } else {
        data.extend(body);
    }
    data.push(5); // the end of the stream

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let hello = hello.clone();
            let data = data.clone();
            tokio::spawn(async move {
                let mut request = vec![0_u8; 64 * 1024];
                loop {
                    let n = match socket.read(&mut request).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    match request[..n][0] {
                        0 => socket.write_all(&hello).await.unwrap(),
                        4 => socket.write_all(&[4]).await.unwrap(),
                        1 => {
                            for part in data.chunks(piece) {
                                socket.write_all(part).await.unwrap();
                                socket.flush().await.unwrap();
                                tokio::time::sleep(Duration::from_micros(200)).await;
                            }
                        }
                        // The empty block after the query.
                        _ => {}
                    }
                }
            });
        }
    });
    port
}

#[tokio::test]
async fn test_a_block_in_small_pieces() {
    for (compressed, piece) in [(true, 333), (false, 333), (true, 7_000), (false, 7_000)] {
        let port = fake_server(compressed, piece).await;
        let compression = if compressed { "lz4" } else { "none" };
        let pool = Pool::new(format!(
            "tcp://127.0.0.1:{port}?compression={compression}&connection_timeout=5s&query_timeout=60s"
        ));
        let mut client = pool.get_handle().await.unwrap();
        let block = client.query("SELECT n, s").fetch_all().await.unwrap();
        assert_eq!(block.row_count(), ROWS as usize, "{compression} {piece}");
        for row in [0, 1, 9_999, ROWS as usize - 1] {
            let n: u64 = block.get(row, "n").unwrap();
            let s: String = block.get(row, "s").unwrap();
            assert_eq!((n, s), (row as u64, format!("row {row}")));
        }
    }
}
