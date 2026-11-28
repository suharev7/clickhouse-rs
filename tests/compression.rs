//! INSERT and SELECT with every compression method the client sends, against
//! every method the server may pick for its replies.

#![cfg(feature = "tokio_io")]

use std::{env, str::FromStr};

use chrono::NaiveDate;
use clickhouse_rs::{types::Complex, Block, Compression, Options, Pool};

/// Enough rows for the INSERT and the reply to span several 1 MiB frames.
const ROWS: usize = 200_000;

fn base_options() -> Options {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default =
        "tcp://localhost:9440?ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Options::from_str(&url).unwrap()
}

/// A block shaped like the market data tables we write: Int32, String, Date,
/// Int32, Int32, Int64, Int64, Int32.
fn trades(rows: usize) -> Block {
    let day = NaiveDate::from_ymd_opt(2026, 11, 27).unwrap();
    let n = rows as i64;
    Block::new()
        .column(
            "exchange",
            (0..rows as i32).map(|i| i % 30).collect::<Vec<_>>(),
        )
        .column(
            "symbol",
            (0..rows)
                .map(|i| format!("SYM{}USDT", i % 500))
                .collect::<Vec<_>>(),
        )
        .column("day", vec![day; rows])
        .column(
            "second",
            (0..rows as i32).map(|i| i % 86_400).collect::<Vec<_>>(),
        )
        .column("side", (0..rows as i32).map(|i| i % 2).collect::<Vec<_>>())
        .column(
            "price",
            (0..n).map(|i| 1_000_000 + i * 7).collect::<Vec<_>>(),
        )
        .column(
            "amount",
            (0..n).map(|i| i * 13 % 1_000_003).collect::<Vec<_>>(),
        )
        .column("trade_id", (0..rows as i32).collect::<Vec<_>>())
}

fn check(block: &Block<Complex>, rows: usize) {
    assert_eq!(block.row_count(), rows);
    for (i, row) in block.rows().enumerate() {
        let trade_id: i32 = row.get("trade_id").unwrap();
        assert_eq!(trade_id, i as i32);
        let exchange: i32 = row.get("exchange").unwrap();
        assert_eq!(exchange, (i % 30) as i32);
        let symbol: &str = row.get("symbol").unwrap();
        assert_eq!(symbol, format!("SYM{}USDT", i % 500));
        let day: NaiveDate = row.get("day").unwrap();
        assert_eq!(day, NaiveDate::from_ymd_opt(2026, 11, 27).unwrap());
        let second: i32 = row.get("second").unwrap();
        assert_eq!(second, (i % 86_400) as i32);
        let side: i32 = row.get("side").unwrap();
        assert_eq!(side, (i % 2) as i32);
        let price: i64 = row.get("price").unwrap();
        assert_eq!(price, 1_000_000 + i as i64 * 7);
        let amount: i64 = row.get("amount").unwrap();
        assert_eq!(amount, i as i64 * 13 % 1_000_003);
    }
}

async fn round_trip(client: Compression, server: Option<&str>) {
    round_trip_at_level(client, server, None).await
}

async fn round_trip_at_level(client: Compression, server: Option<&str>, zstd_level: Option<u64>) {
    let mut options = base_options().compression(client);
    if let Some(method) = server {
        options = options.with_setting("network_compression_method", method, true);
    }
    if let Some(level) = zstd_level {
        options = options.with_setting("network_zstd_compression_level", level, true);
    }
    let table = format!(
        "compression_{}_{}_{}",
        client,
        server.unwrap_or("default").to_lowercase(),
        zstd_level.map_or("default".to_string(), |level| level.to_string())
    );

    let pool = Pool::new(options);
    let mut handle = pool.get_handle().await.unwrap();
    handle
        .execute(format!("DROP TABLE IF EXISTS {table}"))
        .await
        .unwrap();
    handle
        .execute(format!(
            "CREATE TABLE {table} (
                exchange Int32, symbol String, day Date, second Int32,
                side Int32, price Int64, amount Int64, trade_id Int32
            ) ENGINE = Memory"
        ))
        .await
        .unwrap();

    handle.insert(&table, trades(ROWS)).await.unwrap();

    let block = handle
        .query(format!("SELECT * FROM {table} ORDER BY trade_id"))
        .fetch_all()
        .await
        .unwrap();
    check(&block, ROWS);

    handle.execute(format!("DROP TABLE {table}")).await.unwrap();
}

#[tokio::test]
async fn test_compression_none() {
    round_trip(Compression::None, None).await;
}

#[tokio::test]
async fn test_compression_lz4_server_default() {
    round_trip(Compression::Lz4, None).await;
}

#[tokio::test]
async fn test_compression_lz4_server_lz4() {
    round_trip(Compression::Lz4, Some("LZ4")).await;
}

#[tokio::test]
async fn test_compression_lz4_server_zstd() {
    round_trip(Compression::Lz4, Some("ZSTD")).await;
}

#[tokio::test]
async fn test_compression_zstd_server_default() {
    round_trip(Compression::Zstd, None).await;
}

#[tokio::test]
async fn test_compression_zstd_server_lz4() {
    round_trip(Compression::Zstd, Some("LZ4")).await;
}

#[tokio::test]
async fn test_compression_zstd_server_zstd() {
    round_trip(Compression::Zstd, Some("ZSTD")).await;
}

#[tokio::test]
async fn test_compression_zstd_level_1() {
    round_trip_at_level(Compression::Zstd, Some("ZSTD"), Some(1)).await;
}

#[tokio::test]
async fn test_compression_zstd_level_9() {
    round_trip_at_level(Compression::Zstd, Some("ZSTD"), Some(9)).await;
}
