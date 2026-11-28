//! Int256 and UInt256: inserted, read back and compared with the server's
//! own text, and read from values the server computes.

#![cfg(feature = "tokio_io")]

use std::env;

use clickhouse_rs::{
    types::{Int256, UInt256},
    Block, ClientHandle, Pool,
};
use futures_util::TryStreamExt;

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

#[tokio::test]
async fn test_int256_round_trip() {
    let mut client = client().await;
    let signed = vec![
        Int256::MIN,
        Int256::from(-1),
        Int256::ZERO,
        Int256::from(i128::MAX),
        Int256::MAX,
    ];
    let unsigned = vec![
        UInt256::ZERO,
        UInt256::from(1_u8),
        UInt256::from(u128::MAX),
        "18446744073709551616000000000000000000000".parse().unwrap(),
        UInt256::MAX,
    ];
    let nullable: Vec<Option<Int256>> = signed
        .iter()
        .enumerate()
        .map(|(i, v)| (i % 2 == 0).then_some(*v))
        .collect();
    let arrays: Vec<Vec<UInt256>> = (0..unsigned.len())
        .map(|i| unsigned[..i].to_vec())
        .collect();

    client
        .execute("DROP TABLE IF EXISTS int256_round_trip")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE int256_round_trip (
                id UInt32, i Int256, u UInt256, n Nullable(Int256), a Array(UInt256)
            ) ENGINE = Memory",
        )
        .await
        .unwrap();
    let block = Block::new()
        .column("id", (0..signed.len() as u32).collect::<Vec<_>>())
        .column("i", signed.clone())
        .column("u", unsigned.clone())
        .column("n", nullable.clone())
        .column("a", arrays.clone());
    client.insert("int256_round_trip", block).await.unwrap();

    let query = "SELECT id, i, u, n, a, toString(i) AS i_text, toString(u) AS u_text \
                 FROM int256_round_trip ORDER BY id";
    let block = client.query(query).fetch_all().await.unwrap();
    for row in 0..signed.len() {
        let i: Int256 = block.get(row, "i").unwrap();
        assert_eq!(i, signed[row], "row {row}");
        let text: String = block.get(row, "i_text").unwrap();
        assert_eq!(i.to_string(), text, "row {row}: our text vs the server's");
        let u: UInt256 = block.get(row, "u").unwrap();
        assert_eq!(u, unsigned[row], "row {row}");
        let text: String = block.get(row, "u_text").unwrap();
        assert_eq!(u.to_string(), text, "row {row}: our text vs the server's");
        let n: Option<Int256> = block.get(row, "n").unwrap();
        assert_eq!(n, nullable[row], "row {row}");
        let a: Vec<UInt256> = block.get(row, "a").unwrap();
        assert_eq!(a, arrays[row], "row {row}");
    }

    // The column iterator reads the 32-byte values in place.
    let blocks: Vec<Block> = client
        .query(query)
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();
    let iterated: Vec<Int256> = blocks
        .iter()
        .flat_map(|b| {
            b.get_column("i")
                .unwrap()
                .iter::<Int256>()
                .unwrap()
                .copied()
        })
        .collect();
    assert_eq!(iterated, signed);

    client
        .execute("DROP TABLE int256_round_trip")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_int256_from_the_server() {
    let mut client = client().await;
    let block = client
        .query(
            "SELECT toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564819968') AS min, \
             toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935') AS max, \
             toInt256(number) * toInt256('100000000000000000000000000000000000000') AS big \
             FROM numbers(3)",
        )
        .fetch_all()
        .await
        .unwrap();

    let min: Int256 = block.get(0, "min").unwrap();
    assert_eq!(min, Int256::MIN);
    let max: UInt256 = block.get(0, "max").unwrap();
    assert_eq!(max, UInt256::MAX);
    let big: Int256 = block.get(2, "big").unwrap();
    assert_eq!(big.to_string(), "200000000000000000000000000000000000000");
    assert_eq!(
        i128::try_from(big),
        Err(clickhouse_rs::types::Int256Error::OutOfRange)
    );
    let small: Int256 = block.get(1, "big").unwrap();
    assert_eq!(
        i128::try_from(small),
        Ok(100_000_000_000_000_000_000_000_000_000_000_000_000)
    );
}
