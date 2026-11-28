//! BFloat16: read from the server, converted from `f32` as the server does,
//! inserted and iterated.

#![cfg(feature = "tokio_io")]

use std::env;

use clickhouse_rs::{types::BFloat16, Block, ClientHandle, Pool};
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
async fn test_bfloat16_from_the_server() {
    let mut client = client().await;
    let block = client
        .query(
            "SELECT CAST(1.5, 'BFloat16') AS x, CAST(-3.99, 'BFloat16') AS y, \
             toFloat32(CAST(-3.99, 'BFloat16')) AS y32, CAST(NULL, 'Nullable(BFloat16)') AS null, \
             [CAST(0.25, 'BFloat16'), CAST(-1e30, 'BFloat16')] AS arr, toUInt8(1) AS canary",
        )
        .fetch_all()
        .await
        .unwrap();

    assert_eq!(
        block.get_column("x").unwrap().sql_type().to_string(),
        "BFloat16"
    );
    let x: BFloat16 = block.get(0, "x").unwrap();
    assert_eq!(f32::from(x), 1.5);
    // The server truncates -3.99 to the BFloat16 below it, as we do.
    let y: BFloat16 = block.get(0, "y").unwrap();
    let y32: f32 = block.get(0, "y32").unwrap();
    assert_eq!(f32::from(y), y32);
    assert_eq!(y, BFloat16::from(-3.99_f32));
    let null: Option<BFloat16> = block.get(0, "null").unwrap();
    assert_eq!(null, None);
    let arr: Vec<BFloat16> = block.get(0, "arr").unwrap();
    assert_eq!(
        arr,
        vec![BFloat16::from(0.25_f32), BFloat16::from(-1e30_f32)]
    );
    let canary: u8 = block.get(0, "canary").unwrap();
    assert_eq!(canary, 1);
}

#[tokio::test]
async fn test_bfloat16_round_trip() {
    let mut client = client().await;
    client
        .execute("DROP TABLE IF EXISTS bfloat16_round_trip")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE bfloat16_round_trip (
                id UInt32, b BFloat16, n Nullable(BFloat16), a Array(BFloat16)
            ) ENGINE = Memory",
        )
        .await
        .unwrap();

    let b: Vec<BFloat16> = [1.0_f32, -0.5, 3.0e38]
        .into_iter()
        .map(BFloat16::from)
        .collect();
    let n = vec![
        Some(BFloat16::from(2.0_f32)),
        None,
        Some(BFloat16::from(-0.0_f32)),
    ];
    let a = vec![vec![BFloat16::from(1.25_f32)], vec![], vec![b[0], b[1]]];
    let block = Block::new()
        .column("id", vec![0_u32, 1, 2])
        .column("b", b.clone())
        .column("n", n.clone())
        .column("a", a.clone());
    client.insert("bfloat16_round_trip", block).await.unwrap();

    let query = "SELECT b, n, a, toFloat32(b) AS b32 FROM bfloat16_round_trip ORDER BY id";
    let block = client.query(query).fetch_all().await.unwrap();
    for row in 0..3 {
        let read: BFloat16 = block.get(row, "b").unwrap();
        assert_eq!(read.to_bits(), b[row].to_bits(), "row {row}");
        let b32: f32 = block.get(row, "b32").unwrap();
        assert_eq!(b32, f32::from(b[row]), "row {row}: the server's f32");
        let read: Option<BFloat16> = block.get(row, "n").unwrap();
        assert_eq!(read, n[row], "row {row}");
        let read: Vec<BFloat16> = block.get(row, "a").unwrap();
        assert_eq!(read, a[row], "row {row}");
    }

    // The column iterator reads the 2-byte values in place.
    let blocks: Vec<Block> = client
        .query(query)
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();
    let iterated: Vec<u16> = blocks
        .iter()
        .flat_map(|block| {
            block
                .get_column("b")
                .unwrap()
                .iter::<BFloat16>()
                .unwrap()
                .map(|x| x.to_bits())
        })
        .collect();
    assert_eq!(iterated, b.iter().map(|x| x.to_bits()).collect::<Vec<_>>());

    client
        .execute("DROP TABLE bfloat16_round_trip")
        .await
        .unwrap();
}
