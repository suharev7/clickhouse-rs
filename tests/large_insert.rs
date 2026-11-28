//! An insert of more rows than one chunk (`INSERT_BLOCK_SIZE`, 1,048,576)
//! is sent chunk by chunk; the arrays of the later chunks arrive as they
//! were.

#![cfg(feature = "tokio_io")]

use std::env;

use clickhouse_rs::{types::Block, ClientHandle, Pool};

async fn client() -> ClientHandle {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    let url = env::var("DATABASE_URL").unwrap_or_else(|_| default.into());
    Pool::new(url).get_handle().await.unwrap()
}

/// A hash of every row of `table`, summed, and the row count.
async fn digest(client: &mut ClientHandle, table: &str) -> (u64, u64) {
    let block = client
        .query(format!(
            "SELECT sum(cityHash64(toString(tuple(*)))) AS h, count() AS c FROM {table}"
        ))
        .fetch_all()
        .await
        .unwrap();
    (block.get(0, "h").unwrap(), block.get(0, "c").unwrap())
}

#[tokio::test]
async fn test_arrays_after_the_first_chunk() {
    let mut client = client().await;
    let columns = "id UInt32, a Array(UInt8), s Array(String)";
    for table in ["large_rust", "large_sql"] {
        client
            .execute(format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
        client
            .execute(format!("CREATE TABLE {table} ({columns}) ENGINE = Memory"))
            .await
            .unwrap();
    }
    let rows = 1_200_000_u32;
    let block = Block::new()
        .column("id", (0..rows).collect::<Vec<_>>())
        .column(
            "a",
            (0..rows)
                .map(|i| (0..(i % 3) as u8).collect::<Vec<u8>>())
                .collect::<Vec<_>>(),
        )
        .column(
            "s",
            (0..rows)
                .map(|i| {
                    (0..i % 2)
                        .map(|j| format!("{i}.{j}"))
                        .collect::<Vec<String>>()
                })
                .collect::<Vec<_>>(),
        );
    client.insert("large_rust", block).await.unwrap();
    client
        .execute(format!(
            "INSERT INTO large_sql SELECT number, range(number % 3)::Array(UInt8), \
             arrayMap(j -> concat(toString(number), '.', toString(j)), range(number % 2)) \
             FROM numbers({rows})"
        ))
        .await
        .unwrap();
    let sql = digest(&mut client, "large_sql").await;
    assert_eq!(sql.1, u64::from(rows));
    assert_eq!(digest(&mut client, "large_rust").await, sql);

    for table in ["large_rust", "large_sql"] {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}
