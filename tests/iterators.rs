//! The fast column iterators on columns the server sends: nested types and
//! results of several blocks.

#![cfg(feature = "tokio_io")]

use std::{collections::HashMap, env};

use clickhouse_rs::{Block, ClientHandle, Pool};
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
async fn test_map_with_array_keys() {
    let mut client = client().await;
    let blocks: Vec<Block> = client
        .query(
            "SELECT CAST(map([1, 2], 3, [4], 5), 'Map(Array(UInt64), UInt64)') AS m \
             UNION ALL SELECT CAST(map([], 6), 'Map(Array(UInt64), UInt64)')",
        )
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();

    let mut maps: Vec<HashMap<Vec<u64>, u64>> = Vec::new();
    for block in &blocks {
        let column = block.get_column("m").unwrap();
        for map in column.iter::<HashMap<Vec<u64>, u64>>().unwrap() {
            // The keys are read from the key arrays, not from the map's own
            // offsets.
            maps.push(
                map.into_iter()
                    .map(|(k, v)| (k.into_iter().copied().collect(), *v))
                    .collect(),
            );
        }
    }
    maps.sort_by_key(|m| m.values().copied().max());
    assert_eq!(
        maps,
        vec![
            HashMap::from([(vec![1, 2], 3), (vec![4], 5)]),
            HashMap::from([(vec![], 6)]),
        ]
    );
}

#[tokio::test]
async fn test_complex_column_of_several_blocks() {
    let mut client = client().await;
    let block = client
        .query("SELECT number FROM system.numbers LIMIT 100000 SETTINGS max_block_size = 10000")
        .fetch_all()
        .await
        .unwrap();

    let column = &block.columns()[0];
    let sum: u64 = column.iter::<u64>().unwrap().sum();
    assert_eq!(sum, (0..100_000_u64).sum());
    assert!(column.iter::<u32>().is_err());
}

/// A map of arrays of byte strings, as the iterator reads it.
type ArrayMap<'a> = HashMap<Vec<&'a [u8]>, Vec<&'a [u8]>>;

#[tokio::test]
async fn test_map_keys_of_fixed_strings() {
    let mut client = client().await;
    let blocks: Vec<Block> = client
        .query(
            "SELECT CAST(map('abcd', 'values01'), 'Map(FixedString(4), FixedString(8))') AS f, \
             CAST(map(['k1', 'k2'], ['v1'], ['k3'], ['v2', 'v3', 'v4']), \
                  'Map(Array(FixedString(2)), Array(FixedString(2)))') AS a",
        )
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();
    let block = &blocks[0];

    let f: Vec<HashMap<&[u8], &[u8]>> = block
        .get_column("f")
        .unwrap()
        .iter::<HashMap<&[u8], &[u8]>>()
        .unwrap()
        .collect();
    assert_eq!(f, vec![HashMap::from([(&b"abcd"[..], &b"values01"[..])])]);

    // Keys and values of different lengths and contents: each is read from
    // its own column.
    let a: Vec<ArrayMap> = block
        .get_column("a")
        .unwrap()
        .iter::<ArrayMap>()
        .unwrap()
        .collect();
    let expected: ArrayMap = HashMap::from([
        (vec![&b"k1"[..], &b"k2"[..]], vec![&b"v1"[..]]),
        (vec![&b"k3"[..]], vec![&b"v2"[..], &b"v3"[..], &b"v4"[..]]),
    ]);
    assert_eq!(a, vec![expected]);
}

#[tokio::test]
async fn test_map_keys_of_nullable_arrays() {
    let mut client = client().await;
    let blocks: Vec<Block> = client
        .query(
            "SELECT CAST(map([1, NULL, 3], 7, [NULL], 8), \
                  'Map(Array(Nullable(UInt8)), UInt8)') AS m",
        )
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();

    // The nulls and the payload of the keys come from the key arrays, not
    // from the values.
    let maps: Vec<HashMap<Vec<Option<&u8>>, &u8>> = blocks[0]
        .get_column("m")
        .unwrap()
        .iter::<HashMap<Vec<Option<u8>>, u8>>()
        .unwrap()
        .collect();
    let expected: HashMap<Vec<Option<&u8>>, &u8> =
        HashMap::from([(vec![Some(&1), None, Some(&3)], &7), (vec![None], &8)]);
    assert_eq!(maps, vec![expected]);
}

#[tokio::test]
async fn test_low_cardinality_read_as_its_dictionary_type_is_an_error() {
    use chrono::NaiveDate;

    let mut client = client().await;
    let blocks: Vec<Block> = client
        .query("SELECT CAST(toDate('2026-11-28') + number % 2, 'LowCardinality(Date)') AS d FROM numbers(4) SETTINGS allow_suspicious_low_cardinality_types = 1")
        .stream_blocks()
        .try_collect()
        .await
        .unwrap();
    let column = blocks[0].get_column("d").unwrap();
    let dates: Vec<NaiveDate> = column.iter::<NaiveDate>().unwrap().collect();
    assert_eq!(dates.len(), 4, "rows, not dictionary entries");
    assert_eq!(dates[0], dates[2]);
    assert_ne!(dates[0], dates[1]);

    use clickhouse_rs::types::{column::iter::Iterable, Simple, SqlType};
    assert!(<NaiveDate as Iterable<Simple>>::iter(column, SqlType::Date).is_err());
}
