//! `JSON` columns: an object of paths and values in each row, read as its
//! paths or as JSON text, written back with the types of its values,
//! inserted from JSON texts, gathered from replicated results, and read as
//! text when the server sends it so.

#![cfg(feature = "tokio_io")]

use std::{env, str::FromStr};

use clickhouse_rs::{
    types::{Block, Value},
    ClientHandle, Options, Pool,
};
use futures_util::TryStreamExt;

fn url() -> String {
    #[cfg(not(feature = "_tls"))]
    let default = "tcp://localhost:9000?compression=lz4&ping_timeout=2s&retry_timeout=3s";
    #[cfg(feature = "_tls")]
    let default = "tcp://localhost:9440?compression=lz4&ping_timeout=2s&retry_timeout=3s&secure=true&skip_verify=true";
    env::var("DATABASE_URL").unwrap_or_else(|_| default.into())
}

async fn client() -> ClientHandle {
    Pool::new(url()).get_handle().await.unwrap()
}

async fn blocks(client: &mut ClientHandle, query: &str) -> Vec<Block> {
    client
        .query(query)
        .stream_blocks()
        .try_collect()
        .await
        .unwrap()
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

async fn drop_tables(client: &mut ClientHandle, tables: &[&str]) {
    for table in tables {
        client.execute(format!("DROP TABLE {table}")).await.unwrap();
    }
}

/// A hash of the rows of `query` with the paths and types of its JSON
/// columns, `types`, summed, and the row count.
async fn digest(client: &mut ClientHandle, query: &str, types: &[&str]) -> (u64, u64) {
    let block = client
        .query(format!(
            "SELECT sum(cityHash64(toString(tuple(*)), {})) AS h, count() AS c FROM ({query})",
            types.join(", ")
        ))
        .fetch_all()
        .await
        .unwrap();
    (block.get(0, "h").unwrap(), block.get(0, "c").unwrap())
}

/// The paths and types of the JSON columns of `COLUMNS`.
const TYPES: &[&str] = &[
    J_TYPES,
    "toString(JSONAllPathsWithTypes(jt))",
    "toString(arrayMap(x -> JSONAllPathsWithTypes(x), aj))",
    "toString(JSONAllPathsWithTypes(assumeNotNull(d.JSON)))",
    "dynamicType(d)",
];

const J_TYPES: &str = "toString(JSONAllPathsWithTypes(j))";

const COLUMNS: &str = "id UInt32, j JSON, jt JSON(n UInt32, s.t String, SKIP skipped), \
                       aj Array(JSON), d Dynamic";

/// The row `id`: objects with numbers, strings, arrays with NULLs, nested
/// objects, arrays of objects, dates and booleans, and a JSON in a Dynamic.
const VALUES: &str = "SELECT number, \
    concat('{\"a\":', toString(number), \
           ',\"b\":{\"c\":\"x', toString(number % 7), '\",\"d\":[1,null,', toString(number % 3), ']}', \
           if(number % 2 = 0, ',\"e\":[{\"f\":1.5},{\"f\":2}]', ''), \
           if(number % 3 = 0, ',\"g\":true,\"h\":\"2020-01-01\"', ''), \
           if(number % 7 = 0, ',\"t\":\"2020-01-01 10:00:00.123\",\"u\":\"2020-01-02 03:04:05\"', ''), \
           if(number % 5 = 0, ',\"k\":-7,\"l\":\"q\\\\\"t\"', ''), '}')::JSON, \
    concat('{\"n\":', toString(number), ',\"s\":{\"t\":\"', toString(number), '\"},\"m\":', \
           toString(number % 4), ',\"skipped\":1}')::JSON(n UInt32, s.t String, SKIP skipped), \
    [concat('{\"p\":', toString(number), '}')::JSON, '{}'::JSON], \
    if(number % 2 = 0, concat('{\"q\":', toString(number), '}')::JSON::Dynamic, number::Dynamic) \
    FROM numbers(1000)";

#[tokio::test]
async fn test_json_round_trip() {
    let mut client = client().await;
    for table in ["json_source", "json_copy"] {
        recreate(&mut client, table, COLUMNS).await;
    }
    client
        .execute(format!("INSERT INTO json_source {VALUES}"))
        .await
        .unwrap();

    // The text of each object is the server's.
    let texts = "SELECT id, toString(j) AS j, toString(jt) AS jt, toString(aj) AS aj \
                 FROM json_source ORDER BY id";
    let mut expected = Vec::new();
    for block in blocks(&mut client, texts).await {
        for row in 0..block.row_count() {
            let j: String = block.get(row, "j").unwrap();
            let jt: String = block.get(row, "jt").unwrap();
            expected.push((j, jt));
        }
    }
    assert_eq!(expected.len(), 1000);
    let mut rows = 0;
    for block in blocks(&mut client, "SELECT * FROM json_source ORDER BY id").await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            let (j, jt) = &expected[id as usize];
            assert_eq!(&block.get::<String, _>(row, "j").unwrap(), j);
            assert_eq!(&block.get::<String, _>(row, "jt").unwrap(), jt);
            // The paths and their values.
            let Value::Json(paths) = block.get::<Value, _>(row, "jt").unwrap() else {
                panic!("not a JSON value");
            };
            let names: Vec<&str> = paths.iter().map(|(path, _)| path.as_str()).collect();
            assert_eq!(names, ["m", "n", "s.t"]);
            assert_eq!(paths[1].1.to_string(), id.to_string());
            rows += 1;
        }
        client.insert("json_copy", block).await.unwrap();
    }
    assert_eq!(rows, 1000);
    let columns = TYPES;
    let source = digest(&mut client, "SELECT * FROM json_source", columns).await;
    assert_eq!(source.1, 1000);
    assert_eq!(
        digest(&mut client, "SELECT * FROM json_copy", columns).await,
        source
    );
    drop_tables(&mut client, &["json_source", "json_copy"]).await;
}

#[tokio::test]
async fn test_json_from_texts() {
    let mut client = client().await;
    let columns = "id UInt32, j JSON(n UInt32)";
    for table in ["json_rust", "json_sql"] {
        recreate(&mut client, table, columns).await;
    }
    let text = |i: u32| {
        format!(
            "{{\"n\":{i},\"a\":{{\"b\":\"x{i}\"}},\"c\":[{},{}]}}",
            i % 3,
            i % 5
        )
    };
    let block = Block::new()
        .column("id", (0..300_u32).collect::<Vec<_>>())
        .column("j", (0..300).map(text).collect::<Vec<_>>());
    client.insert("json_rust", block).await.unwrap();
    let values: Vec<String> = (0..300).map(|i| format!("({i}, '{}')", text(i))).collect();
    client
        .execute(format!("INSERT INTO json_sql VALUES {}", values.join(", ")))
        .await
        .unwrap();
    let sql = digest(&mut client, "SELECT * FROM json_sql", &[J_TYPES]).await;
    assert_eq!(sql.1, 300);
    assert_eq!(
        digest(&mut client, "SELECT * FROM json_rust", &[J_TYPES]).await,
        sql
    );
    drop_tables(&mut client, &["json_rust", "json_sql"]).await;
}

#[tokio::test]
async fn test_replicated_json() {
    // The JSON columns of the left side of a JOIN come replicated.
    let mut client = client().await;
    recreate(&mut client, "json_left", COLUMNS).await;
    recreate(&mut client, "json_right", "id UInt32").await;
    recreate(&mut client, "json_joined", COLUMNS).await;
    client
        .execute(format!("INSERT INTO json_left {VALUES}"))
        .await
        .unwrap();
    client
        .execute("INSERT INTO json_right SELECT number % 3 FROM numbers(9)")
        .await
        .unwrap();
    let query = "SELECT l.id AS id, l.j AS j, l.jt AS jt, l.aj AS aj, l.d AS d \
                 FROM json_left AS l LEFT JOIN json_right AS r ON l.id % 4 = r.id";
    let mut rows = 0;
    for block in blocks(&mut client, query).await {
        rows += block.row_count();
        client.insert("json_joined", block).await.unwrap();
    }
    // Keys 0-2 meet three rows each, key 3 none.
    assert_eq!(rows, 250 * 3 * 3 + 250);
    let columns = TYPES;
    let joined = digest(&mut client, query, columns).await;
    assert_eq!(
        digest(&mut client, "SELECT * FROM json_joined", columns).await,
        joined
    );
    drop_tables(&mut client, &["json_left", "json_right", "json_joined"]).await;
}

#[tokio::test]
async fn test_json_as_text() {
    // With output_format_native_write_json_as_string, a string per row.
    let options = Options::from_str(&url()).unwrap().with_setting(
        "output_format_native_write_json_as_string",
        1,
        true,
    );
    let mut client = Pool::new(options).get_handle().await.unwrap();
    let block = client
        .query("SELECT '{\"a\":{\"b\":1}}'::JSON AS j, ['{\"c\":2}'::JSON] AS aj")
        .fetch_all()
        .await
        .unwrap();
    let j: String = block.get(0, "j").unwrap();
    assert_eq!(j, r#"{"a":{"b":1}}"#);
    let aj: Vec<String> = block.get(0, "aj").unwrap();
    assert_eq!(aj, [r#"{"c":2}"#]);
}

#[tokio::test]
async fn test_paths_past_the_limit() {
    // Of a JSON of one dynamic path, the server keeps the other paths with
    // their values in binary in its shared data; they are read as paths of
    // their own, and written back as such.
    let mut client = client().await;
    for table in ["json_limited", "json_limited_copy"] {
        recreate(&mut client, table, "id UInt32, j JSON(max_dynamic_paths=1)").await;
    }
    client
        .execute(
            "INSERT INTO json_limited SELECT number, concat('{\"a\":', toString(number), \
             ',\"b\":\"x', toString(number % 5), '\",\"c\":[1,', toString(number % 3), \
             '],\"d\":{\"e\":', toString(number / 2), '},\"f\":[{\"g\":', toString(number), '}]', \
             if(number % 4 = 0, ',\"h\":true', ''), '}')::JSON FROM numbers(500)",
        )
        .await
        .unwrap();
    let texts = "SELECT id, toString(j) AS t FROM json_limited ORDER BY id";
    let mut expected = Vec::new();
    for block in blocks(&mut client, texts).await {
        for row in 0..block.row_count() {
            expected.push(block.get::<String, _>(row, "t").unwrap());
        }
    }
    let mut rows = 0;
    for block in blocks(&mut client, "SELECT * FROM json_limited ORDER BY id").await {
        for row in 0..block.row_count() {
            let id: u32 = block.get(row, "id").unwrap();
            assert_eq!(
                block.get::<String, _>(row, "j").unwrap(),
                expected[id as usize]
            );
            rows += 1;
        }
        client.insert("json_limited_copy", block).await.unwrap();
    }
    assert_eq!(rows, 500);
    let source = digest(&mut client, "SELECT * FROM json_limited", &[J_TYPES]).await;
    assert_eq!(source.1, 500);
    assert_eq!(
        digest(&mut client, "SELECT * FROM json_limited_copy", &[J_TYPES]).await,
        source
    );
    drop_tables(&mut client, &["json_limited", "json_limited_copy"]).await;
}

#[tokio::test]
async fn test_shared_paths_with_times_round_trip() {
    // A shared path of an array of times is written back as one.
    let mut client = client().await;
    for table in ["json_times", "json_times_copy"] {
        recreate(&mut client, table, "id UInt32, j JSON(max_dynamic_paths=1)").await;
    }
    client
        .execute(
            "INSERT INTO json_times SELECT number, concat('{\"a\":', toString(number), \
             ',\"t\":[\"2020-01-01 00:00:0', toString(number % 10), '\"]}')::JSON FROM numbers(100)",
        )
        .await
        .unwrap();
    for block in blocks(&mut client, "SELECT * FROM json_times").await {
        client.insert("json_times_copy", block).await.unwrap();
    }
    let source = digest(&mut client, "SELECT * FROM json_times", &[J_TYPES]).await;
    assert_eq!(source.1, 100);
    assert_eq!(
        digest(&mut client, "SELECT * FROM json_times_copy", &[J_TYPES]).await,
        source
    );
    drop_tables(&mut client, &["json_times", "json_times_copy"]).await;
}
