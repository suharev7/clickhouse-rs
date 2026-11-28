//! The column of a JSON's paths: the typed ones, then the dynamic ones,
//! each in the order of the paths; the shared data is always empty.

use std::{collections::HashSet, io, sync::Arc};

use chrono_tz::Tz;
use either::Either;

use super::{bad, parse_json_type, shared::read_shared, VERSION_V1, VERSION_V2};
use crate::{
    binary::{Encoder, ReadEx},
    errors::{Error, Result},
    types::{
        column::{
            column_data::{ArcColumnData, BoxColumnData, ColumnData},
            variant::make_mut,
            ArcColumnWrapper,
        },
        SqlType, Value, ValueRef,
    },
};

/// An empty column of the type `type_name`.
fn empty_column(type_name: &str, tz: Tz) -> Result<ArcColumnData> {
    <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(&mut io::empty(), type_name, 0, tz)
}

pub(crate) struct JsonColumnData {
    /// The type's own name, `JSON(...)`.
    name: String,
    /// The typed paths in the order of their names.
    typed: Vec<(String, ArcColumnData)>,
    /// The dynamic paths in the order of their names, each a Dynamic.
    dynamic: Vec<(String, ArcColumnData)>,
    len: usize,
    tz: Tz,
}

impl JsonColumnData {
    /// Loads the data of `size` rows of a resolved JSON of `name`.
    pub(crate) fn load<R: ReadEx>(
        reader: &mut R,
        name: String,
        typed: Vec<(String, &str)>,
        dynamic: Vec<(String, &str)>,
        size: usize,
        tz: Tz,
    ) -> Result<Self> {
        let mut load = |paths: Vec<(String, &str)>| {
            paths
                .into_iter()
                .map(|(path, type_name)| {
                    let column = <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
                        &mut *reader,
                        type_name,
                        size,
                        tz,
                    )?;
                    Ok((path, column))
                })
                .collect::<Result<Vec<_>>>()
        };
        let typed = load(typed)?;
        let mut dynamic = load(dynamic)?;
        // The paths past the limit become dynamic paths of their own.
        for (path, column) in read_shared(reader, size, tz)? {
            let typed_too = typed.iter().any(|(name, _)| *name == path);
            match dynamic.binary_search_by(|(name, _)| name.as_str().cmp(&path)) {
                Err(index) if !typed_too => dynamic.insert(index, (path, column)),
                _ => {
                    return Err(bad(format!(
                        "the shared JSON path {path} is not shared only"
                    )))
                }
            }
        }
        Ok(JsonColumnData {
            name,
            typed,
            dynamic,
            len: size,
            tz,
        })
    }

    /// A column of no rows of the type `name`: its typed paths, and no
    /// dynamic ones yet.
    pub(crate) fn empty(name: String, tz: Tz) -> Result<Self> {
        let typed = parse_json_type(&name)
            .ok_or_else(|| Error::Other(format!("{name} is not a JSON type").into()))?
            .into_iter()
            .map(|(path, type_name)| Ok((path, empty_column(type_name, tz)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok(JsonColumnData {
            name,
            typed,
            dynamic: Vec::new(),
            len: 0,
            tz,
        })
    }

    /// The structure of version 2 (0 for servers before revision 54473,
    /// whose limit of paths is their number, as the server writes it), then
    /// the prefixes of the paths.
    fn save_structure(&self, encoder: &mut Encoder) {
        if encoder.dynamic_v1() {
            encoder.write(VERSION_V1);
            encoder.uvarint(self.dynamic.len() as u64);
        } else {
            encoder.write(VERSION_V2);
        }
        encoder.uvarint(self.dynamic.len() as u64);
        for (path, _) in &self.dynamic {
            encoder.string(path);
        }
        for (_, column) in self.typed.iter().chain(&self.dynamic) {
            column.save_prefix(encoder);
        }
    }

    /// The index of the dynamic path `path`, made with NULL rows when there
    /// is none.
    fn dynamic_path(&mut self, path: &str) -> usize {
        match self
            .dynamic
            .binary_search_by(|(name, _)| name.as_str().cmp(path))
        {
            Ok(index) => index,
            Err(index) => {
                let mut column: ArcColumnData =
                    empty_column("Dynamic", self.tz).expect("an empty Dynamic column");
                let data = make_mut(&mut column);
                for _ in 0..self.len {
                    data.push(Value::Nullable(Either::Left(&SqlType::String)));
                }
                self.dynamic.insert(index, (path.to_owned(), column));
                index
            }
        }
    }
}

impl ColumnData for JsonColumnData {
    fn sql_type(&self) -> SqlType {
        SqlType::Json(self.name.clone())
    }

    fn save(&self, encoder: &mut Encoder, start: usize, end: usize) {
        for (_, column) in self.typed.iter().chain(&self.dynamic) {
            column.save(encoder, start, end);
        }
        // No paths past the limit: the end of every row's empty array.
        for _ in start..end {
            encoder.write(0_u64);
        }
    }

    fn save_prefix(&self, encoder: &mut Encoder) {
        self.save_structure(encoder);
    }

    fn len(&self) -> usize {
        self.len
    }

    /// An object of paths and values: each path takes its value (the first
    /// of a path given twice), a typed one its type's default when it has
    /// none, a dynamic one NULL.
    fn push(&mut self, value: Value) {
        let Value::Json(paths) = value else {
            panic!("a JSON column takes no value of {value:?}");
        };
        let mut set = vec![false; self.typed.len()];
        let mut pushed = HashSet::with_capacity(paths.len());
        for (path, value) in paths.iter() {
            if let Ok(index) = self
                .typed
                .binary_search_by(|(name, _)| name.as_str().cmp(path))
            {
                if !set[index] {
                    make_mut(&mut self.typed[index].1).push(value.clone());
                    set[index] = true;
                }
            } else if !pushed.contains(path.as_str()) {
                let index = self.dynamic_path(path);
                make_mut(&mut self.dynamic[index].1).push(value.clone());
                pushed.insert(path.as_str());
            }
        }
        for (index, set) in set.into_iter().enumerate() {
            if !set {
                let column = make_mut(&mut self.typed[index].1);
                let default = Value::default(column.sql_type());
                column.push(default);
            }
        }
        for (path, column) in &mut self.dynamic {
            if !pushed.contains(path.as_str()) {
                make_mut(column).push(Value::Nullable(Either::Left(&SqlType::String)));
            }
        }
        self.len += 1;
    }

    /// The typed paths with their values and the dynamic paths that have
    /// one, in the order of the paths.
    fn at(&self, index: usize) -> ValueRef<'_> {
        let mut paths: Vec<(&str, ValueRef<'_>)> = self
            .typed
            .iter()
            .map(|(path, column)| (path.as_str(), column.at(index)))
            .collect();
        for (path, column) in &self.dynamic {
            match column.at(index) {
                ValueRef::Nullable(Either::Left(_)) => {}
                ValueRef::Nullable(Either::Right(value)) => paths.push((path, *value)),
                value => paths.push((path, value)),
            }
        }
        paths.sort_by(|a, b| a.0.cmp(b.0));
        ValueRef::Json(Arc::new(paths))
    }

    fn clone_instance(&self) -> BoxColumnData {
        Box::new(JsonColumnData {
            name: self.name.clone(),
            typed: self.typed.clone(),
            dynamic: self.dynamic.clone(),
            len: self.len,
            tz: self.tz,
        })
    }

    fn get_timezone(&self) -> Option<Tz> {
        None
    }

    fn json_parts(&self) -> Option<(&[(String, ArcColumnData)], &[(String, ArcColumnData)])> {
        Some((&self.typed, &self.dynamic))
    }
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use super::*;
    use crate::types::column::json::{parse_resolved_json, read_json_prefix, ResolvedJson};

    /// The prefix and data of three rows of `JSON(n UInt8)` with the dynamic
    /// path `s.t`: {"n": 1, "s": {"t": "x"}}, {"n": 2}, {"n": 0}.
    fn three_rows() -> Vec<u8> {
        let mut encoder = Encoder::new();
        encoder.write(VERSION_V2);
        encoder.uvarint(1);
        encoder.string("s.t");
        // The Dynamic of `s.t`: String, then its Variant's mode.
        encoder.write(2_u64);
        encoder.uvarint(1);
        encoder.string("String");
        encoder.write(0_u64);
        // n
        encoder.write_bytes(&[1, 2, 0]);
        // s.t: Variant(SharedVariant, String)
        encoder.write_bytes(&[1, 255, 255]);
        encoder.string("x");
        // shared data: three empty arrays
        for _ in 0..3 {
            encoder.write(0_u64);
        }
        encoder.get_buffer()
    }

    #[test]
    fn test_load_and_save() {
        let input = three_rows();
        let mut cursor = Cursor::new(&input[..]);
        let resolved = read_json_prefix(&mut cursor, "JSON(n UInt8)").unwrap();
        let Some(ResolvedJson::Paths {
            name,
            typed,
            dynamic,
        }) = parse_resolved_json(&resolved)
        else {
            panic!("{resolved}");
        };
        let column = JsonColumnData::load(&mut cursor, name, typed, dynamic, 3, Tz::UTC).unwrap();
        assert_eq!(cursor.position() as usize, input.len());
        let texts: Vec<String> = (0..3).map(|row| column.at(row).to_string()).collect();
        assert_eq!(
            texts,
            [r#"{"n":1,"s":{"t":"x"}}"#, r#"{"n":2}"#, r#"{"n":0}"#]
        );
        assert_eq!(column.sql_type().to_string(), "JSON(n UInt8)");

        let mut encoder = Encoder::new();
        column.save_prefix(&mut encoder);
        column.save(&mut encoder, 0, 3);
        assert_eq!(encoder.get_buffer(), input);
    }

    #[test]
    fn test_paths_past_the_limit_are_dynamic_paths() {
        // Two rows: {"a": 1}, then {"a": "x", "b": [] of Array(String)}, all
        // in the shared data.
        let mut one = vec![0x0A_u8];
        one.extend(1_i64.to_le_bytes());
        let mut encoder = Encoder::new();
        encoder.write(1_u64);
        encoder.write(3_u64);
        for path in ["a", "a", "b"] {
            encoder.string(path);
        }
        encoder.byte_string(&one);
        encoder.byte_string([0x15, 1, b'x']);
        encoder.byte_string([0x1E, 0x15, 0]);
        let input = encoder.get_buffer();
        let mut cursor = Cursor::new(&input[..]);
        let column =
            JsonColumnData::load(&mut cursor, "JSON".into(), vec![], vec![], 2, Tz::UTC).unwrap();
        assert_eq!(cursor.position() as usize, input.len());
        let texts: Vec<String> = (0..2).map(|row| column.at(row).to_string()).collect();
        assert_eq!(texts, [r#"{"a":1}"#, r#"{"a":"x","b":[]}"#]);
        let paths: Vec<&str> = column
            .dynamic
            .iter()
            .map(|(path, _)| path.as_str())
            .collect();
        assert_eq!(paths, ["a", "b"]);

        // Ends that go back are an error.
        let mut encoder = Encoder::new();
        encoder.write(2_u64);
        encoder.write(1_u64);
        let input = encoder.get_buffer();
        let err = JsonColumnData::load(
            &mut Cursor::new(&input[..]),
            "JSON".into(),
            vec![],
            vec![],
            2,
            Tz::UTC,
        )
        .err()
        .expect("ends that go back");
        assert!(err.to_string().contains("shared data"), "{err}");
    }

    #[test]
    fn test_pushed_objects() {
        let mut column = JsonColumnData::empty("JSON(n UInt8)".into(), Tz::UTC).unwrap();
        let object = |paths: Vec<(&str, Value)>| {
            Value::Json(Arc::new(
                paths
                    .into_iter()
                    .map(|(path, value)| (path.to_owned(), value))
                    .collect(),
            ))
        };
        column.push(object(vec![
            ("n", Value::from(1_u8)),
            ("s.t", Value::from("x")),
        ]));
        column.push(object(vec![("n", Value::from(2_u8))]));
        column.push(object(vec![]));
        let mut encoder = Encoder::new();
        column.save_prefix(&mut encoder);
        column.save(&mut encoder, 0, 3);
        assert_eq!(encoder.get_buffer(), three_rows());

        // Version 0 for servers before revision 54473.
        let mut encoder = Encoder::new();
        encoder.set_dynamic_v1(true);
        JsonColumnData::empty("JSON".into(), Tz::UTC)
            .unwrap()
            .save_prefix(&mut encoder);
        let mut expected = Encoder::new();
        expected.write(VERSION_V1);
        expected.uvarint(0);
        expected.uvarint(0);
        assert_eq!(encoder.get_buffer(), expected.get_buffer());
    }
}
