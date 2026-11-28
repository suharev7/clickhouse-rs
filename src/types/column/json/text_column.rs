//! JSON as text: a string per row after the structure of version 1, as the
//! server sends it with `output_format_native_write_json_as_string` and
//! reads it on insert.

use chrono_tz::Tz;

use super::VERSION_STRING;
use crate::{
    binary::{Encoder, ReadEx},
    errors::{Error, Result},
    types::{
        column::column_data::{BoxColumnData, ColumnData},
        SqlType, Value, ValueRef,
    },
};

/// JSON as text: a string per row, in the structure of version 1.
pub(crate) struct JsonTextColumnData {
    /// The type's own name, `JSON(...)`.
    name: String,
    texts: Vec<Vec<u8>>,
}

impl JsonTextColumnData {
    pub(crate) fn load<R: ReadEx>(reader: &mut R, name: String, size: usize) -> Result<Self> {
        let mut texts = Vec::with_capacity(size.min(1 << 16));
        for _ in 0..size {
            let mut text = Vec::new();
            reader.read_str_onto(&mut text)?;
            texts.push(text);
        }
        Ok(JsonTextColumnData { name, texts })
    }

    /// The JSON texts of `column`, a String column, for a JSON column of the
    /// type `name`.
    pub(crate) fn from_column(
        column: &(dyn ColumnData + Send + Sync),
        name: String,
    ) -> Result<Self> {
        let texts = (0..column.len())
            .map(|row| match column.at(row) {
                ValueRef::String(text) => Ok(text.to_vec()),
                value => Err(Error::Other(
                    format!("a JSON column takes no value {value} of row {row}").into(),
                )),
            })
            .collect::<Result<_>>()?;
        Ok(JsonTextColumnData { name, texts })
    }
}

impl ColumnData for JsonTextColumnData {
    fn sql_type(&self) -> SqlType {
        SqlType::Json(self.name.clone())
    }

    fn save(&self, encoder: &mut Encoder, start: usize, end: usize) {
        for text in &self.texts[start..end] {
            encoder.byte_string(text);
        }
    }

    fn save_prefix(&self, encoder: &mut Encoder) {
        encoder.write(VERSION_STRING);
    }

    fn len(&self) -> usize {
        self.texts.len()
    }

    /// A JSON text, or an object as its text.
    fn push(&mut self, value: Value) {
        match value {
            Value::String(text) => self.texts.push(text.to_vec()),
            value @ Value::Json(_) => self.texts.push(value.to_string().into_bytes()),
            value => panic!("a JSON column of texts takes no value of {value:?}"),
        }
    }

    fn at(&self, index: usize) -> ValueRef<'_> {
        ValueRef::String(&self.texts[index])
    }

    fn clone_instance(&self) -> BoxColumnData {
        Box::new(JsonTextColumnData {
            name: self.name.clone(),
            texts: self.texts.clone(),
        })
    }

    fn get_timezone(&self) -> Option<Tz> {
        None
    }
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn test_texts() {
        let mut encoder = Encoder::new();
        encoder.string("{\"a\":1}");
        encoder.string("{}");
        let input = encoder.get_buffer();
        let column =
            JsonTextColumnData::load(&mut Cursor::new(&input[..]), "JSON".into(), 2).unwrap();
        let mut saved = Encoder::new();
        column.save_prefix(&mut saved);
        column.save(&mut saved, 0, 2);
        let mut expected = Encoder::new();
        expected.write(VERSION_STRING);
        expected.write_bytes(&input);
        assert_eq!(saved.get_buffer(), expected.get_buffer());
        assert_eq!(column.at(0).to_string(), "{\"a\":1}");
    }
}
