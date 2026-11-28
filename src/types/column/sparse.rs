//! Sparse columns, which servers send to clients of revision 54465 and later
//! (`SerializationSparse`): a column of mostly default values comes as the
//! number of defaults before each other value, then those values alone. The
//! reader expands it into an ordinary column.

use std::{
    borrow::Cow,
    io::{self, Cursor},
};

use chrono_tz::Tz;

use crate::{
    binary::{Encoder, ReadEx},
    errors::{DriverError, Error, Result},
    types::column::{
        column_data::{ArcColumnData, ColumnData},
        ArcColumnWrapper,
    },
};

/// Marks the last group of defaults (`END_OF_GRANULE_FLAG`).
const END_OF_GRANULE: u64 = 1 << 62;

/// The serialization kinds of a column, as the server writes them after its
/// custom flag: a byte for the column.
#[derive(Debug, PartialEq)]
pub(crate) struct Kinds {
    sparse: bool,
}

impl Kinds {
    pub(crate) fn read<R: ReadEx>(reader: &mut R, type_name: &str) -> Result<Kinds> {
        let kind: u8 = reader.read_scalar()?;
        let sparse = match kind {
            0 => false,
            1 => true,
            _ => {
                return Err(deserialize_error(format!(
                    "serialization kind {kind} of {type_name} is not supported"
                )))
            }
        };
        Ok(Kinds { sparse })
    }
}

fn deserialize_error(message: String) -> Error {
    Error::Driver(DriverError::Deserialize(Cow::Owned(message)))
}

/// Loads `size` rows of a column of `type_name` serialized as `kinds` say.
pub(crate) fn load<R: ReadEx>(
    reader: &mut R,
    type_name: &str,
    size: usize,
    tz: Tz,
    kinds: &Kinds,
) -> Result<ArcColumnData> {
    if kinds.sparse {
        let rows = read_offsets(reader, size)?;
        log::trace!(
            "[sparse] {type_name}: {} values among {size} rows",
            rows.len()
        );
        let values =
            <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(reader, type_name, rows.len(), tz)?;
        return expand(&*values, &rows, size, type_name, tz);
    }
    <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(reader, type_name, size, tz)
}

/// The rows of the values of a sparse column of `size` rows: before each
/// value the number of defaults, and last the defaults that end the column.
fn read_offsets<R: ReadEx>(reader: &mut R, size: usize) -> Result<Vec<usize>> {
    let mut rows = Vec::new();
    let mut row = 0_usize;
    loop {
        let group = reader.read_uvarint()?;
        let defaults = usize::try_from(group & !END_OF_GRANULE).unwrap_or(usize::MAX);
        row = row.saturating_add(defaults);
        if group & END_OF_GRANULE != 0 {
            break;
        }
        if row >= size {
            return Err(deserialize_error(format!(
                "a sparse column of {size} rows has a value at row {row}"
            )));
        }
        rows.push(row);
        row += 1;
    }
    if row != size {
        return Err(deserialize_error(format!(
            "a sparse column of {size} rows ends at row {row}"
        )));
    }
    Ok(rows)
}

/// The `values` at `rows` among the defaults of a column of `size` rows, as
/// the dense column of `type_name` the server would have sent: their bytes
/// and those of the default (zero bytes for every type that can be sparse),
/// read by the ordinary loader, so the column is the same in every way.
fn expand(
    values: &(dyn ColumnData + Send + Sync),
    rows: &[usize],
    size: usize,
    type_name: &str,
    tz: Tz,
) -> Result<ArcColumnData> {
    let default =
        <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(&mut io::repeat(0), type_name, 1, tz)?;
    let mut encoder = Encoder::new();
    let mut next = rows.iter().enumerate().peekable();
    for row in 0..size {
        match next.peek() {
            Some(&(index, &value_row)) if value_row == row => {
                values.save(&mut encoder, index, index + 1);
                next.next();
            }
            _ => default.save(&mut encoder, 0, 1),
        }
    }
    let bytes = encoder.get_buffer();
    <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
        &mut Cursor::new(&bytes[..]),
        type_name,
        size,
        tz,
    )
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::types::Value;

    #[test]
    fn test_sparse_columns() {
        // Five rows of UInt32: 0, 7, 0, 0, 9.
        let mut encoder = Encoder::new();
        encoder.write(1_u8); // sparse
        encoder.uvarint(1); // one default, then a value
        encoder.uvarint(2); // two defaults, then a value
        encoder.uvarint(END_OF_GRANULE); // no defaults at the end
        encoder.write(7_u32);
        encoder.write(9_u32);
        let bytes = encoder.get_buffer();
        let mut reader = Cursor::new(&bytes[..]);
        let kinds = Kinds::read(&mut reader, "UInt32").unwrap();
        let column = load(&mut reader, "UInt32", 5, Tz::UTC, &kinds).unwrap();
        let values: Vec<Value> = (0..5).map(|row| Value::from(column.at(row))).collect();
        let expected: Vec<Value> = [0_u32, 7, 0, 0, 9].into_iter().map(Value::from).collect();
        assert_eq!(values, expected);
        assert_eq!(reader.position() as usize, bytes.len());

        // Offsets that do not cover the column are an error.
        let mut encoder = Encoder::new();
        encoder.uvarint(END_OF_GRANULE | 2);
        let bytes = encoder.get_buffer();
        assert!(read_offsets(&mut Cursor::new(&bytes[..]), 3).is_err());
    }

    #[test]
    fn test_sparse_times_keep_their_type() {
        // Three rows of DateTime64(3, 'Europe/Berlin'): default, -1 tick, default;
        // and of DateTime('Europe/Berlin'): 5 s, default, default.
        let mut encoder = Encoder::new();
        encoder.uvarint(1);
        encoder.uvarint(END_OF_GRANULE | 1);
        encoder.write(-1_i64);
        encoder.uvarint(0);
        encoder.uvarint(END_OF_GRANULE | 2);
        encoder.write(5_u32);
        let bytes = encoder.get_buffer();
        let mut reader = Cursor::new(&bytes[..]);
        let sparse = Kinds { sparse: true };
        for (type_name, expected) in [
            ("DateTime64(3, 'Europe/Berlin')", [0_i64, -1, 0]),
            ("DateTime('Europe/Berlin')", [5, 0, 0]),
        ] {
            let column = load(&mut reader, type_name, 3, Tz::UTC, &sparse).unwrap();
            let dense = <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
                &mut io::repeat(0),
                type_name,
                1,
                Tz::UTC,
            )
            .unwrap();
            assert_eq!(column.sql_type(), dense.sql_type(), "{type_name}");
            assert_eq!(column.get_timezone(), dense.get_timezone(), "{type_name}");
            let mut saved = Encoder::new();
            column.save(&mut saved, 0, 3);
            let mut wanted = Encoder::new();
            for ticks in expected {
                match type_name.starts_with("DateTime64") {
                    true => wanted.write(ticks),
                    false => wanted.write(ticks as u32),
                }
            }
            assert_eq!(saved.get_buffer(), wanted.get_buffer(), "{type_name}");
        }
    }
}
