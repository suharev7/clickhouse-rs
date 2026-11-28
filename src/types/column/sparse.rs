//! Columns of a special serialization kind (`SerializationInfo`), which the
//! server sends to clients that know them:
//!
//! - sparse (revision 54465; Nullable ones from 54483,
//!   `SerializationSparse`): a column of mostly defaults comes as the number
//!   of defaults before each other value, then those values alone;
//! - replicated (54482, `SerializationReplicated`): the results of a `JOIN`,
//!   `ARRAY JOIN` or a lambda's captures come as an index per row into a
//!   column of the distinct rows, which may be sparse itself.
//!
//! The reader turns both into ordinary columns.

use std::borrow::Cow;

use chrono_tz::Tz;

use crate::{
    binary::ReadEx,
    errors::{DriverError, Error, Result},
    types::column::{
        column_data::{ArcColumnData, ColumnData},
        gather::{gather, gather_into_nullable, nullable_inner},
        ArcColumnWrapper,
    },
};

/// Marks the last group of defaults (`END_OF_GRANULE_FLAG`).
pub(super) const END_OF_GRANULE: u64 = 1 << 62;

/// `SerializationKind`: the kinds in a stack of them.
const KIND_DEFAULT: u8 = 0;
const KIND_SPARSE: u8 = 1;
const KIND_REPLICATED: u8 = 3;

/// The serialization kinds of a column, as the server writes them after its
/// custom flag (`serialializeKindStackBinary`).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Kinds {
    pub(super) sparse: bool,
    pub(super) replicated: bool,
}

impl Kinds {
    pub(crate) fn read<R: ReadEx>(reader: &mut R, type_name: &str) -> Result<Kinds> {
        // The stacks of their own, or 5 and the kinds of the stack.
        let stack = match reader.read_scalar::<u8>()? {
            0 => vec![KIND_DEFAULT],
            1 => vec![KIND_DEFAULT, KIND_SPARSE],
            4 => vec![KIND_DEFAULT, KIND_REPLICATED],
            5 => {
                let count = reader.read_uvarint()?;
                if count > 4 {
                    return Err(unsupported(type_name, &format!("a stack of {count} kinds")));
                }
                (0..count)
                    .map(|_| reader.read_scalar::<u8>())
                    .collect::<Result<_>>()?
            }
            kind => return Err(unsupported(type_name, &format!("kind {kind}"))),
        };
        // Sparse inside replicated, as `canonical_kind_order` has them.
        let (sparse, replicated) = match stack[..] {
            [KIND_DEFAULT] => (false, false),
            [KIND_DEFAULT, KIND_SPARSE] => (true, false),
            [KIND_DEFAULT, KIND_REPLICATED] => (false, true),
            [KIND_DEFAULT, KIND_SPARSE, KIND_REPLICATED] => (true, true),
            _ => return Err(unsupported(type_name, &format!("kinds {stack:?}"))),
        };
        Ok(Kinds { sparse, replicated })
    }
}

fn unsupported(type_name: &str, what: &str) -> Error {
    deserialize_error(format!(
        "serialization {what} of {type_name} is not supported"
    ))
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
    if kinds.replicated {
        return load_replicated(reader, type_name, size, tz, kinds);
    }
    if kinds.sparse {
        let rows = read_offsets(reader, size)?;
        log::trace!(
            "[sparse] {type_name}: {} values among {size} rows",
            rows.len()
        );
        let mut picks = vec![None; size];
        for (index, row) in rows.iter().enumerate() {
            picks[*row] = Some(index);
        }
        // The values of a Nullable one are of its inner type: all of them are
        // there, and the defaults are NULL.
        if let Some(inner_type) = nullable_inner(type_name) {
            let values = <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
                reader,
                inner_type,
                rows.len(),
                tz,
            )?;
            return gather_into_nullable(&*values, &picks, type_name, inner_type, tz);
        }
        let values =
            <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(reader, type_name, rows.len(), tz)?;
        return gather(&*values, &picks, type_name, tz);
    }
    <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(reader, type_name, size, tz)
}

/// The number of rows, the width of an index (1, 2, 4 or 8 bytes), an index
/// per row, the number of distinct rows, and those rows.
fn load_replicated<R: ReadEx>(
    reader: &mut R,
    type_name: &str,
    size: usize,
    tz: Tz,
    kinds: &Kinds,
) -> Result<ArcColumnData> {
    let rows = read_count(reader)?;
    if rows != size {
        return Err(deserialize_error(format!(
            "a replicated column of {size} rows has {rows} indexes"
        )));
    }
    let width: u8 = reader.read_scalar()?;
    let mut picks = Vec::with_capacity(size.min(1 << 20));
    for _ in 0..size {
        let index = match width {
            1 => u64::from(reader.read_scalar::<u8>()?),
            2 => u64::from(reader.read_scalar::<u16>()?),
            4 => u64::from(reader.read_scalar::<u32>()?),
            8 => reader.read_scalar::<u64>()?,
            _ => {
                return Err(deserialize_error(format!(
                    "a replicated column has indexes of {width} bytes"
                )))
            }
        };
        picks.push(Some(usize::try_from(index).unwrap_or(usize::MAX)));
    }
    let distinct = read_count(reader)?;
    if let Some(Some(index)) = picks.iter().find(|pick| pick.unwrap_or(0) >= distinct) {
        return Err(deserialize_error(format!(
            "a replicated column of {distinct} distinct rows points to row {index}"
        )));
    }
    log::trace!("[replicated] {type_name}: {distinct} distinct among {size} rows");
    let nested_kinds = Kinds {
        sparse: kinds.sparse,
        replicated: false,
    };
    let nested = load(reader, type_name, distinct, tz, &nested_kinds)?;
    gather(&*nested, &picks, type_name, tz)
}

fn read_count<R: ReadEx>(reader: &mut R) -> Result<usize> {
    usize::try_from(reader.read_uvarint()?).map_err(|_| Error::Driver(DriverError::Overflow))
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

#[cfg(test)]
mod test {
    use std::io::{self, Cursor};

    use super::*;
    use crate::binary::Encoder;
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
        let mut encoder = Encoder::new();
        encoder.uvarint(5);
        let bytes = encoder.get_buffer();
        assert!(read_offsets(&mut Cursor::new(&bytes[..]), 3).is_err());
    }

    #[test]
    fn test_replicated_columns() {
        // Four UInt32 rows from two distinct ones: 20, 10, 20, 20.
        let mut encoder = Encoder::new();
        encoder.write(4_u8); // replicated
        encoder.uvarint(4);
        encoder.write(1_u8); // indexes of one byte
        for index in [1_u8, 0, 1, 1] {
            encoder.write(index);
        }
        encoder.uvarint(2);
        encoder.write(10_u32);
        encoder.write(20_u32);
        // Replicated over sparse: three rows from (0, 5): 0, 5, 0.
        for kind in [5_u8, 3, 0, 1, 3] {
            encoder.write(kind);
        }
        encoder.uvarint(3);
        encoder.write(1_u8);
        for index in [0_u8, 1, 0] {
            encoder.write(index);
        }
        encoder.uvarint(2);
        encoder.uvarint(1);
        encoder.uvarint(END_OF_GRANULE);
        encoder.write(5_u64);
        // Nullable strings from (NULL, 'x'): 'x', 'x', NULL.
        encoder.write(4_u8);
        encoder.uvarint(3);
        encoder.write(2_u8); // indexes of two bytes
        for index in [1_u16, 1, 0] {
            encoder.write(index);
        }
        encoder.uvarint(2);
        encoder.write(1_u8);
        encoder.write(0_u8);
        encoder.string("");
        encoder.string("x");
        let bytes = encoder.get_buffer();
        let mut reader = Cursor::new(&bytes[..]);

        for (type_name, rows, expected) in [
            ("UInt32", 4, vec!["20", "10", "20", "20"]),
            ("UInt64", 3, vec!["0", "5", "0"]),
            ("Nullable(String)", 3, vec!["x", "x", "NULL"]),
        ] {
            let kinds = Kinds::read(&mut reader, type_name).unwrap();
            let column = load(&mut reader, type_name, rows, Tz::UTC, &kinds).unwrap();
            assert_eq!(column.sql_type().to_string(), type_name);
            let texts: Vec<String> = (0..rows)
                .map(|row| Value::from(column.at(row)).to_string())
                .collect();
            assert_eq!(texts, expected, "{type_name}");
        }
        assert_eq!(reader.position() as usize, bytes.len());

        // An index past the distinct rows is an error.
        let mut encoder = Encoder::new();
        encoder.uvarint(1);
        encoder.write(1_u8);
        encoder.write(3_u8);
        encoder.uvarint(2);
        let bytes = encoder.get_buffer();
        let kinds = Kinds {
            sparse: false,
            replicated: true,
        };
        let result = load(&mut Cursor::new(&bytes[..]), "UInt8", 1, Tz::UTC, &kinds);
        let err = result.err().expect("an index past the distinct rows");
        assert!(err.to_string().contains("points to row 3"), "{err}");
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
        let sparse = Kinds {
            sparse: true,
            replicated: false,
        };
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
