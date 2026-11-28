//! The state-prefix phase of a column in the Native format.
//!
//! A column with rows is read in two phases: first the serialization state
//! prefixes of every versioned type in its type tree, then the data streams.
//! Composite types (`Array`, `Nullable`, `Map`, `SimpleAggregateFunction`)
//! have no prefix of their own and pass the phase on to their inner types, so
//! for `Array(LowCardinality(String))` the `LowCardinality` prefix comes before
//! the array offsets. Of the types this crate reads, `LowCardinality` has a
//! prefix, the key serialization version (an `UInt64` equal to 1), and
//! `Variant` the discriminators' mode (0, one per row) before those of its
//! alternatives.

use std::borrow::Cow;

use crate::{
    binary::{Encoder, ReadEx},
    errors::{DriverError, Error, Result},
    types::{
        column::factory::{
            parse_array_type, parse_low_cardinality, parse_map_type, parse_nullable_type,
            parse_simple_agg_fun,
        },
        column::variant::{name_order, parse_variant_type, BASIC_DISCRIMINATORS},
        SqlType,
    },
};

/// `KeysSerializationVersion::SharedDictionariesWithAdditionalKeys`.
pub(crate) const LOW_CARDINALITY_VERSION: u64 = 1;

/// Reads the state prefixes of a column of type `type_name`.
pub(crate) fn read_state_prefix<R: ReadEx>(reader: &mut R, type_name: &str) -> Result<()> {
    if parse_low_cardinality(type_name).is_some() {
        let version: u64 = reader.read_scalar()?;
        if version != LOW_CARDINALITY_VERSION {
            return Err(Error::Driver(DriverError::Deserialize(Cow::from(
                "Invalid low cardinality version",
            ))));
        }
    } else if let Some(inner) = parse_nullable_type(type_name) {
        read_state_prefix(reader, inner)?;
    } else if let Some(inner) = parse_array_type(type_name) {
        read_state_prefix(reader, inner)?;
    } else if let Some((keys, values)) = parse_map_type(type_name) {
        read_state_prefix(reader, keys)?;
        read_state_prefix(reader, values)?;
    } else if let Some((_, inner)) = parse_simple_agg_fun(type_name) {
        read_state_prefix(reader, inner)?;
    } else if let Some(types) = parse_variant_type(type_name) {
        let mode: u64 = reader.read_scalar()?;
        if mode != BASIC_DISCRIMINATORS {
            return Err(Error::Driver(DriverError::Deserialize(
                format!("Variant discriminators of mode {mode} are not supported").into(),
            )));
        }
        for variant in types {
            read_state_prefix(reader, variant)?;
        }
    }
    Ok(())
}

/// Writes the state prefixes of a column of type `sql_type`.
pub(crate) fn write_state_prefix(encoder: &mut Encoder, sql_type: &SqlType) {
    match sql_type {
        SqlType::LowCardinality(_) => encoder.write(LOW_CARDINALITY_VERSION),
        SqlType::Nullable(inner)
        | SqlType::Array(inner)
        | SqlType::SimpleAggregateFunction(_, inner) => write_state_prefix(encoder, inner),
        SqlType::Map(keys, values) => {
            write_state_prefix(encoder, keys);
            write_state_prefix(encoder, values);
        }
        // The alternatives in the order the data of a Variant is written in.
        SqlType::Variant(types) => {
            encoder.write(BASIC_DISCRIMINATORS);
            for index in name_order(types) {
                write_state_prefix(encoder, types[index].1);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use super::*;

    fn written(sql_type: &SqlType) -> Vec<u8> {
        let mut encoder = Encoder::new();
        write_state_prefix(&mut encoder, sql_type);
        encoder.get_buffer()
    }

    #[test]
    fn test_prefixes_of_nested_low_cardinality() {
        let one = 1_u64.to_le_bytes().to_vec();
        let lc = SqlType::LowCardinality(&SqlType::String);
        assert_eq!(written(&lc), one);
        assert_eq!(written(&SqlType::Array(lc.clone().into())), one);
        assert_eq!(
            written(&SqlType::Map(lc.clone().into(), lc.clone().into())),
            [one.clone(), one].concat()
        );
        assert!(written(&SqlType::Array(&SqlType::String)).is_empty());
    }

    #[test]
    fn test_read_matches_write() {
        for type_name in [
            "LowCardinality(String)",
            "Array(LowCardinality(Nullable(String)))",
            "Map(LowCardinality(String), UInt8)",
            "SimpleAggregateFunction(groupArrayArray, Array(LowCardinality(String)))",
            "Array(UInt32)",
        ] {
            let lc_count = type_name.matches("LowCardinality").count();
            let bytes = 1_u64.to_le_bytes().repeat(lc_count);
            let mut cursor = Cursor::new(&bytes[..]);
            read_state_prefix(&mut cursor, type_name).unwrap();
            assert_eq!(cursor.position() as usize, bytes.len(), "{type_name}");
        }
    }

    #[test]
    fn test_wrong_version_is_an_error() {
        let bytes = 2_u64.to_le_bytes();
        let mut cursor = Cursor::new(&bytes[..]);
        read_state_prefix(&mut cursor, "LowCardinality(String)").unwrap_err();
    }
}
