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
//! alternatives. A `Dynamic` has its structure there: the version, the number
//! of its types and their names, then the prefix of the Variant of them; the
//! data is read by that Variant.

use std::borrow::Cow;

use crate::{
    binary::{Encoder, ReadEx},
    errors::{DriverError, Error, Result},
    types::{
        column::dynamic::{
            has_dynamic, parse_dynamic_type, parse_resolved_dynamic, read_structure, resolved,
        },
        column::factory::{
            parse_array_type, parse_low_cardinality, parse_map_type, parse_nullable_type,
            parse_simple_agg_fun,
        },
        column::json::{parse_json_type, read_json_prefix, JsonColumnData},
        column::variant::{name_order, parse_variant_type, BASIC_DISCRIMINATORS},
        SqlType,
    },
};

/// `KeysSerializationVersion::SharedDictionariesWithAdditionalKeys`.
pub(crate) const LOW_CARDINALITY_VERSION: u64 = 1;

/// Reads the state prefixes of a column of type `type_name`, and gives the
/// type name its data is read by: the same, but with each Dynamic in it
/// resolved to the types its prefix names.
pub(crate) fn read_state_prefix<'a, R: ReadEx>(
    reader: &mut R,
    type_name: &'a str,
) -> Result<Cow<'a, str>> {
    if !has_dynamic(type_name) {
        read_plain_prefix(reader, type_name)?;
        return Ok(Cow::Borrowed(type_name));
    }
    if let Some(limit) = parse_dynamic_type(type_name) {
        let structure = read_structure(reader, limit)?;
        // The prefix of its Variant follows, with those of the Dynamics its
        // types hold.
        let (_, variant) = parse_resolved_dynamic(&structure).ok_or_else(|| {
            Error::Driver(DriverError::Deserialize(
                format!("a Dynamic of {structure}").into(),
            ))
        })?;
        let variant = read_variant_prefix(reader, variant)?;
        return Ok(Cow::Owned(resolved(limit, &variant)));
    }
    if parse_json_type(type_name).is_some() {
        return Ok(Cow::Owned(read_json_prefix(reader, type_name)?));
    }
    let resolved = if let Some(inner) = parse_nullable_type(type_name) {
        format!("Nullable({})", read_state_prefix(reader, inner)?)
    } else if let Some(inner) = parse_array_type(type_name) {
        format!("Array({})", read_state_prefix(reader, inner)?)
    } else if let Some((keys, values)) = parse_map_type(type_name) {
        let keys = read_state_prefix(reader, keys)?;
        format!("Map({keys}, {})", read_state_prefix(reader, values)?)
    } else if let Some((func, inner)) = parse_simple_agg_fun(type_name) {
        let func: &str = func.into();
        format!(
            "SimpleAggregateFunction({func}, {})",
            read_state_prefix(reader, inner)?
        )
    } else if parse_variant_type(type_name).is_some() {
        return read_variant_prefix(reader, type_name);
    } else {
        read_plain_prefix(reader, type_name)?;
        return Ok(Cow::Borrowed(type_name));
    };
    Ok(Cow::Owned(resolved))
}

/// The prefix of a Variant, the discriminators' mode and those of its
/// alternatives, and the Variant with the Dynamics in them resolved.
fn read_variant_prefix<'a, R: ReadEx>(reader: &mut R, variant: &'a str) -> Result<Cow<'a, str>> {
    let Some(types) = parse_variant_type(variant) else {
        return Err(Error::Driver(DriverError::Deserialize(
            format!("a Variant of {variant}").into(),
        )));
    };
    read_mode(reader)?;
    let mut alternatives = Vec::with_capacity(types.len());
    let mut changed = false;
    for alternative in types {
        let alternative = read_state_prefix(reader, alternative)?;
        changed |= matches!(alternative, Cow::Owned(_));
        alternatives.push(alternative);
    }
    if !changed {
        return Ok(Cow::Borrowed(variant));
    }
    Ok(Cow::Owned(format!("Variant({})", alternatives.join(", "))))
}

/// The discriminators' mode of a Variant.
fn read_mode<R: ReadEx>(reader: &mut R) -> Result<()> {
    let mode: u64 = reader.read_scalar()?;
    if mode != BASIC_DISCRIMINATORS {
        return Err(Error::Driver(DriverError::Deserialize(
            format!("Variant discriminators of mode {mode} are not supported").into(),
        )));
    }
    Ok(())
}

/// The prefixes of a type with no Dynamic in it.
fn read_plain_prefix<R: ReadEx>(reader: &mut R, type_name: &str) -> Result<()> {
    if parse_low_cardinality(type_name).is_some() {
        let version: u64 = reader.read_scalar()?;
        if version != LOW_CARDINALITY_VERSION {
            return Err(Error::Driver(DriverError::Deserialize(Cow::from(
                "Invalid low cardinality version",
            ))));
        }
    } else if let Some(inner) = parse_nullable_type(type_name) {
        read_plain_prefix(reader, inner)?;
    } else if let Some(inner) = parse_array_type(type_name) {
        read_plain_prefix(reader, inner)?;
    } else if let Some((keys, values)) = parse_map_type(type_name) {
        read_plain_prefix(reader, keys)?;
        read_plain_prefix(reader, values)?;
    } else if let Some((_, inner)) = parse_simple_agg_fun(type_name) {
        read_plain_prefix(reader, inner)?;
    } else if let Some(types) = parse_variant_type(type_name) {
        read_mode(reader)?;
        for variant in types {
            read_plain_prefix(reader, variant)?;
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
        // A Dynamic's types are in its data: by its type alone, it has none.
        SqlType::Dynamic(_) => super::dynamic::write_empty_structure(encoder),
        // A JSON's paths are in its data: by its type alone, it has its typed ones.
        SqlType::Json(name) => {
            if let Ok(column) = JsonColumnData::empty(name.clone(), chrono_tz::Tz::UTC) {
                super::column_data::ColumnData::save_prefix(&column, encoder);
            }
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
