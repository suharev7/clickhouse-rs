//! Values in their binary form (`serializeBinary`, as RowBinary has them),
//! read as the values the client's columns hold. A Dynamic value is its type
//! (`binary_type`) and then its value, NULL the type `Nothing` alone: so the
//! server keeps the values of a Dynamic past its limit of types, and those of
//! the JSON paths past its limit of paths.

use std::{collections::HashMap, io, sync::Arc};

use chrono_tz::Tz;
use either::Either;

use crate::{
    errors::{Error, Result},
    types::{
        column::{
            binary_type::{read_type, unsupported, BinaryType, Bytes, JsonType, MAX_DEPTH},
            column_data::ColumnData,
            ArcColumnWrapper,
        },
        decimal::NoBits,
        Decimal, Enum16, Enum8, SqlType, Value,
    },
};

/// The types of the values read so far, by their names.
pub(crate) struct Types {
    tz: Tz,
    known: HashMap<String, &'static SqlType>,
}

impl Types {
    pub(crate) fn new(tz: Tz) -> Self {
        Types {
            tz,
            known: HashMap::new(),
        }
    }

    /// The type the client's column of `binary_type` has.
    pub(crate) fn sql_type(&mut self, binary_type: &BinaryType) -> Result<&'static SqlType> {
        let name = binary_type.name();
        if let Some(sql_type) = self.known.get(&name) {
            return Ok(sql_type);
        }
        let column = <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
            &mut io::empty(),
            &name,
            0,
            self.tz,
        )?;
        let sql_type: &'static SqlType = column.sql_type().into();
        self.known.insert(name, sql_type);
        Ok(sql_type)
    }
}

/// A Dynamic value: the name of its type, the type the client's column of it
/// has, and the value; `None` for NULL.
pub(crate) type Typed = Option<(String, &'static SqlType, Value)>;

/// Reads the Dynamic value that `bytes` hold whole.
pub(crate) fn read_dynamic_value(bytes: &[u8], types: &mut Types) -> Result<Typed> {
    let mut bytes = Bytes::new(bytes);
    let value = read_typed(&mut bytes, types, 0)?;
    if bytes.remaining() != 0 {
        return Err(Error::Other(
            format!("{} bytes after a binary value", bytes.remaining()).into(),
        ));
    }
    Ok(value)
}

fn read_typed(bytes: &mut Bytes<'_>, types: &mut Types, depth: usize) -> Result<Typed> {
    let binary_type = read_type(bytes)?;
    if binary_type == BinaryType::Nothing {
        return Ok(None);
    }
    let value = read_value(bytes, &binary_type, types, depth + 1)?;
    let sql_type = types.sql_type(&binary_type)?;
    Ok(Some((binary_type.name(), sql_type, value)))
}

fn zone(zone: &Option<String>, tz: Tz) -> Result<Tz> {
    match zone {
        None => Ok(tz),
        Some(zone) => zone
            .parse()
            .map_err(|_| Error::Other(format!("unknown time zone {zone}").into())),
    }
}

/// Reads a value of `binary_type`.
pub(crate) fn read_value(
    bytes: &mut Bytes<'_>,
    binary_type: &BinaryType,
    types: &mut Types,
    depth: usize,
) -> Result<Value> {
    // Nested values, Dynamic and JSON ones among them, share one depth.
    if depth > MAX_DEPTH {
        return Err(Error::Other("a binary value nests too deep".into()));
    }
    let next = depth + 1;
    Ok(match binary_type {
        BinaryType::Nothing => Value::Nullable(Either::Left(&SqlType::String)),
        BinaryType::UInt(8) => Value::UInt8(bytes.u8()?),
        BinaryType::UInt(16) => Value::UInt16(u16::from_le_bytes(bytes.array()?)),
        BinaryType::UInt(32) => Value::UInt32(u32::from_le_bytes(bytes.array()?)),
        BinaryType::UInt(64) => Value::UInt64(u64::from_le_bytes(bytes.array()?)),
        BinaryType::UInt(128) => Value::UInt128(u128::from_le_bytes(bytes.array()?)),
        BinaryType::UInt(_) => return Err(unsupported(binary_type.name())),
        BinaryType::Int(8) => Value::Int8(bytes.u8()? as i8),
        BinaryType::Int(16) => Value::Int16(i16::from_le_bytes(bytes.array()?)),
        BinaryType::Int(32) => Value::Int32(i32::from_le_bytes(bytes.array()?)),
        BinaryType::Int(64) => Value::Int64(i64::from_le_bytes(bytes.array()?)),
        BinaryType::Int(128) => Value::Int128(i128::from_le_bytes(bytes.array()?)),
        BinaryType::Int(_) => return Err(unsupported(binary_type.name())),
        BinaryType::Float32 => Value::Float32(f32::from_le_bytes(bytes.array()?)),
        BinaryType::Float64 => Value::Float64(f64::from_le_bytes(bytes.array()?)),
        BinaryType::BFloat16
        | BinaryType::Date32
        | BinaryType::Time
        | BinaryType::Time64(_)
        | BinaryType::Tuple(_)
        | BinaryType::Geo(..) => return Err(unsupported(binary_type.name())),
        BinaryType::Bool => Value::Bool(bytes.u8()? != 0),
        BinaryType::Date => Value::Date(u16::from_le_bytes(bytes.array()?)),
        BinaryType::DateTime(name) => {
            Value::DateTime(u32::from_le_bytes(bytes.array()?), zone(name, types.tz)?)
        }
        BinaryType::DateTime64(precision, name) => Value::DateTime64(
            i64::from_le_bytes(bytes.array()?),
            (u32::from(*precision), zone(name, types.tz)?),
        ),
        BinaryType::String => Value::String(Arc::new(bytes.bytes()?.to_vec())),
        BinaryType::FixedString(len) => Value::String(Arc::new(bytes.take(*len)?.to_vec())),
        BinaryType::Enum8(values) => Value::Enum8(values.clone(), Enum8::of(bytes.u8()? as i8)),
        BinaryType::Enum16(values) => Value::Enum16(
            values.clone(),
            Enum16::of(i16::from_le_bytes(bytes.array()?)),
        ),
        BinaryType::Decimal(bits, precision, scale) => {
            let (underlying, nobits) = match bits {
                32 => (i64::from(i32::from_le_bytes(bytes.array()?)), NoBits::N32),
                64 => (i64::from_le_bytes(bytes.array()?), NoBits::N64),
                _ => return Err(unsupported(binary_type.name())),
            };
            Value::Decimal(Decimal {
                underlying,
                nobits,
                precision: *precision,
                scale: *scale,
            })
        }
        BinaryType::Uuid => Value::Uuid(bytes.array()?),
        BinaryType::Ipv4 => Value::Ipv4(bytes.array()?),
        BinaryType::Ipv6 => Value::Ipv6(bytes.array()?),
        BinaryType::Array(inner) => {
            let count = bytes.count()?;
            let element = types.sql_type(inner)?;
            let values = (0..count)
                .map(|_| read_value(bytes, inner, types, next))
                .collect::<Result<Vec<_>>>()?;
            Value::Array(element, Arc::new(values))
        }
        BinaryType::Nullable(inner) => match bytes.u8()? {
            0 => Value::Nullable(Either::Right(Box::new(read_value(
                bytes, inner, types, next,
            )?))),
            _ => Value::Nullable(Either::Left(types.sql_type(inner)?)),
        },
        BinaryType::LowCardinality(inner) => read_value(bytes, inner, types, next)?,
        BinaryType::Map(keys, values) => {
            let count = bytes.count()?;
            let key_type = types.sql_type(keys)?;
            let value_type = types.sql_type(values)?;
            let mut entries = HashMap::with_capacity(count);
            for _ in 0..count {
                let key = read_value(bytes, keys, types, next)?;
                entries.insert(key, read_value(bytes, values, types, next)?);
            }
            Value::Map(key_type, value_type, Arc::new(entries))
        }
        BinaryType::Variant(alternatives) => match bytes.u8()? {
            255 => Value::Nullable(Either::Left(types.sql_type(binary_type)?)),
            index => {
                let Some(alternative) = alternatives.get(usize::from(index)) else {
                    return Err(Error::Other(
                        format!(
                            "a Variant of {} types has discriminator {index}",
                            alternatives.len()
                        )
                        .into(),
                    ));
                };
                read_value(bytes, alternative, types, next)?
            }
        },
        BinaryType::Dynamic(_) => match read_typed(bytes, types, next)? {
            Some((_, _, value)) => value,
            None => Value::Nullable(Either::Left(types.sql_type(binary_type)?)),
        },
        BinaryType::Json(json) => read_json(bytes, json, types, next)?,
    })
}

/// A JSON value: the number of its paths, then each path and its value, of
/// the path's type when it is typed, else a Dynamic value.
fn read_json(
    bytes: &mut Bytes<'_>,
    json: &JsonType,
    types: &mut Types,
    depth: usize,
) -> Result<Value> {
    let count = bytes.count()?;
    let mut paths = Vec::with_capacity(count);
    for _ in 0..count {
        let path = String::from_utf8(bytes.bytes()?.to_vec())
            .map_err(|_| Error::Other("a JSON path is not UTF-8".into()))?;
        let typed = json
            .typed
            .iter()
            .find(|(typed, _, _)| *typed == path)
            .map(|(_, _, path_type)| path_type);
        let value = match typed {
            Some(path_type) => read_value(bytes, path_type, types, depth)?,
            None => match read_typed(bytes, types, depth)? {
                Some((_, _, value)) => value,
                None => continue,
            },
        };
        paths.push((path, value));
    }
    paths.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(Value::Json(Arc::new(paths)))
}

#[cfg(test)]
mod test {
    use super::*;

    fn value(bytes: &[u8]) -> Typed {
        read_dynamic_value(bytes, &mut Types::new(Tz::UTC)).unwrap()
    }

    #[test]
    fn test_values() {
        // The server's bytes for 'x' and [1, 2] of Array(Nullable(Int64)).
        let (name, _, x) = value(&[0x15, 1, b'x']).unwrap();
        assert_eq!((name.as_str(), x.to_string().as_str()), ("String", "x"));
        let mut array = vec![0x1E, 0x23, 0x0A, 2, 0];
        array.extend(1_i64.to_le_bytes());
        array.push(0);
        array.extend(2_i64.to_le_bytes());
        let (name, sql_type, numbers) = value(&array).unwrap();
        assert_eq!(name, "Array(Nullable(Int64))");
        assert_eq!(sql_type.to_string(), "Array(Nullable(Int64))");
        let Value::Array(element, items) = numbers else {
            panic!("an array");
        };
        assert_eq!(element.to_string(), "Nullable(Int64)");
        assert_eq!(items.len(), 2);
        assert!(value(&[0x00]).is_none());

        let mut float = vec![0x0E];
        float.extend(2.5_f64.to_le_bytes());
        assert_eq!(value(&float).unwrap().2.to_string(), "2.5");
        // A JSON of a typed UInt8 path and a dynamic String path.
        let json = [
            0x30, 0, 0x80, 0x08, 32, 1, 1, b'n', 0x01, 0, 0, 2, 1, b'n', 7, 1, b's', 0x15, 1, b'y',
        ];
        let (name, _, object) = value(&json).unwrap();
        assert_eq!(name, "JSON(n UInt8)");
        assert_eq!(object.to_string(), r#"{"n":7,"s":"y"}"#);
    }

    #[test]
    fn test_bad_values_are_errors() {
        // Dynamics in Dynamics, each type shallow, nest no deeper than types do.
        let mut deep = [0x2B_u8, 32].repeat(100);
        deep.push(0x00);
        assert!(read_dynamic_value(&deep, &mut Types::new(Tz::UTC)).is_err());
        let mut types = Types::new(Tz::UTC);
        // A string longer than its bytes, bytes after a value, an unknown
        // discriminator.
        for bytes in [
            &[0x15, 5, b'x'][..],
            &[0x01, 1, 2][..],
            &[0x2A, 1, 0x15, 3][..],
        ] {
            assert!(read_dynamic_value(bytes, &mut types).is_err(), "{bytes:?}");
        }
    }
}
