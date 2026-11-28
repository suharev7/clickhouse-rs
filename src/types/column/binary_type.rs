//! Types as ClickHouse encodes them in binary (`encodeDataType`): an index
//! byte, then the parameters of the type. A value of a Dynamic past its limit
//! of types, and one of a JSON path past its limit of paths, starts with the
//! type in this form; the value follows in its binary form.
//!
//! A type gives the name the server gives it (`getName`), by which the
//! client makes the column of its values and names it back to the server.

use crate::errors::{Error, Result};

/// The deepest a type may nest.
pub(crate) const MAX_DEPTH: usize = 64;

/// `DataTypeDynamic::DEFAULT_MAX_DYNAMIC_TYPES`.
const DEFAULT_MAX_TYPES: u8 = 32;

/// `DataTypeObject::DEFAULT_MAX_DYNAMIC_PATHS`.
const DEFAULT_MAX_PATHS: u64 = 1024;

/// The geo types and the layouts of their values.
const GEO: [(&str, &str); 7] = [
    ("Point", "Tuple(Float64, Float64)"),
    ("Ring", "Array(Point)"),
    ("LineString", "Array(Point)"),
    ("MultiPoint", "Array(Point)"),
    ("Polygon", "Array(Ring)"),
    ("MultiLineString", "Array(LineString)"),
    ("MultiPolygon", "Array(Polygon)"),
];

/// A type as ClickHouse encodes it in binary.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum BinaryType {
    Nothing,
    UInt(u16),
    Int(u16),
    Float32,
    Float64,
    BFloat16,
    Bool,
    Date,
    Date32,
    DateTime(Option<String>),
    DateTime64(u8, Option<String>),
    Time,
    Time64(u8),
    String,
    FixedString(usize),
    Enum8(Vec<(String, i8)>),
    Enum16(Vec<(String, i16)>),
    /// The bits, the precision and the scale.
    Decimal(u16, u8, u8),
    Uuid,
    Ipv4,
    Ipv6,
    Array(Box<BinaryType>),
    Tuple(Vec<(Option<String>, BinaryType)>),
    Nullable(Box<BinaryType>),
    LowCardinality(Box<BinaryType>),
    Map(Box<BinaryType>, Box<BinaryType>),
    /// The alternatives in the order of their names.
    Variant(Vec<BinaryType>),
    Dynamic(u8),
    Json(JsonType),
    /// A geo type, with the layout of its values.
    Geo(&'static str, Box<BinaryType>),
}

/// The parameters of a JSON type.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct JsonType {
    pub(crate) max_paths: u64,
    pub(crate) max_types: u8,
    /// The typed paths in the order of their names, and whether each is shared.
    pub(crate) typed: Vec<(String, bool, BinaryType)>,
    pub(crate) skip: Vec<String>,
    pub(crate) skip_regexps: Vec<String>,
}

/// The bytes of a binary value, read from the start.
pub(crate) struct Bytes<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Bytes<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Bytes { data, pos: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        if self.remaining() < len {
            return Err(Error::Other("a binary value ends early".into()));
        }
        let bytes = &self.data[self.pos..self.pos + len];
        self.pos += len;
        Ok(bytes)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("N bytes"))
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn uvarint(&mut self) -> Result<u64> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            // The tenth byte has room for the top bit alone.
            if shift == 63 && byte > 1 {
                break;
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(Error::Other(
            "a varint of a binary value is too long".into(),
        ))
    }

    /// A count of things that take a byte each at least.
    pub(crate) fn count(&mut self) -> Result<usize> {
        let count = self.uvarint()?;
        match usize::try_from(count) {
            Ok(count) if count <= self.remaining() => Ok(count),
            _ => Err(Error::Other(
                format!("a binary value declares {count} items").into(),
            )),
        }
    }

    pub(crate) fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.count()?;
        self.take(len)
    }

    pub(crate) fn string(&mut self) -> Result<String> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| Error::Other("a name of a binary type is not UTF-8".into()))
    }
}

pub(crate) fn unsupported(what: impl std::fmt::Display) -> Error {
    Error::Other(format!("values of {what} past the limit are not supported").into())
}

/// Reads a type at the start of `bytes`.
pub(crate) fn read_type(bytes: &mut Bytes<'_>) -> Result<BinaryType> {
    read_nested(bytes, 0)
}

fn read_nested(bytes: &mut Bytes<'_>, depth: usize) -> Result<BinaryType> {
    if depth > MAX_DEPTH {
        return Err(Error::Other("a binary type nests too deep".into()));
    }
    Ok(match bytes.u8()? {
        0x00 => BinaryType::Nothing,
        0x01 => BinaryType::UInt(8),
        0x02 => BinaryType::UInt(16),
        0x03 => BinaryType::UInt(32),
        0x04 => BinaryType::UInt(64),
        0x05 => BinaryType::UInt(128),
        0x06 => BinaryType::UInt(256),
        0x07 => BinaryType::Int(8),
        0x08 => BinaryType::Int(16),
        0x09 => BinaryType::Int(32),
        0x0A => BinaryType::Int(64),
        0x0B => BinaryType::Int(128),
        0x0C => BinaryType::Int(256),
        0x0D => BinaryType::Float32,
        0x0E => BinaryType::Float64,
        0x0F => BinaryType::Date,
        0x10 => BinaryType::Date32,
        0x11 => BinaryType::DateTime(None),
        0x12 => BinaryType::DateTime(Some(bytes.string()?)),
        0x13 => BinaryType::DateTime64(bytes.u8()?, None),
        0x14 => {
            let precision = bytes.u8()?;
            BinaryType::DateTime64(precision, Some(bytes.string()?))
        }
        0x15 => BinaryType::String,
        0x16 => {
            let len = bytes.uvarint()?;
            let len = usize::try_from(len)
                .map_err(|_| Error::Other(format!("a FixedString of {len} bytes").into()))?;
            BinaryType::FixedString(len)
        }
        0x17 => {
            let count = bytes.count()?;
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                let name = bytes.string()?;
                values.push((name, bytes.u8()? as i8));
            }
            BinaryType::Enum8(values)
        }
        0x18 => {
            let count = bytes.count()?;
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                let name = bytes.string()?;
                values.push((name, i16::from_le_bytes(bytes.array()?)));
            }
            BinaryType::Enum16(values)
        }
        index @ 0x19..=0x1C => {
            let bits = [32, 64, 128, 256][usize::from(index - 0x19)];
            let precision = bytes.u8()?;
            BinaryType::Decimal(bits, precision, bytes.u8()?)
        }
        0x1D => BinaryType::Uuid,
        0x1E => BinaryType::Array(Box::new(read_nested(bytes, depth + 1)?)),
        0x1F => {
            let count = bytes.count()?;
            let mut elements = Vec::with_capacity(count);
            for _ in 0..count {
                elements.push((None, read_nested(bytes, depth + 1)?));
            }
            BinaryType::Tuple(elements)
        }
        0x20 => {
            let count = bytes.count()?;
            let mut elements = Vec::with_capacity(count);
            for _ in 0..count {
                let name = bytes.string()?;
                elements.push((Some(name), read_nested(bytes, depth + 1)?));
            }
            BinaryType::Tuple(elements)
        }
        0x23 => BinaryType::Nullable(Box::new(read_nested(bytes, depth + 1)?)),
        0x26 => BinaryType::LowCardinality(Box::new(read_nested(bytes, depth + 1)?)),
        0x27 => {
            let keys = Box::new(read_nested(bytes, depth + 1)?);
            BinaryType::Map(keys, Box::new(read_nested(bytes, depth + 1)?))
        }
        0x28 => BinaryType::Ipv4,
        0x29 => BinaryType::Ipv6,
        0x2A => {
            let count = bytes.count()?;
            let mut alternatives = Vec::with_capacity(count);
            for _ in 0..count {
                alternatives.push(read_nested(bytes, depth + 1)?);
            }
            BinaryType::Variant(alternatives)
        }
        0x2B => BinaryType::Dynamic(bytes.u8()?),
        0x2C => {
            let name = bytes.string()?;
            let Some(&(name, layout)) = GEO.iter().find(|(geo, _)| *geo == name) else {
                return Err(unsupported(name));
            };
            let layout = read_layout(layout)?;
            BinaryType::Geo(name, Box::new(layout))
        }
        0x2D => BinaryType::Bool,
        0x30 => BinaryType::Json(read_json(bytes, depth)?),
        0x31 => BinaryType::BFloat16,
        0x32 => BinaryType::Time,
        0x34 => BinaryType::Time64(bytes.u8()?),
        index => return Err(unsupported(format!("the binary type {index:#04x}"))),
    })
}

/// A name as ClickHouse writes it in a type: plain, or backquoted with the
/// escapes of `writeBackQuotedString`.
fn element_name(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        return name.to_owned();
    }
    let mut quoted = String::with_capacity(name.len() + 2);
    quoted.push('`');
    for c in name.chars() {
        match c {
            '`' => quoted.push_str("\\`"),
            '\\' => quoted.push_str("\\\\"),
            '\n' => quoted.push_str("\\n"),
            '\t' => quoted.push_str("\\t"),
            '\r' => quoted.push_str("\\r"),
            '\0' => quoted.push_str("\\0"),
            c => quoted.push(c),
        }
    }
    quoted.push('`');
    quoted
}

/// The layout of the values of a geo type.
fn read_layout(layout: &str) -> Result<BinaryType> {
    if layout == "Tuple(Float64, Float64)" {
        return Ok(BinaryType::Tuple(vec![
            (None, BinaryType::Float64),
            (None, BinaryType::Float64),
        ]));
    }
    let inner = layout
        .strip_prefix("Array(")
        .and_then(|rest| rest.strip_suffix(')'))
        .expect("an array of a geo type");
    let &(name, layout) = GEO
        .iter()
        .find(|(geo, _)| *geo == inner)
        .expect("a geo type");
    Ok(BinaryType::Array(Box::new(BinaryType::Geo(
        name,
        Box::new(read_layout(layout)?),
    ))))
}

fn read_json(bytes: &mut Bytes<'_>, depth: usize) -> Result<JsonType> {
    let version = bytes.u8()?;
    if version > 1 {
        return Err(unsupported(format!("JSON of type encoding {version}")));
    }
    let max_paths = bytes.uvarint()?;
    let max_types = bytes.u8()?;
    let count = bytes.count()?;
    let mut typed = Vec::with_capacity(count);
    for _ in 0..count {
        let path = bytes.string()?;
        let shared = version >= 1 && bytes.u8()? & 1 != 0;
        typed.push((path, shared, read_nested(bytes, depth + 1)?));
    }
    typed.sort_by(|a, b| a.0.cmp(&b.0));
    let count = bytes.count()?;
    let mut skip = (0..count)
        .map(|_| bytes.string())
        .collect::<Result<Vec<_>>>()?;
    skip.sort();
    let count = bytes.count()?;
    let skip_regexps = (0..count)
        .map(|_| bytes.string())
        .collect::<Result<Vec<_>>>()?;
    Ok(JsonType {
        max_paths,
        max_types,
        typed,
        skip,
        skip_regexps,
    })
}

/// A string as ClickHouse quotes it (`writeQuotedString`).
fn quoted(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('\'');
    for c in text.chars() {
        match c {
            '\'' => quoted.push_str("\\'"),
            '\\' => quoted.push_str("\\\\"),
            '\n' => quoted.push_str("\\n"),
            '\t' => quoted.push_str("\\t"),
            '\r' => quoted.push_str("\\r"),
            '\0' => quoted.push_str("\\0"),
            '\x08' => quoted.push_str("\\b"),
            '\x0c' => quoted.push_str("\\f"),
            c => quoted.push(c),
        }
    }
    quoted.push('\'');
    quoted
}

impl BinaryType {
    /// The name the server gives the type.
    pub(crate) fn name(&self) -> String {
        match self {
            BinaryType::Nothing => "Nothing".into(),
            BinaryType::UInt(bits) => format!("UInt{bits}"),
            BinaryType::Int(bits) => format!("Int{bits}"),
            BinaryType::Float32 => "Float32".into(),
            BinaryType::Float64 => "Float64".into(),
            BinaryType::BFloat16 => "BFloat16".into(),
            BinaryType::Bool => "Bool".into(),
            BinaryType::Date => "Date".into(),
            BinaryType::Date32 => "Date32".into(),
            BinaryType::DateTime(None) => "DateTime".into(),
            BinaryType::DateTime(Some(zone)) => format!("DateTime({})", quoted(zone)),
            BinaryType::DateTime64(precision, None) => format!("DateTime64({precision})"),
            BinaryType::DateTime64(precision, Some(zone)) => {
                format!("DateTime64({precision}, {})", quoted(zone))
            }
            BinaryType::Time => "Time".into(),
            BinaryType::Time64(precision) => format!("Time64({precision})"),
            BinaryType::String => "String".into(),
            BinaryType::FixedString(len) => format!("FixedString({len})"),
            BinaryType::Enum8(values) => enum_name("Enum8", values),
            BinaryType::Enum16(values) => enum_name("Enum16", values),
            BinaryType::Decimal(_, precision, scale) => format!("Decimal({precision}, {scale})"),
            BinaryType::Uuid => "UUID".into(),
            BinaryType::Ipv4 => "IPv4".into(),
            BinaryType::Ipv6 => "IPv6".into(),
            BinaryType::Array(inner) => format!("Array({})", inner.name()),
            BinaryType::Tuple(elements) => {
                let elements: Vec<String> = elements
                    .iter()
                    .map(|(name, element)| match name {
                        Some(name) => format!("{} {}", element_name(name), element.name()),
                        None => element.name(),
                    })
                    .collect();
                format!("Tuple({})", elements.join(", "))
            }
            BinaryType::Nullable(inner) => format!("Nullable({})", inner.name()),
            BinaryType::LowCardinality(inner) => format!("LowCardinality({})", inner.name()),
            BinaryType::Map(keys, values) => format!("Map({}, {})", keys.name(), values.name()),
            BinaryType::Variant(alternatives) => {
                let names: Vec<String> = alternatives.iter().map(BinaryType::name).collect();
                format!("Variant({})", names.join(", "))
            }
            BinaryType::Dynamic(DEFAULT_MAX_TYPES) => "Dynamic".into(),
            BinaryType::Dynamic(limit) => format!("Dynamic(max_types={limit})"),
            BinaryType::Json(json) => json.name(),
            BinaryType::Geo(name, _) => (*name).into(),
        }
    }
}

fn enum_name<T: std::fmt::Display>(kind: &str, values: &[(String, T)]) -> String {
    let values: Vec<String> = values
        .iter()
        .map(|(name, value)| format!("{} = {value}", quoted(name)))
        .collect();
    format!("{kind}({})", values.join(", "))
}

impl JsonType {
    /// The name as `DataTypeObject::doGetName` makes it.
    pub(crate) fn name(&self) -> String {
        let mut params = Vec::new();
        if self.max_types != DEFAULT_MAX_TYPES {
            params.push(format!("max_dynamic_types={}", self.max_types));
        }
        if self.max_paths != DEFAULT_MAX_PATHS {
            params.push(format!("max_dynamic_paths={}", self.max_paths));
        }
        for (path, shared, path_type) in &self.typed {
            let keyword = ["SKIP", "SHARED"].contains(&path.to_uppercase().as_str());
            let path = if keyword {
                format!("`{path}`")
            } else {
                element_name(path)
            };
            let shared = if *shared { "SHARED " } else { "" };
            params.push(format!("{shared}{path} {}", path_type.name()));
        }
        for path in &self.skip {
            params.push(format!("SKIP {}", element_name(path)));
        }
        for regexp in &self.skip_regexps {
            params.push(format!("SKIP REGEXP {}", quoted(regexp)));
        }
        if params.is_empty() {
            "JSON".into()
        } else {
            format!("JSON({})", params.join(", "))
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn decoded(bytes: &[u8]) -> BinaryType {
        let mut bytes = Bytes::new(bytes);
        let decoded = read_type(&mut bytes).unwrap();
        assert_eq!(bytes.remaining(), 0);
        decoded
    }

    #[test]
    fn test_type_names() {
        assert_eq!(
            decoded(&[0x1E, 0x23, 0x0A]).name(),
            "Array(Nullable(Int64))"
        );
        assert_eq!(decoded(&[0x15]).name(), "String");
        assert_eq!(
            decoded(&[0x14, 3, 3, b'U', b'T', b'C']).name(),
            "DateTime64(3, 'UTC')"
        );
        assert_eq!(decoded(&[0x13, 9]).name(), "DateTime64(9)");
        assert_eq!(decoded(&[0x1A, 18, 4]).name(), "Decimal(18, 4)");
        assert_eq!(
            decoded(&[0x17, 2, 1, b'a', 1, 2, b'b', b'\'', 0xFF]).name(),
            "Enum8('a' = 1, 'b\\'' = -1)"
        );
        assert_eq!(
            decoded(&[0x20, 2, 1, b'a', 0x01, 3, b'a', b' ', b'b', 0x15]).name(),
            "Tuple(a UInt8, `a b` String)"
        );
        assert_eq!(decoded(&[0x27, 0x15, 0x04]).name(), "Map(String, UInt64)");
        assert_eq!(decoded(&[0x2B, 32]).name(), "Dynamic");
        assert_eq!(decoded(&[0x2B, 4]).name(), "Dynamic(max_types=4)");
        assert_eq!(
            decoded(&[0x2C, 5, b'P', b'o', b'i', b'n', b't']).name(),
            "Point"
        );
        // JSON(max_dynamic_types=16, max_dynamic_paths=256), version 1, with
        // a typed path and a path to skip.
        let json = [0x30, 1, 0x80, 0x02, 16, 1, 1, b'n', 0, 0x03, 1, 1, b's', 0];
        assert_eq!(
            decoded(&json).name(),
            "JSON(max_dynamic_types=16, max_dynamic_paths=256, n UInt32, SKIP s)"
        );
        assert_eq!(decoded(&[0x30, 0, 0x80, 0x08, 32, 0, 0, 0]).name(), "JSON");
    }

    #[test]
    fn test_bad_types_are_errors() {
        for bytes in [
            &[0x24][..],
            &[0x1E][..],
            &[0x17, 9][..],
            &[0x2C, 1, b'X'][..],
        ] {
            assert!(read_type(&mut Bytes::new(bytes)).is_err(), "{bytes:?}");
        }
        let deep = [0x1E; 100];
        assert!(read_type(&mut Bytes::new(&deep)).is_err());
    }
}
