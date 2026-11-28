//! `Dynamic` columns (`SerializationDynamic`): a row holds a value of any
//! type, or NULL. A block's column names its types in its state prefix
//! (version 2 from revision 54473: the number of types and their names; 1
//! before, with the most types first), and its data is a Variant of those
//! types and `SharedVariant`, the values of types past the limit, each
//! written with its type in binary, which this client does not read.
//!
//! The types come in the prefix and the data needs them, so reading the
//! prefix gives the column a resolved type name, `Dynamic@N@Variant(...)`
//! (`N` the limit of `Dynamic(max_types=N)`, empty for none), by which its
//! data is loaded, gathered and walked.

use std::{borrow::Cow, sync::Arc};

use chrono_tz::Tz;
use either::Either;

use crate::{
    binary::{Encoder, ReadEx},
    errors::{DriverError, Error, Result},
    types::{
        column::{
            binary_value::{read_dynamic_value, Typed, Types},
            column_data::{ArcColumnData, BoxColumnData, ColumnData},
            variant::{
                name_order, parse_variant_type, widened, VariantColumnData, NULL_DISCRIMINATOR,
            },
        },
        DateTimeType, SqlType, Value, ValueRef,
    },
};

/// The name of the alternative of the values past the limit of types.
pub(crate) const SHARED_VARIANT: &str = "SharedVariant";

/// `SerializationDynamic::SerializationVersion`: with the most types first
/// (before revision 54473), and without.
const VERSION_V1: u64 = 1;
const VERSION_V2: u64 = 2;

/// The limit of a `Dynamic` or `Dynamic(max_types=N)` type name: `Some(None)`
/// for none.
pub(crate) fn parse_dynamic_type(source: &str) -> Option<Option<usize>> {
    if source == "Dynamic" {
        return Some(None);
    }
    let limit = source
        .strip_prefix("Dynamic(")?
        .strip_suffix(')')?
        .trim()
        .strip_prefix("max_types")?
        .trim()
        .strip_prefix('=')?
        .trim()
        .parse()
        .ok()?;
    Some(Some(limit))
}

/// The limit and the Variant of a resolved `Dynamic@N@Variant(...)`.
pub(crate) fn parse_resolved_dynamic(source: &str) -> Option<(Option<usize>, &str)> {
    let rest = source.strip_prefix("Dynamic@")?;
    let (limit, variant) = rest.split_once('@')?;
    let limit = if limit.is_empty() {
        None
    } else {
        Some(limit.parse().ok()?)
    };
    parse_variant_type(variant)?;
    Some((limit, variant))
}

/// Whether a type name may hold a Dynamic or a JSON, whose prefixes name
/// the types of their data.
pub(crate) fn has_dynamic(type_name: &str) -> bool {
    type_name.contains("Dynamic") || type_name.contains("JSON")
}

fn resolved_name(limit: Option<usize>, types: &[String]) -> String {
    let mut names: Vec<&str> = types.iter().map(String::as_str).collect();
    names.push(SHARED_VARIANT);
    names.sort_unstable();
    format!(
        "Dynamic@{}@Variant({})",
        limit_text(limit),
        names.join(", ")
    )
}

fn limit_text(limit: Option<usize>) -> String {
    limit.map(|limit| limit.to_string()).unwrap_or_default()
}

/// The resolved Dynamic of `limit` whose Variant is `variant`.
pub(crate) fn resolved(limit: Option<usize>, variant: &str) -> String {
    format!("Dynamic@{}@{variant}", limit_text(limit))
}

/// The name the server gives a type whose Dynamics are resolved: each
/// `Dynamic@N@Variant(...)` in it is `Dynamic(max_types=N)`, or `Dynamic`.
/// A resolved JSON is the name of its type.
/// Quoted names and values stay as they are.
pub(crate) fn unresolved(type_name: &str) -> Cow<'_, str> {
    if !type_name.contains("Dynamic@") && !type_name.contains("JSON@") {
        return Cow::Borrowed(type_name);
    }
    let mut name = String::with_capacity(type_name.len());
    let mut rest = type_name;
    let mut quote = None;
    while let Some(c) = rest.chars().next() {
        if quote.is_none() {
            if let Some((original, len)) = super::json::resolved_json_at(rest) {
                name.push_str(&original);
                rest = &rest[len..];
                continue;
            }
            if let Some(after) = rest.strip_prefix("Dynamic@") {
                let Some((limit, variant)) = after.split_once('@') else {
                    return Cow::Borrowed(type_name);
                };
                let Some(end) = parenthesized_end(variant) else {
                    return Cow::Borrowed(type_name);
                };
                if limit.is_empty() {
                    name.push_str("Dynamic");
                } else {
                    name.push_str(&format!("Dynamic(max_types={limit})"));
                }
                rest = &variant[end..];
                continue;
            }
        }
        let mut len = c.len_utf8();
        match quote {
            None if c == '\'' || c == '`' => quote = Some(c),
            Some(_) if c == '\\' => len += rest[len..].chars().next().map_or(0, char::len_utf8),
            Some(q) if c == q => quote = None,
            _ => {}
        }
        name.push_str(&rest[..len]);
        rest = &rest[len..];
    }
    Cow::Owned(name)
}

/// The end of `Name(...)` at the start of `text`, quoted parentheses aside.
pub(crate) fn parenthesized_end(text: &str) -> Option<usize> {
    let mut depth = 0_usize;
    let mut quote = None;
    let mut escaped = false;
    for (pos, c) in text.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '\'' | '`' => quote = Some(c),
            '(' => depth += 1,
            ')' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(pos + 1);
                }
            }
            _ => {}
        }
    }
    None
}

/// The prefix of a Dynamic column with no types: its structure of none, and
/// the prefix of a Variant of `SharedVariant` alone.
pub(crate) fn write_empty_structure(encoder: &mut Encoder) {
    write_types(encoder, &[]);
    encoder.write(crate::types::column::variant::BASIC_DISCRIMINATORS);
}

/// The structure of a Dynamic of `types`: version 2 with their number and
/// names, or for servers before revision 54473 version 1, whose limit of
/// types is their number too, as the server writes it.
fn write_types(encoder: &mut Encoder, types: &[&str]) {
    if encoder.dynamic_v1() {
        encoder.write(VERSION_V1);
        encoder.uvarint(types.len() as u64);
    } else {
        encoder.write(VERSION_V2);
    }
    encoder.uvarint(types.len() as u64);
    for name in types {
        encoder.string(name);
    }
}

/// Reads the structure of a Dynamic column of `limit` from its state
/// prefix, and gives its resolved type name; the prefix of its Variant comes
/// after it.
pub(crate) fn read_structure<R: ReadEx>(reader: &mut R, limit: Option<usize>) -> Result<String> {
    let version: u64 = reader.read_scalar()?;
    match version {
        VERSION_V1 => {
            reader.read_uvarint()?;
        }
        VERSION_V2 => {}
        _ => {
            return Err(Error::Driver(DriverError::Deserialize(
                format!("Dynamic structure of version {version} is not supported").into(),
            )))
        }
    }
    let count = reader.read_uvarint()?;
    if count >= u64::from(NULL_DISCRIMINATOR) {
        return Err(Error::Driver(DriverError::Deserialize(
            format!("a Dynamic column of {count} types").into(),
        )));
    }
    let types = (0..count)
        .map(|_| reader.read_string())
        .collect::<Result<Vec<_>>>()?;
    // Each name one type of the Variant, and none of them its shared one or
    // one resolved already.
    let resolved = resolved_name(limit, &types);
    let alternatives = parse_resolved_dynamic(&resolved)
        .and_then(|(_, variant)| parse_variant_type(variant))
        .map_or(0, |alternatives| alternatives.len());
    if alternatives != types.len() + 1
        || types.iter().any(|name| {
            name.is_empty()
                || name == SHARED_VARIANT
                || name.contains("Dynamic@")
                || name.contains("JSON@")
        })
    {
        return Err(Error::Driver(DriverError::Deserialize(
            format!("a Dynamic column of the types {types:?}").into(),
        )));
    }
    Ok(resolved)
}

pub(crate) struct DynamicColumnData {
    /// The values: a Variant of the types and `SharedVariant`, as strings.
    variant: VariantColumnData,
    limit: Option<usize>,
    /// The zone of the DateTime alternatives it makes.
    tz: Tz,
}

impl DynamicColumnData {
    /// Loads the data of a resolved Dynamic: its Variant, whose
    /// `SharedVariant` holds the values of the types past its limit, each a
    /// string of its type and value in binary. Those are put in alternatives
    /// of their types, so that the column holds none.
    pub(crate) fn load<R: ReadEx>(
        reader: &mut R,
        limit: Option<usize>,
        variant_type: &str,
        size: usize,
        tz: Tz,
    ) -> Result<Self> {
        let names = parse_variant_type(variant_type).ok_or_else(|| {
            Error::Driver(DriverError::Deserialize(
                format!("a Dynamic of {variant_type}").into(),
            ))
        })?;
        let load_type = |name| {
            if name == SHARED_VARIANT {
                "String"
            } else {
                name
            }
        };
        let mut variant =
            VariantColumnData::load_as(reader, names, size, tz, load_type, |_, _| Ok(()))?;
        if let Some(shared) = variant.alternative_of_name(SHARED_VARIANT) {
            if variant.alternative_rows(shared) > 0 {
                let mut types = Types::new(tz);
                variant =
                    variant.spread(shared, tz, |bytes| read_dynamic_value(bytes, &mut types))?;
            }
        }
        Ok(DynamicColumnData { variant, limit, tz })
    }

    /// Appends a value of the type named, or NULL for `None`; a type it has
    /// no alternative of becomes one.
    pub(crate) fn push_typed(&mut self, value: Typed) -> Result<()> {
        let Some((name, sql_type, value)) = value else {
            self.variant.push_null();
            return Ok(());
        };
        let index = match self.variant.alternative_of_name(&name) {
            Some(index) => index,
            None => self
                .variant
                .add_named_alternative(name, sql_type, self.tz)?,
        };
        self.variant.push_to(index, value);
        Ok(())
    }

    /// A column of no rows and no types yet.
    pub(crate) fn empty(limit: Option<usize>, tz: Tz, capacity: usize) -> Result<Self> {
        let alternatives = vec![(SHARED_VARIANT.to_owned(), &SqlType::String)];
        Ok(DynamicColumnData {
            variant: VariantColumnData::empty(&alternatives, tz, capacity)?,
            limit,
            tz,
        })
    }

    /// A Dynamic of `limit` whose rows are those of `column`, a column of
    /// one type (or a Nullable of it): that type is its one alternative.
    pub(crate) fn from_column(
        column: &ArcColumnData,
        limit: Option<usize>,
        tz: Tz,
    ) -> Result<Self> {
        let source = column.sql_type();
        let inner = match &source {
            SqlType::Nullable(inner) => inner,
            source => source,
        };
        let alternative = alternative_type(inner);
        let alternatives = [(alternative.to_string().into_owned(), alternative.into())];
        // The strings past the limit after the rows have their alternative, so
        // that strings do not go into it.
        let mut variant = VariantColumnData::from_column(column, &alternatives, tz)?;
        variant.add_alternative(SHARED_VARIANT.to_owned(), &SqlType::String, tz)?;
        Ok(DynamicColumnData { variant, limit, tz })
    }

    /// A Dynamic of `limit` whose rows are those of `column`, a Variant: its
    /// alternatives are the types.
    pub(crate) fn from_variant(
        column: &ArcColumnData,
        limit: Option<usize>,
        tz: Tz,
    ) -> Result<Self> {
        let SqlType::Variant(sources) = column.sql_type() else {
            return Err(Error::Other(
                format!("{} is not a Variant column", column.sql_type()).into(),
            ));
        };
        let mut alternatives = sources.clone();
        alternatives.push((SHARED_VARIANT.to_owned(), &SqlType::String));
        let variant = widened(column, &alternatives, tz)?;
        Ok(DynamicColumnData { variant, limit, tz })
    }

    /// The structure and the prefix of the Variant, as the server writes
    /// them at revision 54473 and later: the version, the number of types
    /// and their names, then the Variant's own prefix.
    pub(crate) fn save_structure(&self, encoder: &mut Encoder) {
        let alternatives = self.variant.alternatives();
        let types: Vec<&str> = name_order(alternatives)
            .into_iter()
            .map(|index| alternatives[index].0.as_str())
            .filter(|name| *name != SHARED_VARIANT)
            .collect();
        write_types(encoder, &types);
        self.variant.save_prefix(encoder);
    }
}

impl ColumnData for DynamicColumnData {
    fn sql_type(&self) -> SqlType {
        SqlType::Dynamic(self.limit)
    }

    fn save(&self, encoder: &mut Encoder, start: usize, end: usize) {
        self.variant.save(encoder, start, end);
    }

    fn save_prefix(&self, encoder: &mut Encoder) {
        self.save_structure(encoder);
    }

    fn len(&self) -> usize {
        self.variant.len()
    }

    /// A value of any type, or NULL: a type it has no alternative of yet
    /// becomes one (the strings past the limit are not of the type String).
    fn push(&mut self, value: Value) {
        let value = match value {
            Value::Nullable(Either::Left(_)) => return self.variant.push_null(),
            Value::Nullable(Either::Right(inner)) => *inner,
            value => value,
        };
        let sql_type = alternative_type(&SqlType::from(value.clone()));
        let index = match self.variant.alternative_of_type(&sql_type, SHARED_VARIANT) {
            Some(index) => index,
            None => {
                let name = sql_type.to_string().into_owned();
                match self.variant.add_alternative(name, sql_type.into(), self.tz) {
                    Ok(index) => index,
                    Err(e) => panic!("a Dynamic column takes no value of {value:?}: {e}"),
                }
            }
        };
        self.variant.push_to(index, value);
    }

    fn at(&self, index: usize) -> ValueRef<'_> {
        self.variant.at(index)
    }

    fn clone_instance(&self) -> BoxColumnData {
        Box::new(DynamicColumnData {
            variant: self.variant.clone_data(),
            limit: self.limit,
            tz: self.tz,
        })
    }

    fn get_timezone(&self) -> Option<Tz> {
        None
    }

    fn variant_parts(&self) -> Option<(&[u8], &[usize], &[ArcColumnData])> {
        self.variant.variant_parts()
    }

    fn with_dynamic_limit(&self, limit: Option<usize>) -> Option<ArcColumnData> {
        Some(Arc::new(DynamicColumnData {
            variant: self.variant.clone_data(),
            limit,
            tz: self.tz,
        }))
    }
}

/// Whether a Dynamic takes a column of `source` on insert: of one type, or a
/// Nullable of one, that a Variant can have as an alternative.
pub(crate) fn takes(source: &SqlType) -> bool {
    let inner = match source {
        SqlType::Nullable(inner) => *inner,
        source => source,
    };
    !matches!(
        inner,
        SqlType::Nullable(_)
            | SqlType::Variant(_)
            | SqlType::Dynamic(_)
            | SqlType::LowCardinality(SqlType::Nullable(_))
    )
}

/// The type values of `sql_type` have in a Dynamic: a chrono time is the
/// DateTime the server has, which checks the range of the times.
fn alternative_type(sql_type: &SqlType) -> SqlType {
    match sql_type {
        SqlType::DateTime(DateTimeType::Chrono) => SqlType::DateTime(DateTimeType::DateTime32),
        sql_type => sql_type.clone(),
    }
}

/// A Dynamic column of `limit` for `column` on insert: of one type or a
/// Nullable of one, a Variant, or a Dynamic of another limit.
pub(crate) fn cast_to_dynamic(
    column: &ArcColumnData,
    limit: Option<usize>,
    tz: Tz,
) -> Result<ArcColumnData> {
    match column.sql_type() {
        SqlType::Dynamic(_) => column.with_dynamic_limit(limit).ok_or_else(|| {
            Error::Other(format!("{} is not a Dynamic column", column.sql_type()).into())
        }),
        SqlType::Variant(_) => Ok(Arc::new(DynamicColumnData::from_variant(
            column, limit, tz,
        )?)),
        _ => Ok(Arc::new(DynamicColumnData::from_column(column, limit, tz)?)),
    }
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use super::*;
    use crate::types::column::{ArcColumnWrapper, ColumnFrom};

    fn texts(column: &dyn ColumnData) -> Vec<String> {
        (0..column.len())
            .map(|row| Value::from(column.at(row)).to_string())
            .collect()
    }

    fn written(column: &dyn ColumnData) -> Vec<u8> {
        let mut encoder = Encoder::new();
        column.save_prefix(&mut encoder);
        column.save(&mut encoder, 0, column.len());
        encoder.get_buffer()
    }

    /// The prefix and data of a Dynamic of `types`, in the order of their
    /// names, with `rows` of discriminators and `data` after them.
    fn bytes(types: &[&str], discriminators: &[u8], data: impl FnOnce(&mut Encoder)) -> Vec<u8> {
        let mut encoder = Encoder::new();
        encoder.write(VERSION_V2);
        encoder.uvarint(types.len() as u64);
        for name in types {
            encoder.string(name);
        }
        encoder.write(0_u64);
        encoder.write_bytes(discriminators);
        data(&mut encoder);
        encoder.get_buffer()
    }

    #[test]
    fn test_type_names() {
        assert_eq!(parse_dynamic_type("Dynamic"), Some(None));
        assert_eq!(parse_dynamic_type("Dynamic(max_types=10)"), Some(Some(10)));
        assert_eq!(parse_dynamic_type("Dynamic(max_types = 3)"), Some(Some(3)));
        assert_eq!(parse_dynamic_type("Variant(String)"), None);
        let resolved = resolved_name(Some(4), &["UInt64".into(), "String".into()]);
        assert_eq!(resolved, "Dynamic@4@Variant(SharedVariant, String, UInt64)");
        assert_eq!(
            parse_resolved_dynamic(&resolved),
            Some((Some(4), "Variant(SharedVariant, String, UInt64)"))
        );
        assert_eq!(
            parse_resolved_dynamic("Dynamic@@Variant(SharedVariant)"),
            Some((None, "Variant(SharedVariant)"))
        );
        assert_eq!(SqlType::Dynamic(None).to_string(), "Dynamic");
        assert_eq!(
            SqlType::Dynamic(Some(4)).to_string(),
            "Dynamic(max_types=4)"
        );
    }

    #[test]
    fn test_structure_load_and_save() {
        // Rows 7, NULL, 'a'; the server names the types as it has them, and
        // the discriminators are of Variant(SharedVariant, String, UInt64).
        let input = bytes(
            &["UInt64", "String"],
            &[2, NULL_DISCRIMINATOR, 1],
            |encoder| {
                encoder.string("a");
                encoder.write(7_u64);
            },
        );
        let mut cursor = Cursor::new(&input[..]);
        let resolved = read_structure(&mut cursor, None).unwrap();
        assert_eq!(resolved, "Dynamic@@Variant(SharedVariant, String, UInt64)");
        let mode: u64 = cursor.read_scalar().unwrap();
        assert_eq!(mode, 0);
        let (limit, variant_type) = parse_resolved_dynamic(&resolved).unwrap();
        let column = DynamicColumnData::load(&mut cursor, limit, variant_type, 3, Tz::UTC).unwrap();
        assert_eq!(cursor.position() as usize, input.len());
        assert_eq!(texts(&column), ["7", "NULL", "a"]);
        assert_eq!(column.sql_type().to_string(), "Dynamic");

        // Written back with the types in the order of their names.
        let expected = bytes(
            &["String", "UInt64"],
            &[2, NULL_DISCRIMINATOR, 1],
            |encoder| {
                encoder.string("a");
                encoder.write(7_u64);
            },
        );
        assert_eq!(written(&column), expected);
    }

    #[test]
    fn test_the_first_revision_of_the_structure() {
        // Version 1 has the most types before their number.
        let mut encoder = Encoder::new();
        encoder.write(VERSION_V1);
        encoder.uvarint(32);
        encoder.uvarint(1);
        encoder.string("Int8");
        let input = encoder.get_buffer();
        let resolved = read_structure(&mut Cursor::new(&input[..]), Some(2)).unwrap();
        assert_eq!(resolved, "Dynamic@2@Variant(Int8, SharedVariant)");

        let mut encoder = Encoder::new();
        encoder.write(3_u64);
        let input = encoder.get_buffer();
        let err = read_structure(&mut Cursor::new(&input[..]), None).unwrap_err();
        assert!(err.to_string().contains("version 3"), "{err}");
    }

    #[test]
    fn test_values_in_the_shared_variant_take_their_types() {
        // Rows 5 (Int64, past the limit), 'u' (UInt8 alternative) and NULL in
        // the shared variant, of Variant(SharedVariant, UInt8).
        let mut shared = vec![0x0A_u8];
        shared.extend(5_i64.to_le_bytes());
        let mut encoder = Encoder::new();
        encoder.write_bytes(&[0, 1, 0]);
        encoder.byte_string(&shared);
        encoder.byte_string([0x00]);
        encoder.write(7_u8);
        let input = encoder.get_buffer();
        let column = DynamicColumnData::load(
            &mut Cursor::new(&input[..]),
            None,
            "Variant(SharedVariant, UInt8)",
            3,
            Tz::UTC,
        )
        .unwrap();
        assert_eq!(texts(&column), ["5", "7", "NULL"]);
        // Written back as a Dynamic of both types, the shared variant empty.
        let expected = bytes(
            &["Int64", "UInt8"],
            &[0, 2, NULL_DISCRIMINATOR],
            |encoder| {
                encoder.write(5_i64);
                encoder.write(7_u8);
            },
        );
        assert_eq!(written(&column), expected);

        // A value that is not one is an error.
        let mut encoder = Encoder::new();
        encoder.write_bytes(&[0]);
        encoder.string("\x0a\x05");
        let input = encoder.get_buffer();
        assert!(DynamicColumnData::load(
            &mut Cursor::new(&input[..]),
            None,
            "Variant(SharedVariant)",
            1,
            Tz::UTC,
        )
        .is_err());
    }

    #[test]
    fn test_pushed_values_make_their_types() {
        let mut column = DynamicColumnData::empty(None, Tz::UTC, 3).unwrap();
        column.push(Value::from(5_u64));
        column.push(Value::from("x"));
        column.push(Value::Nullable(Either::Left(SqlType::String.into())));
        column.push(Value::from(6_u64));
        assert_eq!(texts(&column), ["5", "x", "NULL", "6"]);
        let expected = bytes(
            &["String", "UInt64"],
            &[2, 1, NULL_DISCRIMINATOR, 2],
            |encoder| {
                encoder.string("x");
                encoder.write(5_u64);
                encoder.write(6_u64);
            },
        );
        assert_eq!(written(&column), expected);

        // No values are no types, and no data.
        let empty = DynamicColumnData::empty(Some(2), Tz::UTC, 0).unwrap();
        assert_eq!(written(&empty), bytes(&[], &[], |_| {}));
        let mut prefix = Encoder::new();
        crate::types::column::state_prefix::write_state_prefix(
            &mut prefix,
            &SqlType::Dynamic(None),
        );
        assert_eq!(prefix.get_buffer(), bytes(&[], &[], |_| {}));
    }

    #[test]
    fn test_casts_on_insert() {
        assert!(takes(&SqlType::UInt32));
        assert!(takes(&SqlType::Nullable(&SqlType::String)));
        assert!(takes(&SqlType::LowCardinality(&SqlType::String)));
        assert!(!takes(&SqlType::LowCardinality(&SqlType::Nullable(
            &SqlType::String
        ))));
        assert!(!takes(&SqlType::Dynamic(None)));

        let numbers: ArcColumnData =
            <Vec<u32> as ColumnFrom>::column_from::<ArcColumnWrapper>(vec![1, 2]);
        let column = cast_to_dynamic(&numbers, Some(3), Tz::UTC).unwrap();
        assert_eq!(column.sql_type().to_string(), "Dynamic(max_types=3)");
        assert_eq!(texts(&*column), ["1", "2"]);
        let expected = bytes(&["UInt32"], &[1, 1], |encoder| {
            encoder.write(1_u32);
            encoder.write(2_u32);
        });
        assert_eq!(written(&*column), expected);

        // Of another limit, as it is.
        let other = cast_to_dynamic(&column, None, Tz::UTC).unwrap();
        assert_eq!(other.sql_type().to_string(), "Dynamic");
        assert_eq!(written(&*other), expected);

        // Strings are not those past the limit.
        let strings: ArcColumnData =
            <Vec<&str> as ColumnFrom>::column_from::<ArcColumnWrapper>(vec!["a"]);
        let column = cast_to_dynamic(&strings, None, Tz::UTC).unwrap();
        let expected = bytes(&["String"], &[1], |encoder| encoder.string("a"));
        assert_eq!(written(&*column), expected);

        // A Variant's alternatives are the types.
        let alternatives = vec![
            ("String".to_owned(), &SqlType::String),
            ("UInt32".to_owned(), &SqlType::UInt32),
        ];
        let mut variant = VariantColumnData::empty(&alternatives, Tz::UTC, 2).unwrap();
        variant.push(Value::from("s"));
        variant.push(Value::from(9_u32));
        let variant: ArcColumnData = Arc::new(variant);
        let column = cast_to_dynamic(&variant, None, Tz::UTC).unwrap();
        assert_eq!(texts(&*column), ["s", "9"]);
        let expected = bytes(&["String", "UInt32"], &[1, 2], |encoder| {
            encoder.string("s");
            encoder.write(9_u32);
        });
        assert_eq!(written(&*column), expected);
    }

    #[test]
    fn test_names_with_dynamics_resolved_and_not() {
        let resolved = "Array(Dynamic@3@Variant(SharedVariant, String)), \
                        Enum8('Dynamic@x' = 1), `Dynamic@` Dynamic@@Variant(SharedVariant)";
        assert_eq!(
            unresolved(resolved),
            "Array(Dynamic(max_types=3)), Enum8('Dynamic@x' = 1), `Dynamic@` Dynamic"
        );
        assert!(matches!(unresolved("Array(Dynamic)"), Cow::Borrowed(_)));
    }

    #[test]
    fn test_nested_structures() {
        // A Dynamic of Array(Dynamic): the inner structure is in the prefix
        // of the outer one's Variant, after its mode.
        let mut encoder = Encoder::new();
        encoder.write(VERSION_V2);
        encoder.uvarint(1);
        encoder.string("Array(Dynamic)");
        encoder.write(0_u64);
        encoder.write(VERSION_V2);
        encoder.uvarint(1);
        encoder.string("Int8");
        encoder.write(0_u64);
        // One row, the array [5].
        encoder.write_bytes(&[0]);
        encoder.write(1_u64);
        encoder.write_bytes(&[0]);
        encoder.write(5_i8);
        let input = encoder.get_buffer();
        let mut cursor = Cursor::new(&input[..]);
        let resolved =
            crate::types::column::state_prefix::read_state_prefix(&mut cursor, "Dynamic")
                .unwrap()
                .into_owned();
        assert_eq!(
            resolved,
            "Dynamic@@Variant(Array(Dynamic@@Variant(Int8, SharedVariant)), SharedVariant)"
        );
        let column =
            <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(&mut cursor, &resolved, 1, Tz::UTC)
                .unwrap();
        assert_eq!(cursor.position() as usize, input.len());
        assert_eq!(texts(&*column), ["[5]"]);
        // Written back the same, the inner type by its server name.
        assert_eq!(written(&*column), input);
    }

    #[test]
    fn test_names_that_are_not_types_are_an_error() {
        for names in [
            &["UInt8, String"][..],
            &["SharedVariant"],
            &[""],
            &["A(", "B"],
        ] {
            let mut encoder = Encoder::new();
            encoder.write(VERSION_V2);
            encoder.uvarint(names.len() as u64);
            for name in names {
                encoder.string(name);
            }
            let input = encoder.get_buffer();
            let err = read_structure(&mut Cursor::new(&input[..]), None).unwrap_err();
            assert!(
                err.to_string().contains("Dynamic column of the types"),
                "{err}"
            );
        }
    }

    #[test]
    fn test_the_first_version_to_old_servers() {
        let mut column = DynamicColumnData::empty(None, Tz::UTC, 1).unwrap();
        column.push(Value::from(1_u8));
        let mut encoder = Encoder::new();
        encoder.set_dynamic_v1(true);
        column.save_prefix(&mut encoder);
        let mut expected = Encoder::new();
        expected.write(VERSION_V1);
        expected.uvarint(1);
        expected.uvarint(1);
        expected.string("UInt8");
        expected.write(0_u64);
        assert_eq!(encoder.get_buffer(), expected.get_buffer());
    }
}
