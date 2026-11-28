//! `JSON` columns (`SerializationObject`). A row is an object of paths
//! (`a.b` for `{"a": {"b": ...}}`) and their values.
//!
//! The state prefix holds the structure: its version (2 from revision
//! 54473, 0 before, 1 for JSON as text), the number of dynamic paths and
//! their names in order, then the prefixes of the typed paths (those the type
//! names, in the order of their names), of the dynamic paths (each a
//! `Dynamic`) and of the shared data. The data is that of each typed path,
//! each dynamic path, then the shared data: an `Array(Tuple(String,
//! String))` of the paths past the limit with their values in binary, which
//! are read as dynamic paths of their own (`shared`).
//!
//! The paths come in the prefix and the data needs them, so reading the
//! prefix gives the column a resolved type name: `JSON@N@Paths(...)`, with
//! `N` the type's own name and each entry `T` (typed) or `D` (dynamic), the
//! path and the resolved type of its data, names and paths in hex; or
//! `JSON@N@Text` for JSON as text.

mod column;
mod shared;

pub(crate) use self::shared::MAX_SHARED_ENTRIES;
mod text_column;

use std::fmt::Write as _;

pub(crate) use self::{column::JsonColumnData, text_column::JsonTextColumnData};
use crate::{
    binary::ReadEx,
    errors::{DriverError, Error, Result},
    types::column::{state_prefix::read_state_prefix, variant::split_top_level},
};

/// `SerializationObject::SerializationVersion`.
pub(super) const VERSION_V1: u64 = 0;
pub(super) const VERSION_STRING: u64 = 1;
pub(super) const VERSION_V2: u64 = 2;

/// The most dynamic paths a structure may name; the server's limit of them
/// is far lower.
const MAX_PATHS: u64 = 1 << 20;

/// The typed paths of a `JSON` or `JSON(...)` type name, in the order of
/// their names, with their types.
pub(crate) fn parse_json_type(source: &str) -> Option<Vec<(String, &str)>> {
    if source == "JSON" {
        return Some(Vec::new());
    }
    let body = source.strip_prefix("JSON(")?.strip_suffix(')')?;
    let mut typed = Vec::new();
    for param in split_top_level(body)? {
        if param.starts_with("SKIP ")
            || is_setting(param, "max_dynamic_paths")
            || is_setting(param, "max_dynamic_types")
        {
            continue;
        }
        let (Some(name), type_name) = parse_element(param)? else {
            return None;
        };
        let path = if param.starts_with('`') {
            unescape(name)?
        } else {
            name.to_owned()
        };
        typed.push((path, type_name));
    }
    typed.sort_by(|a, b| a.0.cmp(&b.0));
    Some(typed)
}

/// `a UInt8`, `` `a b` UInt8 `` or `UInt8`: the name, if any, and the type.
fn parse_element(element: &str) -> Option<(Option<&str>, &str)> {
    if let Some(rest) = element.strip_prefix('`') {
        let mut escaped = false;
        let end = rest.char_indices().find_map(|(pos, c)| {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '`' {
                return Some(pos);
            }
            None
        })?;
        let type_name = rest[end + 1..].trim();
        return (!type_name.is_empty()).then_some((Some(&rest[..end]), type_name));
    }
    let head = element.split('(').next().unwrap_or(element);
    match head.find(' ') {
        Some(space) => {
            let type_name = element[space + 1..].trim();
            (!type_name.is_empty()).then_some((Some(&element[..space]), type_name))
        }
        None => Some((None, element)),
    }
}

fn is_setting(param: &str, name: &str) -> bool {
    param
        .strip_prefix(name)
        .is_some_and(|rest| rest.trim_start().starts_with('='))
}

/// A name in backquotes with the escapes of `writeBackQuotedString` undone.
fn unescape(quoted: &str) -> Option<String> {
    let mut name = String::with_capacity(quoted.len());
    let mut chars = quoted.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            name.push(c);
            continue;
        }
        name.push(match chars.next()? {
            'n' => '\n',
            't' => '\t',
            'r' => '\r',
            '0' => '\0',
            'b' => '\x08',
            'f' => '\x0c',
            'x' => {
                let hex: String = chars.by_ref().take(2).collect();
                char::from(u8::from_str_radix(&hex, 16).ok()?)
            }
            c => c,
        });
    }
    Some(name)
}

fn hex(text: &str) -> String {
    let mut hex = String::with_capacity(text.len() * 2);
    for byte in text.bytes() {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

fn unhex(hex: &str) -> Option<String> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|pos| u8::from_str_radix(hex.get(pos..pos + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

/// A resolved JSON type name.
#[derive(Debug, PartialEq)]
pub(crate) enum ResolvedJson<'a> {
    /// JSON as text, a string per row.
    Text { name: String },
    /// The typed and the dynamic paths with the types of their data.
    Paths {
        name: String,
        typed: Vec<(String, &'a str)>,
        dynamic: Vec<(String, &'a str)>,
    },
}

/// The parts of a resolved `JSON@N@Paths(...)` or `JSON@N@Text`.
pub(crate) fn parse_resolved_json(source: &str) -> Option<ResolvedJson<'_>> {
    let (name, rest) = source.strip_prefix("JSON@")?.split_once('@')?;
    let name = unhex(name)?;
    if rest == "Text" {
        return Some(ResolvedJson::Text { name });
    }
    let body = rest.strip_prefix("Paths(")?.strip_suffix(')')?;
    let mut typed = Vec::new();
    let mut dynamic = Vec::new();
    if !body.is_empty() {
        for entry in split_top_level(body)? {
            let (path, type_name) = entry.get(1..)?.split_once(' ')?;
            let path = unhex(path)?;
            match entry.as_bytes()[0] {
                b'T' => typed.push((path, type_name)),
                b'D' => dynamic.push((path, type_name)),
                _ => return None,
            }
        }
    }
    Some(ResolvedJson::Paths {
        name,
        typed,
        dynamic,
    })
}

/// The type's own name of the resolved JSON at the start of `text`, and the
/// length of the resolved name.
pub(crate) fn resolved_json_at(text: &str) -> Option<(String, usize)> {
    let rest = text.strip_prefix("JSON@")?;
    let (name, after) = rest.split_once('@')?;
    let end = if after.starts_with("Text") {
        "Text".len()
    } else {
        super::dynamic::parenthesized_end(after)?
    };
    let len = "JSON@".len() + name.len() + 1 + end;
    Some((unhex(name)?, len))
}

/// Reads the structure of a JSON column of type `type_name` and the
/// prefixes of its paths, and gives its resolved type name.
pub(crate) fn read_json_prefix<R: ReadEx>(reader: &mut R, type_name: &str) -> Result<String> {
    let Some(typed) = parse_json_type(type_name) else {
        return Err(bad(format!("{type_name} is not a JSON type")));
    };
    let version: u64 = reader.read_scalar()?;
    match version {
        VERSION_STRING => return Ok(format!("JSON@{}@Text", hex(type_name))),
        VERSION_V1 => {
            reader.read_uvarint()?;
        }
        VERSION_V2 => {}
        _ => {
            return Err(bad(format!(
                "JSON structure of version {version} is not supported"
            )))
        }
    }
    let count = reader.read_uvarint()?;
    if count > MAX_PATHS {
        return Err(bad(format!("a JSON column of {count} dynamic paths")));
    }
    let paths = (0..count)
        .map(|_| reader.read_string())
        .collect::<Result<Vec<_>>>()?;
    let mut entries = Vec::with_capacity(typed.len() + paths.len());
    for (path, path_type) in &typed {
        let resolved = read_state_prefix(reader, path_type)?;
        entries.push(format!("T{} {resolved}", hex(path)));
    }
    for path in &paths {
        let resolved = read_state_prefix(reader, "Dynamic")?;
        entries.push(format!("D{} {resolved}", hex(path)));
    }
    // The shared data, an array of tuples of strings, has no prefix.
    Ok(format!(
        "JSON@{}@Paths({})",
        hex(type_name),
        entries.join(", ")
    ))
}

pub(super) fn bad(message: String) -> Error {
    Error::Driver(DriverError::Deserialize(message.into()))
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_type_names() {
        assert_eq!(parse_json_type("JSON"), Some(vec![]));
        assert_eq!(
            parse_json_type(
                "JSON(max_dynamic_paths=10, b.c UInt32, SKIP d, SKIP REGEXP 'x,)', \
                 `a b\\`` String, max_dynamic_types = 3)"
            ),
            Some(vec![
                ("a b`".to_owned(), "String"),
                ("b.c".to_owned(), "UInt32")
            ])
        );
        assert_eq!(parse_json_type("Tuple(a UInt8)"), None);
        assert_eq!(unhex(&hex("a.é")), Some("a.é".to_owned()));
    }

    #[test]
    fn test_resolved_names() {
        let resolved = format!(
            "JSON@{}@Paths(T{} UInt32, D{} Dynamic@@Variant(SharedVariant))",
            hex("JSON(a UInt32)"),
            hex("a"),
            hex("b.c")
        );
        assert_eq!(
            parse_resolved_json(&resolved),
            Some(ResolvedJson::Paths {
                name: "JSON(a UInt32)".to_owned(),
                typed: vec![("a".to_owned(), "UInt32")],
                dynamic: vec![("b.c".to_owned(), "Dynamic@@Variant(SharedVariant)")],
            })
        );
        assert_eq!(
            resolved_json_at(&format!("{resolved}, x")),
            Some(("JSON(a UInt32)".to_owned(), resolved.len()))
        );
        let text = format!("JSON@{}@Text", hex("JSON"));
        assert_eq!(
            parse_resolved_json(&text),
            Some(ResolvedJson::Text {
                name: "JSON".to_owned()
            })
        );
        let empty = format!("JSON@{}@Paths()", hex("JSON"));
        assert!(matches!(
            parse_resolved_json(&empty),
            Some(ResolvedJson::Paths { typed, dynamic, .. }) if typed.is_empty() && dynamic.is_empty()
        ));
    }
}
