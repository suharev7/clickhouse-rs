//! Whether the bytes of a Native block are all there, found by walking them
//! without building a column. The reader parses a block only once it is
//! whole: parsing one that is still arriving, and dropping what was built
//! when the bytes run out, is what made reading a large result cost many
//! times its size.
//!
//! The walk knows the layouts `Column::read` reads, sparse and replicated
//! ones among them. For anything else, and for lengths, counts and flags the
//! reader would reject, it answers `Unknown` and the reader tries: a walk
//! must never wait for bytes the reader would not. Values the reader rejects
//! (a date out of range) are reported when the block is parsed, once all of
//! it has come.

use std::{collections::HashMap, io::Cursor};

use chrono_tz::Tz;

use crate::{
    binary::{protocol, ReadEx},
    types::{
        block::BlockInfo,
        column::{
            dynamic::{parse_dynamic_type, parse_resolved_dynamic, SHARED_VARIANT},
            factory::{
                parse_array_type, parse_date_time, parse_date_time64, parse_decimal, parse_enum16,
                parse_enum8, parse_fixed_string, parse_low_cardinality, parse_map_type,
                parse_nullable_type, parse_simple_agg_fun,
            },
            gather::nullable_inner,
            json::{parse_json_type, parse_resolved_json, ResolvedJson, MAX_SHARED_ENTRIES},
            low_cardinality::{
                HAS_ADDITIONAL_KEYS_BIT, INDEX_TYPE_MASK, NEED_GLOBAL_DICTIONARY_BIT,
            },
            sparse::{Kinds, END_OF_GRANULE},
            state_prefix::read_state_prefix,
            variant::{parse_variant_type, NULL_DISCRIMINATOR},
        },
        decimal::NoBits,
    },
};

/// What the bytes hold of a block.
#[derive(Debug, PartialEq)]
pub(crate) enum Measure {
    /// All of it, in this many bytes.
    Complete(usize),
    /// Not all of it yet.
    Incomplete,
    /// A column of a layout the walk does not know.
    Unknown,
}

/// Why a walk stopped.
#[derive(Debug, PartialEq)]
enum Stop {
    Short,
    Unknown,
}

type Walk = std::result::Result<usize, Stop>;

/// How far a scan over values of a column got: the values walked, where the
/// next one starts, what it keeps of them (the last end offset or the total
/// length of strings, the values of sparse groups, the largest index) and,
/// for sparse groups, whether the last one was seen.
#[derive(Clone, Copy, Debug)]
struct Scan {
    count: usize,
    pos: usize,
    value: u64,
    done: bool,
}

impl Scan {
    fn at(pos: usize) -> Scan {
        Scan {
            count: 0,
            pos,
            value: 0,
            done: false,
        }
    }
}

/// What a scan goes over, and how many values: values of no rows take no
/// bytes, so the next ones start at the same offset.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Scanned {
    Strings(usize),
    SparseGroups(usize),
    Indexes(usize),
    Offsets(usize),
    /// The rows of each alternative of a Variant: `Scan::value` of
    /// `Alternative(rows, index)`, once `Alternatives(rows)` is there.
    Alternatives(usize),
    Alternative(usize, usize),
}

/// The scans of a column, by where they start and what they go over.
type Scans = HashMap<(usize, Scanned), Scan>;

/// A walk over a block that goes on where it stopped when more bytes come:
/// the header and the columns already walked are not walked again, nor the
/// values already scanned in the next one.
#[derive(Debug, Default)]
pub(crate) struct BlockWalk {
    /// The number of columns and of rows.
    header: Option<(usize, usize)>,
    /// Columns walked whole.
    columns: usize,
    /// Where the next column starts.
    offset: usize,
    scans: Scans,
}

impl BlockWalk {
    /// Walks `bytes`, the start of a block of protocol `revision`, from where
    /// the last walk stopped; the bytes must be those of the last walk and
    /// more.
    pub(crate) fn walk(&mut self, bytes: &[u8], revision: u64) -> Measure {
        let (columns, rows) = match self.header {
            Some(header) => header,
            None => {
                let mut cursor = Cursor::new(bytes);
                let header = BlockInfo::read(&mut cursor)
                    .and_then(|_| cursor.read_uvarint())
                    .and_then(|columns| Ok((columns, cursor.read_uvarint()?)));
                let header = match header {
                    Ok((columns, rows)) => {
                        match (usize::try_from(columns), usize::try_from(rows)) {
                            (Ok(columns), Ok(rows)) => (columns, rows),
                            _ => return Measure::Unknown,
                        }
                    }
                    Err(e) if e.is_would_block() => return Measure::Incomplete,
                    Err(_) => return Measure::Unknown,
                };
                self.header = Some(header);
                self.offset = cursor.position() as usize;
                header
            }
        };
        while self.columns < columns {
            match column(bytes, self.offset, rows, revision, &mut self.scans) {
                Ok(end) => {
                    self.offset = end;
                    self.columns += 1;
                    self.scans.clear();
                }
                Err(Stop::Short) => return Measure::Incomplete,
                Err(Stop::Unknown) => return Measure::Unknown,
            }
        }
        Measure::Complete(self.offset)
    }
}

/// A read error as a stop: bytes not there yet, or the reader's to report.
fn stop(e: crate::errors::Error) -> Stop {
    if e.is_would_block() {
        Stop::Short
    } else {
        Stop::Unknown
    }
}

/// The end of the column at `start`: its name, its type, the custom flag and
/// kinds, and the data of `rows` rows.
fn column(bytes: &[u8], start: usize, rows: usize, revision: u64, scans: &mut Scans) -> Walk {
    let mut cursor = Cursor::new(bytes);
    cursor.set_position(start as u64);
    // Read as the reader reads them, so that a name that is not text is its
    // error too.
    cursor.read_string().map_err(stop)?;
    let type_name = cursor.read_string().map_err(stop)?;
    let mut kinds = None;
    if revision >= protocol::DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION {
        let has_custom: u8 = cursor.read_scalar().map_err(stop)?;
        if has_custom != 0 {
            if revision < protocol::DBMS_MIN_REVISION_WITH_SPARSE_SERIALIZATION {
                return Err(Stop::Unknown);
            }
            kinds = Some(Kinds::read(&mut cursor, &type_name).map_err(stop)?);
        }
    }
    let pos = cursor.position() as usize;
    let size_stream =
        revision >= protocol::DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION;
    // No rows are no bytes after the header; the reader still checks the
    // type, and so does the walk.
    if rows == 0 {
        return data(bytes, pos, &type_name, 0, size_stream, scans);
    }
    // The prefixes as the reader reads them: one it rejects is its to report,
    // and a Dynamic's names the types its data is walked by.
    let type_name = read_state_prefix(&mut cursor, &type_name).map_err(stop)?;
    let pos = cursor.position() as usize;
    match &kinds {
        Some(kinds) => special(bytes, pos, &type_name, rows, size_stream, kinds, scans),
        None => data(bytes, pos, &type_name, rows, size_stream, scans),
    }
}

/// `len` bytes from `pos`.
fn need(bytes: &[u8], pos: usize, len: usize) -> Walk {
    // More than a buffer can hold is the reader's error to report.
    if len > isize::MAX as usize {
        return Err(Stop::Unknown);
    }
    match pos.checked_add(len) {
        Some(end) if end <= bytes.len() => Ok(end),
        Some(_) => Err(Stop::Short),
        None => Err(Stop::Unknown),
    }
}

/// The `u64` at `pos`, which the caller has checked is there.
fn u64_at(bytes: &[u8], pos: usize) -> u64 {
    u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap())
}

/// The varint at `pos` and where it ends.
fn uvarint(bytes: &[u8], pos: usize) -> std::result::Result<(u64, usize), Stop> {
    let mut cursor = Cursor::new(bytes);
    cursor.set_position(pos as u64);
    let value = cursor.read_uvarint().map_err(stop)?;
    Ok((value, cursor.position() as usize))
}

/// `rows` values of `width` bytes.
fn fixed(bytes: &[u8], pos: usize, rows: usize, width: usize) -> Walk {
    need(bytes, pos, rows.checked_mul(width).ok_or(Stop::Unknown)?)
}

/// The end of `rows` offsets of an array or map as UInt64 from `pos`, and
/// the last of them. Offsets that go back are left to the reader: rows
/// picked from them are rejected when gathered.
fn offsets(
    bytes: &[u8],
    pos: usize,
    rows: usize,
    scans: &mut Scans,
) -> std::result::Result<(usize, usize), Stop> {
    // No rows take no bytes, and the next offsets start at the same place.
    if rows == 0 {
        return Ok((pos, 0));
    }
    let end = fixed(bytes, pos, rows, 8)?;
    let key = (pos, Scanned::Offsets(rows));
    let last = match scans.get(&key) {
        Some(scan) => scan.value,
        None => {
            let mut last = 0;
            for at in (pos..end).step_by(8) {
                let offset = u64_at(bytes, at);
                if offset < last {
                    return Err(Stop::Unknown);
                }
                last = offset;
            }
            let mut scan = Scan::at(end);
            scan.value = last;
            scans.insert(key, scan);
            last
        }
    };
    Ok((end, usize::try_from(last).map_err(|_| Stop::Unknown)?))
}

/// The largest of `rows` little-endian indexes of `width` bytes at `pos`,
/// once all of them are there, scanned once; and where they end.
fn largest_index(
    bytes: &[u8],
    pos: usize,
    rows: usize,
    width: usize,
    scans: &mut Scans,
) -> std::result::Result<(u64, usize), Stop> {
    let end = fixed(bytes, pos, rows, width)?;
    let key = (pos, Scanned::Indexes(rows));
    if let Some(scan) = scans.get(&key) {
        return Ok((scan.value, end));
    }
    let largest = bytes[pos..end]
        .chunks_exact(width)
        .map(|index| {
            let mut value = [0_u8; 8];
            value[..width].copy_from_slice(index);
            u64::from_le_bytes(value)
        })
        .max()
        .unwrap_or(0);
    let mut scan = Scan::at(end);
    scan.value = largest;
    scans.insert(key, scan);
    Ok((largest, end))
}

/// A column of a custom serialization, mirroring `sparse::load`: replicated
/// rows or sparse values.
fn special(
    bytes: &[u8],
    pos: usize,
    type_name: &str,
    rows: usize,
    size_stream: bool,
    kinds: &Kinds,
    scans: &mut Scans,
) -> Walk {
    if kinds.replicated {
        let (count, pos) = uvarint(bytes, pos)?;
        if count != rows as u64 {
            return Err(Stop::Unknown);
        }
        let width_end = need(bytes, pos, 1)?;
        let width = match bytes[pos] {
            width @ (1 | 2 | 4 | 8) => usize::from(width),
            _ => return Err(Stop::Unknown),
        };
        let (largest, pos) = largest_index(bytes, width_end, rows, width, scans)?;
        let (distinct, pos) = uvarint(bytes, pos)?;
        // An index past the distinct rows is the reader's error to report.
        if largest >= distinct {
            return Err(Stop::Unknown);
        }
        let distinct = usize::try_from(distinct).map_err(|_| Stop::Unknown)?;
        let nested = Kinds {
            replicated: false,
            ..kinds.clone()
        };
        return special(bytes, pos, type_name, distinct, size_stream, &nested, scans);
    }
    if kinds.sparse {
        let (values, pos) = sparse_groups(bytes, pos, rows, scans)?;
        // Those of a Nullable one are of its inner type.
        let value_type = nullable_inner(type_name).unwrap_or(type_name);
        return data(bytes, pos, value_type, values, size_stream, scans);
    }
    data(bytes, pos, type_name, rows, size_stream, scans)
}

/// The values of a sparse column of `rows` rows and where they start: the
/// defaults before each value, the last group flagged, as `read_offsets`
/// reads them. A scan that runs out of bytes is kept.
fn sparse_groups(
    bytes: &[u8],
    pos: usize,
    rows: usize,
    scans: &mut Scans,
) -> std::result::Result<(usize, usize), Stop> {
    let key = (pos, Scanned::SparseGroups(rows));
    let mut scan = scans.get(&key).copied().unwrap_or(Scan::at(pos));
    let walked = scan_sparse_groups(bytes, rows, &mut scan);
    scans.insert(key, scan);
    walked
}

/// `scan.count` is the row reached, `scan.value` the values seen.
fn scan_sparse_groups(
    bytes: &[u8],
    rows: usize,
    scan: &mut Scan,
) -> std::result::Result<(usize, usize), Stop> {
    while !scan.done {
        let (group, next) = uvarint(bytes, scan.pos)?;
        let defaults = usize::try_from(group & !END_OF_GRANULE).unwrap_or(usize::MAX);
        let row = scan.count.saturating_add(defaults);
        scan.pos = next;
        if group & END_OF_GRANULE != 0 {
            scan.count = row;
            scan.done = true;
            break;
        }
        if row >= rows {
            return Err(Stop::Unknown);
        }
        scan.count = row + 1;
        scan.value += 1;
    }
    if scan.count != rows {
        return Err(Stop::Unknown);
    }
    Ok((scan.value as usize, scan.pos))
}

/// The end of the data of `rows` rows of `type_name` at `pos`, mirroring
/// `load_data`.
fn data(
    bytes: &[u8],
    pos: usize,
    type_name: &str,
    rows: usize,
    size_stream: bool,
    scans: &mut Scans,
) -> Walk {
    if let Some(width) = fixed_width(type_name) {
        return fixed(bytes, pos, rows, width);
    }
    if is_string(type_name) {
        return strings(bytes, pos, rows, size_stream, scans);
    }
    // A JSON is its typed paths, its dynamic paths and its shared data, or
    // a string per row; with no rows, no prefix named its paths.
    if let Some(json) = parse_resolved_json(type_name) {
        return match json {
            ResolvedJson::Text { .. } => strings(bytes, pos, rows, false, scans),
            ResolvedJson::Paths { typed, dynamic, .. } => {
                let mut pos = pos;
                for (_, path_type) in typed.iter().chain(&dynamic) {
                    pos = data(bytes, pos, path_type, rows, size_stream, scans)?;
                }
                // The shared data: the end of each row's paths past the limit,
                // then their paths and values, strings after their lengths at
                // every revision.
                // Ends that go back or past the reader's limit are its to report.
                let end = fixed(bytes, pos, rows, 8)?;
                let mut entries = 0;
                for at in (pos..end).step_by(8) {
                    let next = u64_at(bytes, at);
                    if next < entries || next > MAX_SHARED_ENTRIES {
                        return Err(Stop::Unknown);
                    }
                    entries = next;
                }
                let entries = usize::try_from(entries).map_err(|_| Stop::Unknown)?;
                let pos = strings(bytes, end, entries, false, scans)?;
                strings(bytes, pos, entries, false, scans)
            }
        };
    }
    if parse_json_type(type_name).is_some() {
        return if rows == 0 {
            Ok(pos)
        } else {
            Err(Stop::Unknown)
        };
    }
    // A Dynamic is the Variant of its types, the values past its limit
    // strings; with no rows, no prefix named them.
    if let Some((_, variant)) = parse_resolved_dynamic(type_name) {
        let types = parse_variant_type(variant).ok_or(Stop::Unknown)?;
        return alternatives(bytes, pos, types, rows, size_stream, scans, true);
    }
    if parse_dynamic_type(type_name).is_some() {
        return if rows == 0 {
            Ok(pos)
        } else {
            Err(Stop::Unknown)
        };
    }
    // A discriminator per row, then the rows of each alternative.
    if let Some(types) = parse_variant_type(type_name) {
        return alternatives(bytes, pos, types, rows, size_stream, scans, false);
    }
    if let Some(inner) = parse_nullable_type(type_name) {
        let pos = fixed(bytes, pos, rows, 1)?;
        return data(bytes, pos, inner, rows, size_stream, scans);
    }
    if let Some(inner) = parse_array_type(type_name) {
        let (pos, elements) = offsets(bytes, pos, rows, scans)?;
        return data(bytes, pos, inner, elements, size_stream, scans);
    }
    if let Some((keys, values)) = parse_map_type(type_name) {
        let (pos, entries) = offsets(bytes, pos, rows, scans)?;
        let pos = data(bytes, pos, keys, entries, size_stream, scans)?;
        return data(bytes, pos, values, entries, size_stream, scans);
    }
    if let Some((_, inner)) = parse_simple_agg_fun(type_name) {
        return data(bytes, pos, inner, rows, size_stream, scans);
    }
    if let Some(inner) = parse_low_cardinality(type_name) {
        return low_cardinality(bytes, pos, inner, rows, scans);
    }
    Err(Stop::Unknown)
}

/// The discriminators of `rows` rows at `pos`, then the rows of each of
/// `types`; the `SharedVariant` of a Dynamic holds strings.
fn alternatives(
    bytes: &[u8],
    pos: usize,
    types: Vec<&str>,
    rows: usize,
    size_stream: bool,
    scans: &mut Scans,
    dynamic: bool,
) -> Walk {
    let end = fixed(bytes, pos, rows, 1)?;
    let counts = alternative_rows(&bytes[pos..end], pos, types.len(), scans)?;
    let mut pos = end;
    for (variant, count) in types.into_iter().zip(counts) {
        // The values past a Dynamic's limit are strings of their types and
        // values.
        let variant = if dynamic && variant == SHARED_VARIANT {
            "String"
        } else {
            variant
        };
        pos = data(bytes, pos, variant, count, size_stream, scans)?;
    }
    Ok(pos)
}

/// How many rows of each of `alternatives` the discriminators at `pos` hold,
/// counted once.
fn alternative_rows(
    discriminators: &[u8],
    pos: usize,
    alternatives: usize,
    scans: &mut Scans,
) -> std::result::Result<Vec<usize>, Stop> {
    let rows = discriminators.len();
    if scans.contains_key(&(pos, Scanned::Alternatives(rows))) {
        return Ok((0..alternatives)
            .map(|index| {
                scans
                    .get(&(pos, Scanned::Alternative(rows, index)))
                    .map_or(0, |scan| scan.value as usize)
            })
            .collect());
    }
    let mut counts = vec![0_usize; alternatives];
    for &discriminator in discriminators {
        if discriminator == NULL_DISCRIMINATOR {
            continue;
        }
        match counts.get_mut(usize::from(discriminator)) {
            Some(count) => *count += 1,
            // One past the types is the reader's error to report.
            None => return Err(Stop::Unknown),
        }
    }
    for (index, &count) in counts.iter().enumerate() {
        let mut scan = Scan::at(pos);
        scan.value = count as u64;
        scans.insert((pos, Scanned::Alternative(rows, index)), scan);
    }
    scans.insert((pos, Scanned::Alternatives(rows)), Scan::at(pos));
    Ok(counts)
}

/// Whether the time zone a type names, if it names one, is one the reader
/// knows.
fn known_zone(zone: &Option<String>) -> bool {
    zone.as_ref().is_none_or(|zone| zone.parse::<Tz>().is_ok())
}

/// The width of a value of the types read as fixed-size values.
fn fixed_width(type_name: &str) -> Option<usize> {
    const WIDTHS: &[(&[&str], usize)] = &[
        (&["Bool", "UInt8", "Int8", "TinyInt"], 1),
        (&["UInt16", "Int16", "SmallInt", "Date"], 2),
        (
            &[
                "UInt32", "Int32", "Int", "Integer", "Float32", "Float", "IPv4",
            ],
            4,
        ),
        (&["UInt64", "Int64", "BigInt", "Float64", "Double"], 8),
        (&["UInt128", "Int128", "IPv6", "UUID"], 16),
    ];
    for (names, width) in WIDTHS {
        if names
            .iter()
            .any(|name| type_name.eq_ignore_ascii_case(name))
        {
            return Some(*width);
        }
    }
    // In the order `load_data` tries them: nullables, arrays and maps are
    // not fixed, and no name below is taken by an earlier one.
    if parse_nullable_type(type_name).is_some()
        || parse_array_type(type_name).is_some()
        || parse_map_type(type_name).is_some()
    {
        return None;
    }
    if let Some(len) = parse_fixed_string(type_name) {
        return Some(len);
    }
    if let Some((_, _, nobits)) = parse_decimal(type_name) {
        return Some(match nobits {
            NoBits::N32 => 4,
            NoBits::N64 => 8,
        });
    }
    if parse_enum8(type_name).is_some() {
        return Some(1);
    }
    if parse_enum16(type_name).is_some() {
        return Some(2);
    }
    if let Some(zone) = parse_date_time(type_name) {
        return known_zone(&zone).then_some(4);
    }
    if let Some((_, zone)) = parse_date_time64(type_name) {
        return known_zone(&zone).then_some(8);
    }
    None
}

fn is_string(type_name: &str) -> bool {
    [
        "String",
        "Char",
        "Varchar",
        "Text",
        "TinyText",
        "MediumText",
        "LongText",
        "Blob",
        "TinyBlob",
        "MediumBlob",
        "LongBlob",
    ]
    .iter()
    .any(|name| type_name.eq_ignore_ascii_case(name))
}

/// `rows` strings: their end offsets, then their bytes, or each after its
/// length. A scan that runs out of bytes is kept and goes on from there.
fn strings(bytes: &[u8], pos: usize, rows: usize, size_stream: bool, scans: &mut Scans) -> Walk {
    if rows == 0 {
        return Ok(pos);
    }
    let key = (pos, Scanned::Strings(rows));
    let mut scan = scans.get(&key).copied().unwrap_or(Scan::at(pos));
    let walked = scan_strings(bytes, rows, size_stream, &mut scan);
    scans.insert(key, scan);
    walked
}

fn scan_strings(bytes: &[u8], rows: usize, size_stream: bool, scan: &mut Scan) -> Walk {
    if size_stream {
        // Offsets that go back are the reader's error to report.
        while scan.count < rows {
            let end = need(bytes, scan.pos, 8)?;
            let offset = u64_at(bytes, scan.pos);
            if offset < scan.value {
                return Err(Stop::Unknown);
            }
            scan.value = offset;
            scan.pos = end;
            scan.count += 1;
        }
        let total = usize::try_from(scan.value).map_err(|_| Stop::Unknown)?;
        return need(bytes, scan.pos, total);
    }
    // `scan.value` is the length of the strings so far: the reader keeps them
    // in one buffer, and one longer than a buffer can hold is its error.
    while scan.count < rows {
        let (len, start) = uvarint(bytes, scan.pos)?;
        let total = scan.value.checked_add(len).ok_or(Stop::Unknown)?;
        if total > isize::MAX as u64 {
            return Err(Stop::Unknown);
        }
        scan.pos = need(bytes, start, len as usize)?;
        scan.value = total;
        scan.count += 1;
    }
    Ok(scan.pos)
}

/// The key version, the keys' flags, the dictionary (strings after their
/// lengths at every revision), the number of keys and the keys, as
/// `read_inner` reads them; no rows are no bytes.
fn low_cardinality(bytes: &[u8], pos: usize, inner: &str, rows: usize, scans: &mut Scans) -> Walk {
    // The dictionary of LowCardinality(Nullable(T)) holds plain values of T.
    let dictionary_type = parse_nullable_type(inner).unwrap_or(inner);
    // No rows are no bytes; the reader still checks the dictionary's type.
    if rows == 0 {
        return data(bytes, pos, dictionary_type, 0, false, scans);
    }
    // Flags the reader rejects are its to report; the version is a prefix.
    let flags_end = need(bytes, pos, 8)?;
    let flags = u64_at(bytes, pos);
    if flags & NEED_GLOBAL_DICTIONARY_BIT != 0 || flags & HAS_ADDITIONAL_KEYS_BIT == 0 {
        return Err(Stop::Unknown);
    }
    let width = match flags & INDEX_TYPE_MASK {
        kind @ 0..=3 => 1_usize << kind,
        _ => return Err(Stop::Unknown),
    };
    let dictionary_end = need(bytes, flags_end, 8)?;
    let dictionary = usize::try_from(u64_at(bytes, flags_end)).map_err(|_| Stop::Unknown)?;
    let pos = data(
        bytes,
        dictionary_end,
        dictionary_type,
        dictionary,
        false,
        scans,
    )?;
    let keys_end = need(bytes, pos, 8)?;
    let keys = usize::try_from(u64_at(bytes, pos)).map_err(|_| Stop::Unknown)?;
    fixed(bytes, keys_end, keys, width)
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;

    use super::*;
    use crate::{
        binary::Encoder,
        types::{Block, Simple},
    };

    /// The bytes of `block` at `revision`.
    fn written(block: &Block<Simple>, revision: u64) -> Vec<u8> {
        let mut encoder = Encoder::new();
        block.write(&mut encoder, false, revision);
        encoder.get_buffer()
    }

    /// Every prefix of `bytes`, walked on from the last, is short; the whole
    /// is complete, and as long as the reader finds it.
    fn walk_every_prefix(bytes: &[u8], revision: u64) {
        let mut walk = BlockWalk::default();
        for len in 0..bytes.len() {
            assert_eq!(
                walk.walk(&bytes[..len], revision),
                Measure::Incomplete,
                "{revision}: {len} of {} bytes",
                bytes.len()
            );
        }
        assert_eq!(
            walk.walk(bytes, revision),
            Measure::Complete(bytes.len()),
            "{revision}"
        );
        assert_eq!(
            BlockWalk::default().walk(bytes, revision),
            Measure::Complete(bytes.len())
        );
        let mut cursor = Cursor::new(bytes);
        Block::<Simple>::load(&mut cursor, Tz::UTC, false, revision).unwrap();
        assert_eq!(cursor.position() as usize, bytes.len(), "{revision}");
    }

    #[test]
    fn test_every_prefix_is_short_and_the_whole_is_complete() {
        let maps: Vec<HashMap<String, u8>> = (0..4_u8)
            .map(|i| (0..i).map(|k| ("k".repeat(usize::from(k)), k)).collect())
            .collect();
        let block = Block::<Simple>::new()
            .column("i", vec![1_u32, 2, 3, 4])
            .column("s", vec!["", "a", "bcd", "ef"])
            .column("n", vec![None, Some(7_i64), None, Some(-1)])
            .column("a", vec![vec!["p"], vec![], vec!["", "q"], vec!["r"]])
            .column("m", maps);
        for revision in [54429, 54491, 54492] {
            walk_every_prefix(&written(&block, revision), revision);
        }
    }

    /// A block of one column of `rows` rows of `type_name`, its data `data`.
    fn one_column(type_name: &str, rows: u64, custom: &[u8], data: &[u8]) -> Vec<u8> {
        let mut encoder = Encoder::new();
        encoder.write_bytes(&[1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0]);
        encoder.uvarint(1);
        encoder.uvarint(rows);
        encoder.string("c");
        encoder.string(type_name);
        encoder.write_bytes(custom);
        encoder.write_bytes(data);
        encoder.get_buffer()
    }

    #[test]
    fn test_arrays_of_no_rows_before_others() {
        // Map(String, Array(String)) of two rows: the first map is empty, the
        // second has one entry, ("a", []); the keys of no rows and the arrays
        // of no elements take no bytes.
        for revision in [54491_u64, 54492] {
            let mut data = Encoder::new();
            data.write(0_u64);
            data.write(1_u64);
            if revision >= 54492 {
                data.write(1_u64);
                data.write_bytes(b"a");
            } else {
                data.string("a");
            }
            data.write(0_u64);
            let bytes = one_column("Map(String, Array(String))", 2, &[0], data.get_buffer_ref());
            walk_every_prefix(&bytes, revision);
        }
    }

    #[test]
    fn test_sparse_and_replicated_columns() {
        // Sparse UInt32 of five rows: 0, 7, 0, 0, 9.
        let mut sparse = Encoder::new();
        sparse.uvarint(1);
        sparse.uvarint(2);
        sparse.uvarint(END_OF_GRANULE);
        sparse.write(7_u32);
        sparse.write(9_u32);
        walk_every_prefix(
            &one_column("UInt32", 5, &[1, 1], sparse.get_buffer_ref()),
            54492,
        );

        // Sparse Nullable(String): NULL, 'x', NULL; values of the inner type.
        let mut nullable = Encoder::new();
        nullable.uvarint(1);
        nullable.uvarint(END_OF_GRANULE | 1);
        nullable.write(1_u64);
        nullable.write_bytes(b"x");
        let bytes = one_column("Nullable(String)", 3, &[1, 1], nullable.get_buffer_ref());
        walk_every_prefix(&bytes, 54492);

        // Replicated strings over sparse distinct rows: '', 'x', ''.
        let mut replicated = Encoder::new();
        replicated.uvarint(3);
        replicated.write(1_u8);
        replicated.write_bytes(&[0, 1, 0]);
        replicated.uvarint(2);
        replicated.uvarint(1);
        replicated.uvarint(END_OF_GRANULE);
        replicated.write(1_u64);
        replicated.write_bytes(b"x");
        let bytes = one_column(
            "String",
            3,
            &[1, 5, 3, 0, 1, 3],
            replicated.get_buffer_ref(),
        );
        walk_every_prefix(&bytes, 54492);
    }

    #[test]
    fn test_types_and_their_widths() {
        for (type_name, width) in [
            ("UInt8", 1),
            ("Bool", 1),
            ("Enum8('a' = 1)", 1),
            ("Date", 2),
            ("Enum16('a' = 1)", 2),
            ("DateTime", 4),
            ("DateTime('UTC')", 4),
            ("Decimal(9, 2)", 4),
            ("IPv4", 4),
            ("DateTime64(3, 'UTC')", 8),
            ("Decimal(18, 2)", 8),
            ("UUID", 16),
            ("FixedString(5)", 5),
        ] {
            assert_eq!(fixed_width(type_name), Some(width), "{type_name}");
        }
        // Not fixed, or what the reader rejects.
        for type_name in [
            "String",
            "Nullable(UInt8)",
            "Array(UInt8)",
            "JSON",
            "Enum8()",
            "DateTime('Mars/Olympus')",
            "DateTime64(3, 'Mars/Olympus')",
        ] {
            assert_eq!(fixed_width(type_name), None, "{type_name}");
        }
        // A Dynamic is walked by the types its prefix names: the rows of
        // Variant(SharedVariant, UInt16) here.
        let dynamic = |version: u64| {
            let mut encoder = Encoder::new();
            encoder.string("x");
            encoder.string("Dynamic");
            encoder.write(0_u8);
            encoder.write(version);
            encoder.uvarint(1);
            encoder.string("UInt16");
            encoder.write(0_u64);
            encoder.write_bytes(&[1, NULL_DISCRIMINATOR]);
            encoder.write(7_u16);
            encoder.get_buffer()
        };
        let bytes = dynamic(2);
        assert_eq!(
            column(&bytes, 0, 2, 54492, &mut Scans::new()),
            Ok(bytes.len())
        );
        assert_eq!(
            column(&bytes[..bytes.len() - 1], 0, 2, 54492, &mut Scans::new()),
            Err(Stop::Short)
        );
        // A structure the reader does not read is its to report.
        assert_eq!(
            column(&dynamic(3), 0, 2, 54492, &mut Scans::new()),
            Err(Stop::Unknown)
        );
    }

    #[test]
    fn test_what_the_reader_rejects_is_left_to_it() {
        // The header of a column of `type_name`.
        let header = |name: &[u8], type_name: &str| {
            let mut encoder = Encoder::new();
            encoder.byte_string(name);
            encoder.string(type_name);
            encoder.write(0_u8);
            encoder
        };
        let walked = |encoder: Encoder, rows| {
            column(&encoder.get_buffer(), 0, rows, 54492, &mut Scans::new())
        };
        // A name that is not text.
        assert_eq!(walked(header(b"\xff", "UInt8"), 1), Err(Stop::Unknown));
        // A LowCardinality key version other than 1.
        let mut encoder = header(b"x", "LowCardinality(String)");
        encoder.write(2_u64);
        assert_eq!(walked(encoder, 1), Err(Stop::Unknown));
        // A global dictionary, and keys without their own dictionary.
        for flags in [1_u64 << 8 | 1 << 9, 0] {
            let mut encoder = header(b"x", "LowCardinality(String)");
            encoder.write(1_u64);
            encoder.write(flags);
            assert_eq!(walked(encoder, 1), Err(Stop::Unknown), "{flags}");
        }
        // String offsets that go back, with their bytes not there.
        let mut encoder = header(b"x", "String");
        encoder.write(5_u64);
        encoder.write(3_u64);
        assert_eq!(walked(encoder, 2), Err(Stop::Unknown));
        // A replicated index past the distinct rows, whose values are not there.
        let mut encoder = Encoder::new();
        encoder.string("x");
        encoder.string("String");
        encoder.write_bytes(&[1, 4]);
        encoder.uvarint(2);
        encoder.write_bytes(&[1, 0, 3]);
        encoder.uvarint(2);
        assert_eq!(walked(encoder, 2), Err(Stop::Unknown));
        // A type the reader does not know, in a column of no rows.
        assert_eq!(
            walked(header(b"x", "Object('json')"), 0),
            Err(Stop::Unknown)
        );
        // Strings whose lengths add up to more than a buffer holds.
        let mut encoder = header(b"x", "String");
        encoder.string("a");
        encoder.uvarint(isize::MAX as u64);
        assert_eq!(
            column(&encoder.get_buffer(), 0, 2, 54491, &mut Scans::new()),
            Err(Stop::Unknown)
        );
        // Array offsets that go back.
        let mut encoder = header(b"x", "Array(UInt8)");
        encoder.write(2_u64);
        encoder.write(1_u64);
        assert_eq!(walked(encoder, 2), Err(Stop::Unknown));
        // A type the reader does not know, in a column of no rows; a Dynamic
        // or a JSON of none has no prefix and no data.
        assert_eq!(
            walked(header(b"x", "Object('json')"), 0),
            Err(Stop::Unknown)
        );
        for type_name in ["Dynamic", "JSON(a UInt8)"] {
            let bytes = header(b"x", type_name).get_buffer();
            assert_eq!(
                column(&bytes, 0, 0, 54492, &mut Scans::new()),
                Ok(bytes.len())
            );
        }
        // A length no buffer can hold.
        let mut encoder = header(b"x", "String");
        encoder.uvarint(u64::MAX);
        assert_eq!(
            column(&encoder.get_buffer(), 0, 1, 54491, &mut Scans::new()),
            Err(Stop::Unknown)
        );
    }
}
