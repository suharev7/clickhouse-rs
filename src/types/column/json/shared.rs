//! The shared data of a JSON column: the paths past its limit of dynamic
//! paths, an `Array(Tuple(String, String))` of each row's paths and their
//! Dynamic values in binary. Its strings come after their lengths at every
//! revision. They are read as dynamic paths of their own, so that a JSON
//! column holds no shared data.

use std::{collections::BTreeMap, sync::Arc};

use chrono_tz::Tz;

use super::bad;
use crate::{
    binary::ReadEx,
    errors::Result,
    types::column::{
        binary_value::{read_dynamic_value, Types},
        column_data::{ArcColumnData, ColumnData},
        dynamic::DynamicColumnData,
    },
};

/// The most paths and values the shared data of a block may hold before its
/// strings are read.
pub(crate) const MAX_SHARED_ENTRIES: u64 = 1 << 28;

/// The most rows of all the dynamic paths made of shared ones in a block: a
/// path in one row of many is a column of all of them.
const MAX_SPREAD_ROWS: usize = 1 << 26;

/// Reads the shared data of `size` rows, and gives its paths as Dynamic
/// columns of `size` rows, in the order of the paths.
pub(super) fn read_shared<R: ReadEx>(
    reader: &mut R,
    size: usize,
    tz: Tz,
) -> Result<Vec<(String, ArcColumnData)>> {
    let mut ends = Vec::with_capacity(size.min(1 << 16));
    let mut last = 0_u64;
    for _ in 0..size {
        let end: u64 = reader.read_scalar()?;
        if end < last || end > MAX_SHARED_ENTRIES {
            return Err(bad(format!("shared data of a JSON column ending at {end}")));
        }
        last = end;
        ends.push(end as usize);
    }
    if last == 0 {
        return Ok(Vec::new());
    }
    let strings = |reader: &mut R| {
        (0..last)
            .map(|_| {
                let mut text = Vec::new();
                reader.read_str_onto(&mut text)?;
                Ok(text)
            })
            .collect::<Result<Vec<_>>>()
    };
    let paths = strings(reader)?;
    let values = strings(reader)?;

    let mut types = Types::new(tz);
    let mut columns: BTreeMap<String, DynamicColumnData> = BTreeMap::new();
    let mut start = 0;
    for (row, &end) in ends.iter().enumerate() {
        for entry in start..end {
            let path = String::from_utf8(paths[entry].clone())
                .map_err(|_| bad("a JSON path is not UTF-8".into()))?;
            let value = read_dynamic_value(&values[entry], &mut types)?;
            if !columns.contains_key(&path) {
                if (columns.len() + 1).saturating_mul(size) > MAX_SPREAD_ROWS {
                    return Err(bad(format!(
                        "{} shared paths of a JSON column in {size} rows are too many to read",
                        columns.len() + 1
                    )));
                }
                let mut column = DynamicColumnData::empty(None, tz, size)?;
                for _ in 0..row {
                    column.push_typed(None)?;
                }
                columns.insert(path.clone(), column);
            }
            let column = columns.get_mut(&path).expect("a column of the path");
            // A path given twice in a row keeps its first value.
            if column.len() == row {
                column.push_typed(value)?;
            }
        }
        for column in columns.values_mut() {
            if column.len() == row {
                column.push_typed(None)?;
            }
        }
        start = end;
    }
    Ok(columns
        .into_iter()
        .map(|(path, column)| (path, Arc::new(column) as ArcColumnData))
        .collect())
}
