//! Picks rows of a column into a new dense one: the rows of a sparse column
//! among its defaults, and the rows a replicated column points to. The result
//! is read from Native bytes by the ordinary loader, so it is the column the
//! server would have sent dense, in every way.

use std::io::{self, Cursor};

use chrono_tz::Tz;

use crate::{
    binary::Encoder,
    errors::{DriverError, Error, Result},
    types::{
        column::{
            column_data::{ArcColumnData, ColumnData},
            dynamic::{parse_resolved_dynamic, SHARED_VARIANT},
            factory::{parse_array_type, parse_map_type, parse_simple_agg_fun},
            json::{parse_resolved_json, ResolvedJson},
            list::List,
            variant::{parse_variant_type, NULL_DISCRIMINATOR},
            ArcColumnWrapper, BoxColumnWrapper,
        },
        SqlType, Value,
    },
};

/// A column of `type_name` whose rows are `picks`: a row of `values`, or the
/// default of the type (`None`).
pub(crate) fn gather(
    values: &(dyn ColumnData + Send + Sync),
    picks: &[Option<usize>],
    type_name: &str,
    tz: Tz,
) -> Result<ArcColumnData> {
    let mut encoder = Encoder::new();
    write_picks(values, picks, type_name, tz, &mut encoder)?;
    let bytes = encoder.get_buffer();
    <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
        &mut Cursor::new(&bytes[..]),
        type_name,
        picks.len(),
        tz,
    )
}

/// A column of `type_name`, `Nullable(T)`, whose rows are `picks` of `values`,
/// a column of `T`, and NULL elsewhere: a sparse Nullable column keeps no
/// null map (`use_default_null_map`), its defaults being the NULLs.
pub(crate) fn gather_into_nullable(
    values: &(dyn ColumnData + Send + Sync),
    picks: &[Option<usize>],
    type_name: &str,
    inner_type: &str,
    tz: Tz,
) -> Result<ArcColumnData> {
    let mut encoder = Encoder::new();
    for pick in picks {
        encoder.write(u8::from(pick.is_none()));
    }
    write_picks(values, picks, inner_type, tz, &mut encoder)?;
    let bytes = encoder.get_buffer();
    <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
        &mut Cursor::new(&bytes[..]),
        type_name,
        picks.len(),
        tz,
    )
}

/// The Native bytes of the picked rows of `values`, a column of `type_name`.
fn write_picks(
    values: &(dyn ColumnData + Send + Sync),
    picks: &[Option<usize>],
    type_name: &str,
    tz: Tz,
    encoder: &mut Encoder,
) -> Result<()> {
    // A JSON's paths one after another, then the shared data, empty in every
    // row; the default is an empty object. As text, a string per row.
    if let Some(json) = parse_resolved_json(type_name) {
        match json {
            ResolvedJson::Text { .. } => {
                for pick in picks {
                    match pick {
                        Some(index) => values.save(encoder, *index, index + 1),
                        None => encoder.string("{}"),
                    }
                }
                return Ok(());
            }
            ResolvedJson::Paths { typed, dynamic, .. } => {
                if let Some((typed_columns, dynamic_columns)) = values.json_parts() {
                    if typed_columns.len() == typed.len() && dynamic_columns.len() == dynamic.len()
                    {
                        let columns = typed_columns.iter().chain(dynamic_columns);
                        for ((_, column), (_, path_type)) in
                            columns.zip(typed.iter().chain(&dynamic))
                        {
                            write_picks(&**column, picks, path_type, tz, encoder)?;
                        }
                        for _ in picks {
                            encoder.write(0_u64);
                        }
                        return Ok(());
                    }
                }
            }
        }
    }
    let sql_type = values.sql_type();
    if is_flat(&sql_type) {
        // A value's bytes are the same alone as among others, and the
        // default of each of these types is zero bytes.
        let default = <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
            &mut io::repeat(0),
            type_name,
            1,
            tz,
        )?;
        for pick in picks {
            match pick {
                Some(index) => values.save(encoder, *index, index + 1),
                None => default.save(encoder, 0, 1),
            }
        }
        return Ok(());
    }
    // The null map of every row, then the inner values; the default is NULL.
    if let (Some((nulls, inner)), Some(inner_type)) =
        (values.nullable_parts(), nullable_inner(type_name))
    {
        for pick in picks {
            encoder.write(pick.map_or(1_u8, |index| nulls[index]));
        }
        return write_picks(&**inner, picks, inner_type, tz, encoder);
    }
    // The end of every row, then the picked elements; the default is empty.
    if let (Some((offsets, inner)), Some(inner_type)) =
        (values.array_parts(), parse_array_type(type_name))
    {
        let elements = write_offsets(offsets, inner.len(), picks, encoder)?;
        return write_picks(&**inner, &elements, inner_type, tz, encoder);
    }
    // A map is an array of keys and values, whose duplicates it keeps.
    if let (Some((offsets, keys, map_values)), Some((key_type, value_type))) =
        (values.map_parts(), parse_map_type(type_name))
    {
        let entries = write_offsets(offsets, keys.len(), picks, encoder)?;
        write_picks(&**keys, &entries, key_type, tz, encoder)?;
        return write_picks(&**map_values, &entries, value_type, tz, encoder);
    }
    // The discriminators of the picks, then the picked rows of each
    // alternative; the default is NULL. A Dynamic is the Variant of its types.
    let (variant_type, dynamic) = match parse_resolved_dynamic(type_name) {
        Some((_, variant)) => (variant, true),
        None => (type_name, false),
    };
    if let (Some((discriminators, offsets, variants)), Some(types)) =
        (values.variant_parts(), parse_variant_type(variant_type))
    {
        if variants.len() == types.len() {
            let mut picked = vec![Vec::new(); variants.len()];
            for pick in picks {
                let discriminator = pick.map_or(NULL_DISCRIMINATOR, |index| discriminators[index]);
                encoder.write(discriminator);
                if let (Some(index), Some(rows)) =
                    (pick, picked.get_mut(usize::from(discriminator)))
                {
                    rows.push(Some(offsets[*index]));
                }
            }
            // No rows of an alternative are no bytes of it.
            for ((variant, variant_type), rows) in variants.iter().zip(types).zip(&picked) {
                let variant_type = if dynamic && variant_type == SHARED_VARIANT {
                    "String"
                } else {
                    variant_type
                };
                if !rows.is_empty() {
                    write_picks(&**variant, rows, variant_type, tz, encoder)?;
                }
            }
            return Ok(());
        }
    }
    // The values of the aggregate function's type.
    if let (Some(inner), Some((_, inner_type))) = (
        values.simple_aggregate_inner(),
        parse_simple_agg_fun(type_name),
    ) {
        return write_picks(&**inner, picks, inner_type, tz, encoder);
    }
    // Anything else, LowCardinality among them, through a column built from
    // the values.
    let default = Value::default(sql_type.clone());
    let mut column = <dyn ColumnData>::from_type::<BoxColumnWrapper>(sql_type, tz, picks.len())?;
    for pick in picks {
        column.push(match pick {
            Some(index) => Value::from(values.at(*index)),
            None => default.clone(),
        });
    }
    column.save(encoder, 0, picks.len());
    Ok(())
}

/// Writes where each picked row of an array or map ends, and returns the
/// picks of their elements.
fn write_offsets(
    offsets: &List<u64>,
    elements_len: usize,
    picks: &[Option<usize>],
    encoder: &mut Encoder,
) -> Result<Vec<Option<usize>>> {
    let mut elements = Vec::new();
    for pick in picks {
        if let Some(index) = *pick {
            let start = if index == 0 { 0 } else { offsets.at(index - 1) };
            let end = offsets.at(index);
            // Offsets that go back or past the elements are not an array.
            if start > end || end > elements_len as u64 {
                return Err(Error::Driver(DriverError::Deserialize(
                    format!("array offsets {start}..{end} of {elements_len} elements").into(),
                )));
            }
            elements.extend((start..end).map(|element| Some(element as usize)));
        }
        encoder.write(elements.len() as u64);
    }
    Ok(elements)
}

/// Whether the Native bytes of a column of `sql_type` are those of its rows
/// one after another. New composite types belong to the other side.
fn is_flat(sql_type: &SqlType) -> bool {
    !matches!(
        sql_type,
        SqlType::Nullable(_)
            | SqlType::Array(_)
            | SqlType::Map(..)
            | SqlType::LowCardinality(_)
            | SqlType::SimpleAggregateFunction(..)
            | SqlType::Variant(_)
            | SqlType::Dynamic(_)
            | SqlType::Json(_)
    )
}

/// `T` of `Nullable(T)`.
pub(crate) fn nullable_inner(type_name: &str) -> Option<&str> {
    type_name.strip_prefix("Nullable(")?.strip_suffix(')')
}

#[cfg(test)]
mod test {
    use super::*;

    fn load(type_name: &str, bytes: &[u8], rows: usize) -> ArcColumnData {
        <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
            &mut Cursor::new(bytes),
            type_name,
            rows,
            Tz::UTC,
        )
        .unwrap()
    }

    fn texts(column: &ArcColumnData) -> Vec<String> {
        (0..column.len())
            .map(|row| Value::from(column.at(row)).to_string())
            .collect()
    }

    #[test]
    fn test_gather() {
        let picks = [Some(1), None, Some(0), Some(1)];

        // Flat: strings.
        let mut encoder = Encoder::new();
        encoder.string("a");
        encoder.string("bc");
        let strings = load("String", &encoder.get_buffer(), 2);
        let column = gather(&*strings, &picks, "String", Tz::UTC).unwrap();
        assert_eq!(texts(&column), ["bc", "", "a", "bc"]);

        // Nullable: a NULL and 7; the default is NULL.
        let nullable = load("Nullable(UInt8)", &[1, 0, 0, 7], 2);
        let column = gather(&*nullable, &picks, "Nullable(UInt8)", Tz::UTC).unwrap();
        assert_eq!(texts(&column), ["7", "NULL", "NULL", "7"]);
        assert_eq!(column.sql_type().to_string(), "Nullable(UInt8)");

        // Arrays [5] and [].
        let mut encoder = Encoder::new();
        encoder.write(1_u64);
        encoder.write(1_u64);
        encoder.write(5_u8);
        let arrays = load("Array(UInt8)", &encoder.get_buffer(), 2);
        let column = gather(&*arrays, &picks, "Array(UInt8)", Tz::UTC).unwrap();
        assert_eq!(texts(&column), ["[]", "[]", "[5]", "[]"]);

        // Through a column of values: LowCardinality strings 'x' and 'y'.
        let mut column = <dyn ColumnData>::from_type::<BoxColumnWrapper>(
            SqlType::LowCardinality(SqlType::String.into()),
            Tz::UTC,
            2,
        )
        .unwrap();
        column.push(Value::from("x"));
        column.push(Value::from("y"));
        let mut encoder = Encoder::new();
        column.save(&mut encoder, 0, 2);
        let low = load("LowCardinality(String)", &encoder.get_buffer(), 2);
        let column = gather(&*low, &picks, "LowCardinality(String)", Tz::UTC).unwrap();
        assert_eq!(texts(&column), ["y", "", "x", "y"]);
    }
}
