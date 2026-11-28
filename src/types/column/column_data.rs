use chrono_tz::Tz;
use std::sync::Arc;

use crate::{
    binary::Encoder,
    errors::{Error, FromSqlError, Result},
    types::{column::list::List, SqlType, Value, ValueRef},
};

pub(crate) type ArcColumnData = Arc<dyn ColumnData + Send + Sync>;

pub(crate) type BoxColumnData = Box<dyn ColumnData + Send + Sync>;

pub trait LowCardinalityAccessor {
    fn get_string(&self, _index: usize) -> &[u8] {
        unimplemented!()
    }
}

pub trait ColumnData {
    fn sql_type(&self) -> SqlType;
    fn save(&self, encoder: &mut Encoder, start: usize, end: usize);
    fn len(&self) -> usize;
    fn push(&mut self, value: Value);
    fn at(&self, index: usize) -> ValueRef;

    fn clone_instance(&self) -> BoxColumnData;

    /// Writes the state prefixes of the column, before its data. Most columns
    /// have them by their type; a Dynamic one names its types there, and the
    /// columns that hold others ask them.
    fn save_prefix(&self, encoder: &mut Encoder) {
        super::state_prefix::write_state_prefix(encoder, &self.sql_type());
    }

    unsafe fn get_internal(
        &self,
        _pointers: &[*mut *const u8],
        _level: u8,
        _props: u32,
    ) -> Result<()> {
        Err(Error::FromSql(FromSqlError::UnsupportedOperation))
    }

    unsafe fn get_internals(&self, _data: *mut (), _level: u8, _props: u32) -> Result<()> {
        Err(Error::FromSql(FromSqlError::UnsupportedOperation))
    }

    fn cast_to(&self, _this: &ArcColumnData, _target: &SqlType) -> Option<ArcColumnData> {
        None
    }

    fn get_timezone(&self) -> Option<Tz>;

    fn get_low_cardinality_accessor(&self) -> Option<&dyn LowCardinalityAccessor> {
        None
    }

    /// The null map (1 for NULL) and the inner column of a nullable column.
    fn nullable_parts(&self) -> Option<(&[u8], &ArcColumnData)> {
        None
    }

    /// The offsets (where each row ends) and the elements of an array column.
    fn array_parts(&self) -> Option<(&List<u64>, &ArcColumnData)> {
        None
    }

    /// The offsets, the keys and the values of a map column.
    fn map_parts(&self) -> Option<(&List<u64>, &ArcColumnData, &ArcColumnData)> {
        None
    }

    /// The values of a SimpleAggregateFunction column.
    fn simple_aggregate_inner(&self) -> Option<&ArcColumnData> {
        None
    }

    /// The typed and the dynamic paths of a JSON column, each in the order
    /// of the paths.
    #[allow(clippy::type_complexity)]
    fn json_parts(&self) -> Option<(&[(String, ArcColumnData)], &[(String, ArcColumnData)])> {
        None
    }

    /// A Dynamic column as one of another limit of types.
    fn with_dynamic_limit(&self, _limit: Option<usize>) -> Option<ArcColumnData> {
        None
    }

    /// The discriminators, the row of each row in its alternative and the
    /// alternatives of a Variant column.
    fn variant_parts(&self) -> Option<(&[u8], &[usize], &[ArcColumnData])> {
        None
    }
}

pub(crate) trait ColumnDataExt {
    fn append<T: Into<Value>>(&mut self, value: T);
}

impl<C: ColumnData> ColumnDataExt for C {
    fn append<T: Into<Value>>(&mut self, value: T) {
        self.push(value.into());
    }
}
