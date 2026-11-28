use std::{
    borrow::Cow,
    marker,
    net::{Ipv4Addr, Ipv6Addr},
    ops,
    sync::Arc,
};

use chrono_tz::Tz;

use crate::{
    binary::{protocol, ColumnReader, Encoder, ReadEx},
    errors::{DriverError, Error, FromSqlError, Result},
    types::{
        column::{
            column_data::ArcColumnData,
            decimal::{DecimalAdapter, NullableDecimalAdapter},
            enums::{Enum16Adapter, Enum8Adapter, NullableEnum16Adapter, NullableEnum8Adapter},
            fixed_string::{FixedStringAdapter, NullableFixedStringAdapter},
            ip::{IpColumnData, Ipv4, Ipv6},
            iter::Iterable,
            low_cardinality::LowCardinalityColumnData,
            simple_agg_func::SimpleAggregateFunctionColumnData,
            string::StringAdapter,
        },
        decimal::NoBits,
        SqlType, Value, ValueRef,
    },
};

use self::chunk::ChunkColumnData;
pub(crate) use self::{column_data::ColumnData, string_pool::StringPool};
pub use self::{concat::ConcatColumnData, numeric::VectorColumnData};

mod array;
pub(crate) mod binary_type;
pub(crate) mod binary_value;
pub(crate) mod chrono_datetime;
mod chunk;
mod column_data;
mod concat;
mod date;
pub(crate) mod datetime64;
mod decimal;
pub(crate) mod dynamic;
mod enums;
mod factory;
pub(crate) mod fixed_string;
mod gather;
mod ip;
pub mod iter;
pub(crate) mod json;
mod list;
mod low_cardinality;
mod map;
pub(crate) mod measure;
mod nullable;
mod numeric;
mod simple_agg_func;
mod sparse;
mod state_prefix;
mod string;
mod string_pool;
mod util;
pub(crate) mod variant;

/// Represents Clickhouse Column
pub struct Column<K: ColumnType> {
    pub(crate) name: String,
    pub(crate) data: ArcColumnData,
    pub(crate) _marker: marker::PhantomData<K>,
}

pub trait ColumnFrom {
    fn column_from<W: ColumnWrapper>(source: Self) -> W::Wrapper;
}

pub trait ColumnType: Send + Copy + Sync + 'static {}

#[derive(Copy, Clone, Default)]
pub struct Simple {
    _private: (),
}

#[derive(Copy, Clone, Default)]
pub struct Complex {
    _private: (),
}

impl ColumnType for Simple {}

impl ColumnType for Complex {}

impl<K: ColumnType> ColumnFrom for Column<K> {
    fn column_from<W: ColumnWrapper>(source: Self) -> W::Wrapper {
        W::wrap_arc(source.data)
    }
}

impl<L: ColumnType, R: ColumnType> PartialEq<Column<R>> for Column<L> {
    fn eq(&self, other: &Column<R>) -> bool {
        if self.len() != other.len() || self.sql_type() != other.sql_type() {
            return false;
        }

        for i in 0..self.len() {
            if self.at(i) != other.at(i) {
                return false;
            }
        }

        true
    }
}

impl<K: ColumnType> Clone for Column<K> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            data: self.data.clone(),
            _marker: marker::PhantomData,
        }
    }
}

impl Column<Simple> {
    pub(crate) fn concat<'a, I>(items: I) -> Column<Complex>
    where
        I: Iterator<Item = &'a Self>,
    {
        let items_vec: Vec<&Self> = items.collect();
        let chunks: Vec<_> = items_vec.iter().map(|column| column.data.clone()).collect();
        match items_vec.first() {
            None => unreachable!(),
            Some(first_column) => {
                let name: String = first_column.name().to_string();
                let data = ConcatColumnData::concat(chunks);
                Column {
                    name,
                    data: Arc::new(data),
                    _marker: marker::PhantomData,
                }
            }
        }
    }
}

impl<K: ColumnType> Column<K> {
    /// Returns an iterator over the column.
    ///
    /// ### Example
    ///
    /// ```rust
    /// # use std::env;
    /// # use clickhouse_rs::{errors::Error, Pool, errors::Result};
    /// # use futures_util::stream::StreamExt;
    /// # let mut rt = tokio::runtime::Runtime::new().unwrap();
    /// # let ret: Result<()> = rt.block_on(async {
    /// #     let database_url = "tcp://localhost:9000";
    /// #     let pool = Pool::new(database_url);
    /// #     let mut client = pool.get_handle().await?;
    ///       let mut stream = client
    ///             .query("SELECT number as n1, number as n2, number as n3 FROM numbers(1000)")
    ///             .stream_blocks();
    ///
    ///       let mut sum = 0;
    ///       while let Some(block) = stream.next().await {
    ///           let block = block?;
    ///
    ///           let c1 = block.get_column("n1")?.iter::<u64>()?;
    ///           let c2 = block.get_column("n2")?.iter::<u64>()?;
    ///           let c3 = block.get_column("n3")?.iter::<u64>()?;
    ///
    ///           for ((v1, v2), v3) in c1.zip(c2).zip(c3) {
    ///               sum = v1 + v2 + v3;
    ///           }
    ///       }
    ///
    ///       dbg!(sum);
    /// #     Ok(())
    /// # });
    /// # ret.unwrap()
    /// ```
    pub fn iter<'a, T: Iterable<'a, K>>(&'a self) -> Result<T::Iter> {
        <T as Iterable<'a, K>>::iter(self, self.sql_type())
    }
}

impl<K: ColumnType> Column<K> {
    pub(crate) fn read<R: ReadEx>(
        reader: &mut R,
        size: usize,
        tz: Tz,
        revision: u64,
    ) -> Result<Column<K>> {
        let name = reader.read_string()?;
        let type_name = reader.read_string()?;
        // Sparse columns come to clients of 54465 and later (other custom kinds
        // only to later revisions than this client's).
        let mut kinds = None;
        if revision >= protocol::DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION {
            let has_custom: u8 = reader.read_scalar()?;
            if has_custom != 0 {
                if revision < protocol::DBMS_MIN_REVISION_WITH_SPARSE_SERIALIZATION {
                    return Err(Error::Driver(DriverError::Deserialize(
                        format!("column `{name}` of {type_name} has a custom serialization").into(),
                    )));
                }
                kinds = Some(sparse::Kinds::read(reader, &type_name)?);
            }
        }
        // Strings come as their sizes, then their bytes, from 54492.
        let mut reader = ColumnReader::new(
            reader,
            revision >= protocol::DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION,
        );
        // A Dynamic names its types in the prefix; the data is read by the
        // type name that holds them.
        let resolved = if size > 0 {
            state_prefix::read_state_prefix(&mut reader, &type_name)?
        } else {
            Cow::Borrowed(type_name.as_str())
        };
        let type_name = &*resolved;
        // No rows are no bytes of data, sparse or not.
        let data = match &kinds {
            Some(kinds) if size > 0 => sparse::load(&mut reader, type_name, size, tz, kinds)?,
            _ => <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(
                &mut reader,
                type_name,
                size,
                tz,
            )?,
        };
        let column = Self {
            name,
            data,
            _marker: marker::PhantomData,
        };
        Ok(column)
    }

    #[inline(always)]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[inline(always)]
    pub fn sql_type(&self) -> SqlType {
        self.data.sql_type()
    }

    #[inline(always)]
    pub(crate) fn at(&self, index: usize) -> ValueRef {
        self.data.at(index)
    }

    pub(crate) fn write(&self, encoder: &mut Encoder, revision: u64) {
        let sql_type = self.data.sql_type();
        encoder.string(&self.name);
        encoder.string(sql_type.to_string().as_ref());
        if revision >= protocol::DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION {
            encoder.write(0_u8); // no custom serialization
        }
        let len = self.data.len();
        if len > 0 {
            let v1 = encoder.set_dynamic_v1(
                revision < protocol::DBMS_MIN_REVISION_WITH_V2_DYNAMIC_AND_JSON_SERIALIZATION,
            );
            self.data.save_prefix(encoder);
            encoder.set_dynamic_v1(v1);
        }
        let size_stream = encoder.set_string_size_stream(
            revision >= protocol::DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION,
        );
        self.data.save(encoder, 0, len);
        encoder.set_string_size_stream(size_stream);
    }

    #[inline(always)]
    pub(crate) fn len(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn slice(&self, range: ops::Range<usize>) -> Column<Complex> {
        let data = ChunkColumnData::new(self.data.clone(), range);
        Column {
            name: self.name.clone(),
            data: Arc::new(data),
            _marker: marker::PhantomData,
        }
    }

    pub(crate) fn cast_to(self, dst_type: SqlType) -> Result<Self> {
        let src_type = self.sql_type();

        if dst_type == src_type {
            return Ok(self);
        }

        match (dst_type.clone(), src_type.clone()) {
            (SqlType::LowCardinality(inner), src_type)
                if fits_low_cardinality(inner, &src_type, false) =>
            {
                let name = self.name().to_owned();
                let tz = self.data.get_timezone().unwrap_or(Tz::Zulu);
                let mut low_card_data = LowCardinalityColumnData::empty(inner, tz, self.len())?;
                for i in 0..self.len() {
                    low_card_data.push(self.at(i).into());
                }

                if inner.is_datetime() {
                    if let Some(casted_data) =
                        low_card_data.inner.cast_to(&low_card_data.inner, inner)
                    {
                        low_card_data.inner = casted_data;
                    }
                }

                Ok(Column {
                    name,
                    data: Arc::new(low_card_data),
                    _marker: marker::PhantomData,
                })
            }
            // For example Array(String) into Array(LowCardinality(String)): the
            // elements are pushed one by one into a column of the target type.
            (SqlType::Array(SqlType::LowCardinality(dictionary)), SqlType::Array(src_inner))
                if fits_low_cardinality(dictionary, src_inner, true) =>
            {
                let name = self.name().to_owned();
                let tz = self.data.get_timezone().unwrap_or(Tz::Zulu);
                let mut data =
                    <dyn ColumnData>::from_type::<BoxColumnWrapper>(dst_type, tz, self.len())?;
                for i in 0..self.len() {
                    data.push(self.at(i).into());
                }
                Ok(Column {
                    name,
                    data: Arc::from(data),
                    _marker: marker::PhantomData,
                })
            }
            // JSON texts into a JSON column, which the server parses.
            (SqlType::Json(name), SqlType::String) => {
                let column_name = self.name().to_owned();
                let data = json::JsonTextColumnData::from_column(&*self.data, name)?;
                Ok(Column {
                    name: column_name,
                    data: Arc::new(data),
                    _marker: marker::PhantomData,
                })
            }
            // A JSON of another type as it is: the server converts it.
            (SqlType::Json(_), SqlType::Json(_)) => Ok(self),
            // A column of one type (or a Nullable of one), a Variant, or a
            // Dynamic of another limit into a Dynamic: the types of its rows
            // are the Dynamic's.
            (SqlType::Dynamic(limit), src_type)
                if dynamic::takes(&src_type)
                    || matches!(src_type, SqlType::Variant(_) | SqlType::Dynamic(_)) =>
            {
                let name = self.name().to_owned();
                let tz = self.data.get_timezone().unwrap_or(Tz::Zulu);
                let data = dynamic::cast_to_dynamic(&self.data, limit, tz)?;
                Ok(Column {
                    name,
                    data,
                    _marker: marker::PhantomData,
                })
            }
            // A Variant into one with more alternatives: its rows as they are.
            (SqlType::Variant(types), SqlType::Variant(_))
                if variant::extends(&types, &src_type) =>
            {
                let name = self.name().to_owned();
                let data = variant::cast_variant(&self.data, &types, Tz::Zulu)?;
                Ok(Column {
                    name,
                    data,
                    _marker: marker::PhantomData,
                })
            }
            // A column of one of the alternatives, or a Nullable of one, into a
            // Variant: each row goes into its alternative, NULL stays NULL.
            (SqlType::Variant(types), src_type) if variant::takes(&types, &src_type) => {
                let name = self.name().to_owned();
                let tz = self.data.get_timezone().unwrap_or(Tz::Zulu);
                let data = variant::cast_to_variant(&self.data, &types, tz)?;
                Ok(Column {
                    name,
                    data,
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::FixedString(str_len), SqlType::String) => {
                let name = self.name().to_owned();
                let adapter = FixedStringAdapter {
                    column: self,
                    str_len,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (
                SqlType::Nullable(SqlType::FixedString(str_len)),
                SqlType::Nullable(SqlType::String),
            ) => {
                let name = self.name().to_owned();
                let adapter = NullableFixedStringAdapter {
                    column: self,
                    str_len: *str_len,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::String, SqlType::Array(SqlType::UInt8)) => {
                let name = self.name().to_owned();
                let adapter = StringAdapter { column: self };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::FixedString(n), SqlType::Array(SqlType::UInt8)) => {
                let string_column = self.cast_to(SqlType::String)?;
                string_column.cast_to(SqlType::FixedString(n))
            }
            (SqlType::Decimal(dst_p, dst_s), SqlType::Decimal(_, _)) => {
                let name = self.name().to_owned();
                let nobits = NoBits::from_precision(dst_p).unwrap();
                let adapter = DecimalAdapter {
                    column: self,
                    precision: dst_p,
                    scale: dst_s,
                    nobits,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::Enum8(enum_values), SqlType::Enum8(_)) => {
                let name = self.name().to_owned();
                let adapter = Enum8Adapter {
                    column: self,
                    enum_values,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::Enum16(enum_values), SqlType::Enum16(_)) => {
                let name = self.name().to_owned();
                let adapter = Enum16Adapter {
                    column: self,
                    enum_values,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (
                SqlType::Nullable(SqlType::Enum8(enum_values)),
                SqlType::Nullable(SqlType::Enum8(_)),
            ) => {
                let name = self.name().to_owned();
                let enum_values = enum_values.clone();
                let adapter = NullableEnum8Adapter {
                    column: self,
                    enum_values,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (
                SqlType::Nullable(SqlType::Enum16(enum_values)),
                SqlType::Nullable(SqlType::Enum16(_)),
            ) => {
                let name = self.name().to_owned();
                let enum_values = enum_values.clone();
                let adapter = NullableEnum16Adapter {
                    column: self,
                    enum_values,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (
                SqlType::Nullable(SqlType::Decimal(dst_p, dst_s)),
                SqlType::Nullable(SqlType::Decimal(_, _)),
            ) => {
                let name = self.name().to_owned();
                let nobits = NoBits::from_precision(*dst_p).unwrap();
                let adapter = NullableDecimalAdapter {
                    column: self,
                    precision: *dst_p,
                    scale: *dst_s,
                    nobits,
                };
                Ok(Column {
                    name,
                    data: Arc::new(adapter),
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::Ipv4, SqlType::String) => {
                let name = self.name().to_owned();

                let n = self.len();
                let mut inner = Vec::with_capacity(n);
                for i in 0..n {
                    let source = self.at(i).as_str().unwrap();
                    let ip: Ipv4Addr = source.parse().unwrap();
                    let mut buffer = [0_u8; 4];
                    buffer.copy_from_slice(&ip.octets());
                    buffer.reverse();
                    inner.extend(&buffer);
                }

                let data = Arc::new(IpColumnData::<Ipv4> {
                    inner,
                    phantom: marker::PhantomData,
                });

                Ok(Column {
                    name,
                    data,
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::Ipv6, SqlType::String) => {
                let name = self.name().to_owned();

                let n = self.len();
                let mut inner = Vec::with_capacity(n);
                for i in 0..n {
                    let source = self.at(i).as_str().unwrap();
                    let ip: Ipv6Addr = source.parse().unwrap();
                    inner.extend(&ip.octets());
                }

                let data = Arc::new(IpColumnData::<Ipv6> {
                    inner,
                    phantom: marker::PhantomData,
                });

                Ok(Column {
                    name,
                    data,
                    _marker: marker::PhantomData,
                })
            }
            (SqlType::SimpleAggregateFunction(func, nested), _) => {
                let inner_column = self.cast_to(nested.clone())?;
                Ok(Column {
                    name: inner_column.name,
                    data: Arc::new(SimpleAggregateFunctionColumnData {
                        inner: inner_column.data,
                        func,
                    }),
                    _marker: marker::PhantomData,
                })
            }
            _ => {
                if let Some(data) = self.data.cast_to(&self.data, &dst_type) {
                    let name = self.name().to_owned();
                    Ok(Column {
                        name,
                        data,
                        _marker: marker::PhantomData,
                    })
                } else {
                    Err(Error::FromSql(FromSqlError::InvalidType {
                        src: src_type.to_string(),
                        dst: dst_type.to_string(),
                    }))
                }
            }
        }
    }

    pub(crate) fn push(&mut self, value: Value) {
        loop {
            match Arc::get_mut(&mut self.data) {
                None => {
                    self.data = Arc::from(self.data.clone_instance());
                }
                Some(data) => {
                    data.push(value);
                    break;
                }
            }
        }
    }

    pub(crate) unsafe fn get_internal(
        &self,
        pointers: &[*mut *const u8],
        level: u8,
        props: u32,
    ) -> Result<()> {
        self.data.get_internal(pointers, level, props)
    }

    pub(crate) unsafe fn get_internals<D>(
        &self,
        data: &mut D,
        level: u8,
        props: u32,
    ) -> Result<()> {
        self.data
            .get_internals(data as *mut D as *mut (), level, props)
    }
}

/// Whether values of type `src` can go into a `LowCardinality` column whose
/// dictionary type is `dictionary` (`T` or `Nullable(T)`). NULLs need a
/// nullable dictionary, and the dictionary needs a type it can index by value.
/// `DateTime` dictionaries are converted to their wire form only for a
/// top-level, non-nullable column, so they are refused elsewhere.
fn fits_low_cardinality(dictionary: &SqlType, src: &SqlType, nested: bool) -> bool {
    let (dictionary, src, nullable): (&SqlType, &SqlType, bool) = match (dictionary, src) {
        (SqlType::Nullable(dictionary), SqlType::Nullable(src)) => (dictionary, src, true),
        (SqlType::Nullable(dictionary), src) => (dictionary, src, true),
        (_, SqlType::Nullable(_)) => return false,
        (dictionary, src) => (dictionary, src, false),
    };
    if dictionary.is_datetime() && (nullable || nested) {
        return false;
    }
    dictionary.is_inner_low_cardinality()
        && (dictionary == src
            || matches!(
                (dictionary, src),
                (SqlType::DateTime(_), SqlType::DateTime(_))
                    | (SqlType::FixedString(_), SqlType::String)
            ))
}

pub(crate) fn new_column<K: ColumnType>(
    name: &str,
    data: Arc<(dyn ColumnData + Sync + Send + 'static)>,
) -> Column<K> {
    Column {
        name: name.to_string(),
        data,
        _marker: marker::PhantomData,
    }
}

pub trait ColumnWrapper {
    type Wrapper;
    fn wrap<T: ColumnData + Send + Sync + 'static>(column: T) -> Self::Wrapper;

    fn wrap_arc(data: ArcColumnData) -> Self::Wrapper;
}

pub(crate) struct ArcColumnWrapper {
    _private: (),
}

impl ColumnWrapper for ArcColumnWrapper {
    type Wrapper = Arc<dyn ColumnData + Send + Sync>;

    fn wrap<T: ColumnData + Send + Sync + 'static>(column: T) -> Self::Wrapper {
        Arc::new(column)
    }

    fn wrap_arc(data: ArcColumnData) -> Self::Wrapper {
        data
    }
}

pub(crate) struct BoxColumnWrapper {
    _private: (),
}

impl ColumnWrapper for BoxColumnWrapper {
    type Wrapper = Box<dyn ColumnData + Send + Sync>;

    fn wrap<T: ColumnData + Send + Sync + 'static>(column: T) -> Self::Wrapper {
        Box::new(column)
    }

    fn wrap_arc(_: ArcColumnData) -> Self::Wrapper {
        unimplemented!()
    }
}
