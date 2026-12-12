//! Rows made of the same driver-neutral values that queries bind.
use std::fmt;

use jiff::Timestamp;
use jiff::civil::{Date, DateTime, Time};
use uuid::Uuid;

use crate::db::{DatabaseError, Value};
use crate::numeric::Decimal;

/// An owned row. Names stay in result order, including duplicate names.
pub struct Row(Vec<(String, Value<'static>)>);

impl fmt::Debug for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Row").field(&self.column_names()).finish()
    }
}

macro_rules! decode {
    ($($method:ident: $type:ty, $pattern:pat => $value:expr;)*) => {$(
        pub(crate) fn $method(&self, index: usize) -> crate::Result<$type> {
            match self.cell(index)? {
                $pattern => Ok($value),
                _ => Err(mismatch(stringify!($type))),
            }
        }
    )*};
}

impl Row {
    /// Create a row from ordered column names and values. Name lookups use the
    /// first matching name. Use the position to distinguish duplicate columns.
    #[must_use]
    pub fn new<'a, N: Into<String>>(columns: impl IntoIterator<Item = (N, Value<'a>)>) -> Self {
        Self(
            columns
                .into_iter()
                .map(|(name, value)| (name.into(), value.into_owned()))
                .collect(),
        )
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn column_names(&self) -> Vec<&str> {
        self.0.iter().map(|(name, _)| name.as_str()).collect()
    }

    pub(crate) fn column_index(&self, name: &str) -> Result<usize, DatabaseError> {
        self.0
            .iter()
            .position(|(key, _)| key == name)
            .ok_or_else(|| DatabaseError::ColumnNotFound(name.to_owned()))
    }

    pub(crate) fn check_position(&self, index: usize) -> Result<usize, DatabaseError> {
        self.cell(index).map(|_| index)
    }

    fn cell(&self, index: usize) -> Result<&Value<'static>, DatabaseError> {
        self.0
            .get(index)
            .map(|(_, value)| value)
            .ok_or_else(|| DatabaseError::ColumnNotFound(index.to_string()))
    }

    pub(crate) fn is_null(&self, index: usize) -> Result<bool, DatabaseError> {
        self.cell(index).map(Value::is_null)
    }

    pub(crate) fn value(&self, index: usize) -> crate::Result<Value<'static>> {
        Ok(self.cell(index)?.clone())
    }

    decode! {
        decode_bool: bool, Value::Boolean(Some(v)) => *v;
        decode_f32: f32, Value::Real(Some(v)) => *v;
        decode_bytes: Vec<u8>, Value::Binary(Some(v)) => v.to_vec();
        decode_uuid: Uuid, Value::Uuid(Some(v)) => *v;
        decode_decimal: Decimal, Value::Decimal(Some(v)) => v.as_ref().clone();
        decode_date: Date, Value::Date(Some(v)) => *v;
        decode_time: Time, Value::Time(Some(v)) => *v;
        decode_datetime: DateTime, Value::DateTime(Some(v)) => *v;
        decode_timestamp: Timestamp, Value::Timestamp(Some(v)) => *v;
        decode_vector: Vec<f32>, Value::Vector(Some(v)) => v.to_vec();
    }

    pub(crate) fn decode_string(&self, index: usize) -> crate::Result<String> {
        match self.cell(index)? {
            Value::Text(Some(v)) => Ok(v.to_string()),
            Value::Ulid(Some(v)) => Ok(v.to_string()),
            _ => Err(mismatch("String")),
        }
    }

    pub(crate) fn decode_i64(&self, index: usize) -> crate::Result<i64> {
        match self.cell(index)? {
            Value::SmallInteger(Some(v)) => Ok(i64::from(*v)),
            Value::Integer(Some(v)) => Ok(i64::from(*v)),
            Value::BigInteger(Some(v)) => Ok(*v),
            Value::UnsignedInteger(Some(v)) => Ok(i64::try_from(*v)?),
            _ => Err(mismatch("i64")),
        }
    }

    pub(crate) fn decode_u64(&self, index: usize) -> crate::Result<u64> {
        match self.cell(index)? {
            Value::UnsignedInteger(Some(v)) => Ok(*v),
            _ => Ok(u64::try_from(self.decode_i64(index)?)?),
        }
    }

    pub(crate) fn decode_f64(&self, index: usize) -> crate::Result<f64> {
        match self.cell(index)? {
            Value::Real(Some(v)) => Ok(f64::from(*v)),
            Value::Double(Some(v)) => Ok(*v),
            _ => Err(mismatch("f64")),
        }
    }

    pub(crate) fn decode_json<T: serde::de::DeserializeOwned>(&self, index: usize) -> crate::Result<T> {
        match self.cell(index)? {
            value @ Value::Json(Some(_)) => Ok(serde_json::from_str(&value.to_json_string()?)?),
            Value::Text(Some(v)) => Ok(serde_json::from_str(v)?),
            _ => Err(mismatch("Json")),
        }
    }
}

fn mismatch(expected: &str) -> crate::Error {
    crate::error::fail(format!("the driver returned a value incompatible with {expected}"))
}
