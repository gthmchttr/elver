//! What connectors for Avro share: its types as columns, and rows read straight into values.

pub mod convert;
pub mod decode;

pub use apache_avro::Schema;
use convert::Cell;
use elver_sdk::rows::Column;
use elver_sdk::Error;

/// An error of the Avro library where no file of the user's is at fault.
pub fn failed(e: apache_avro::Error) -> Error {
    Error::fatal(e.to_string())
}

/// The cell must be of the column's type.
pub fn append(column: &mut Column, cell: &Cell<'_>) {
    if matches!(cell, Cell::Null) {
        column.append_null();
        return;
    }
    match (column, cell) {
        (Column::Bool(b), Cell::Bool(v)) => b.append_value(*v),
        (Column::Int16(b), Cell::Int32(v)) => b.append_value(*v as i16),
        (Column::Int32(b), Cell::Int32(v)) => b.append_value(*v),
        (Column::Int64(b), Cell::Int64(v)) => b.append_value(*v),
        (Column::Int64(b), Cell::Int32(v)) => b.append_value(i64::from(*v)),
        (Column::Float32(b), Cell::Float32(v)) => b.append_value(*v),
        (Column::Float64(b), Cell::Float64(v)) => b.append_value(*v),
        (Column::Float64(b), Cell::Float32(v)) => b.append_value(f64::from(*v)),
        (Column::Decimal(b), Cell::Decimal(v)) => b.append_value(*v),
        (Column::Text(b), Cell::Text(v)) => b.append_value(v),
        (Column::Binary(b), Cell::Binary(v)) => b.append_value(v.as_ref()),
        (Column::Date(b), Cell::Date(v)) => b.append_value(*v),
        (Column::Time(b), Cell::Time(v)) => b.append_value(*v),
        (Column::Timestamp(b), Cell::Timestamp(v)) => b.append_value(*v),
        (Column::Uuid(b), Cell::Uuid(v)) => {
            let _ = b.append_value(v);
        }
        // The lane and the cell come from the same column, so this cannot happen; a null is
        // refused by the required check or noticed as a missing value, never silently wrong
        // data of another type.
        (column, _) => column.append_null(),
    }
}

/// A value of the column's type, for a row that is about to be refused.
pub fn placeholder(column: &mut Column) {
    match column {
        Column::Bool(b) => b.append_value(false),
        Column::Int16(b) => b.append_value(0),
        Column::Int32(b) => b.append_value(0),
        Column::Int64(b) => b.append_value(0),
        Column::Float32(b) => b.append_value(0.0),
        Column::Float64(b) => b.append_value(0.0),
        Column::Decimal(b) => b.append_value(0),
        Column::Text(b) => b.append_value(""),
        Column::Binary(b) => b.append_value([] as [u8; 0]),
        Column::Date(b) => b.append_value(0),
        Column::Time(b) => b.append_value(0),
        Column::Timestamp(b) => b.append_value(0),
        Column::Uuid(b) => {
            let _ = b.append_value([0; 16]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use elver_sdk::arrow::array::Array;
    use elver_sdk::arrow::datatypes::DataType;

    #[test]
    fn appending_every_type() {
        let types = [
            DataType::Boolean,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal128(9, 2),
            DataType::Utf8,
            DataType::Binary,
            DataType::Date32,
            DataType::Time64(elver_sdk::arrow::datatypes::TimeUnit::Microsecond),
            DataType::Timestamp(elver_sdk::arrow::datatypes::TimeUnit::Microsecond, None),
            DataType::FixedSizeBinary(16),
        ];
        for ty in &types {
            let mut column = Column::of(ty);
            placeholder(&mut column);
            append(&mut column, &Cell::Null);
            assert_eq!(column.finish().len(), 2);
        }
    }

    #[test]
    fn library_errors_are_fatal() {
        let e = apache_avro::Schema::parse_str("nope").unwrap_err();
        assert_eq!(failed(e).class, elver_sdk::ErrorClass::Fatal);
    }
}
