//! Rows a source could not read, saved as rows of a stream of their own.

use crate::{ColumnType, Field, Schema};

/// Identifies a rejected row, so that one which is read again is not saved twice.
pub const ID: &str = "id";

/// The columns are the same for every source.
pub fn errors_schema() -> Schema {
    let field = |name, ty, nullable| Field::new(name, ty, nullable);
    Schema {
        fields: vec![
            field(ID, ColumnType::Text, false),
            field("run_id", ColumnType::Text, false),
            field("rejected_at", ColumnType::Timestamp { utc: true }, false),
            // The file or table.
            field("source", ColumnType::Text, true),
            // Of the line, or of the record or row where there are no lines.
            field("line", ColumnType::Int64, true),
            field("column_name", ColumnType::Text, true),
            field("reason", ColumnType::Text, false),
            // The row as it was.
            field("raw", ColumnType::Text, true),
            // What `raw` is: csv or json, with base64 after it if it is not text.
            field("format", ColumnType::Text, true),
            // What comes before the first row of its file.
            field("header", ColumnType::Text, true),
        ],
    }
}
