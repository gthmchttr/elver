//! Which Postgres type is which Elver type, in both directions.

use elver_sdk::protocol::ColumnType as T;
use elver_sdk::sql::quote;

/// How the value of a column arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    /// In the binary form of its own type.
    Plain,
    /// `jsonb`: JSON text after a version byte.
    Jsonb,
    /// Turned into text or a number by the server.
    Converted,
    /// An array turned into JSON by the server, unless its indexes do not start at one.
    Array,
}

/// A column's type, with domains taken off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgType {
    pub oid: u32,
    pub typmod: i32,
    /// As in `CREATE TABLE`, for example `character varying(10)`.
    pub name: String,
    /// `a` array, `c` row, otherwise as in `pg_type.typtype`.
    pub kind: char,
    /// Casting to text gives something else than printing, as for `inet`.
    pub own_text: bool,
}

pub const TEXT: u32 = 25;
pub const VARCHAR: u32 = 1043;
pub const BPCHAR: u32 = 1042;
pub const NUMERIC: u32 = 1700;
const MONEY: u32 = 790;
const OID: u32 = 26;
const JSON: u32 = 114;
const JSONB: u32 = 3802;

/// The most digits an Arrow decimal has.
const DIGITS: i32 = 38;

fn decimal(typmod: i32) -> T {
    if typmod < 4 {
        return T::NumericText;
    }
    let precision = ((typmod - 4) >> 16) & 0xffff;
    let scale = (((typmod - 4) & 0x7ff) ^ 1024) - 1024;
    // Postgres allows numeric(3,-2), up to 99900, and numeric(2,4), up to 0.0099.
    let (precision, scale) = (precision.max(scale) - scale.min(0), scale.max(0));
    match precision <= DIGITS {
        true => T::Decimal { precision: precision as u8, scale: scale as i8 },
        false => T::NumericText,
    }
}

impl PgType {
    /// What the type is to Elver, and how to read it.
    pub fn read(&self) -> (T, Shape) {
        use Shape::*;
        match (self.kind, self.oid) {
            ('a', _) => (T::Json, Array),
            // Also the nameless rows of a view.
            ('c', _) | (_, 2249) => (T::Json, Converted),
            // Read as its label.
            ('e', _) => (T::Text, Plain),
            (_, 16) => (T::Bool, Plain),
            (_, 21) => (T::Int16, Plain),
            (_, 23) => (T::Int32, Plain),
            (_, 20) => (T::Int64, Plain),
            (_, OID) => (T::Int64, Converted),
            (_, 700) => (T::Float32, Plain),
            (_, 701) => (T::Float64, Plain),
            (_, NUMERIC) => (decimal(self.typmod), Plain),
            // Its text depends on the server's language, its number does not.
            (_, MONEY) => (T::NumericText, Converted),
            // 19 is `name`.
            (_, TEXT | VARCHAR | BPCHAR | 19) => (T::Text, Plain),
            (_, 17) => (T::Binary, Plain),
            (_, 1082) => (T::Date, Plain),
            (_, 1083) => (T::Time, Plain),
            (_, 1114) => (T::Timestamp { utc: false }, Plain),
            (_, 1184) => (T::Timestamp { utc: true }, Plain),
            (_, 2950) => (T::Uuid, Plain),
            (_, JSON) => (T::Json, Plain),
            (_, JSONB) => (T::Json, Jsonb),
            // Intervals, networks, ranges, bits, geometry, search vectors, extensions and so on.
            // Every type has a text form that holds all of the value.
            _ => (T::Text, Converted),
        }
    }

    /// Does a printed value, which is what the log holds, need the server to become what
    /// [`select`](Self::select) reads?
    pub fn needs_server(&self) -> bool {
        match self.read().1 {
            Shape::Plain | Shape::Jsonb => false,
            Shape::Array => true,
            Shape::Converted => {
                self.kind == 'c' || self.oid == 2249 || self.oid == MONEY || self.own_text
            }
        }
    }

    /// Reads `value`, an expression of this type, in the shape announced.
    pub fn select(&self, value: &str) -> String {
        let (_, shape) = self.read();
        match (shape, self.oid) {
            (Shape::Plain | Shape::Jsonb, _) => value.into(),
            // JSON has no place for indexes that do not start at one, so such an array is shown as
            // it is: "[0:1]={...}" is not JSON, and the row is rejected.
            (Shape::Array, _) => format!(
                "CASE WHEN array_lower({value}, 1) <> 1 OR (array_ndims({value}) > 1 \
                 AND array_dims({value}) ~ '\\[(?!1:)') THEN {value}::text \
                 ELSE to_json({value})::text END"
            ),
            (_, OID) => format!("{value}::int8"),
            (_, MONEY) => format!("{value}::numeric"),
            _ if self.kind == 'c' || self.oid == 2249 => format!("to_json({value})::text"),
            _ => format!("{value}::text"),
        }
    }
}

/// The type of a column that Elver creates, exactly as Postgres writes it back.
pub fn name(ty: &T, jsonb: bool) -> String {
    match ty {
        T::Bool => "boolean",
        T::Int16 => "smallint",
        T::Int32 => "integer",
        T::Int64 => "bigint",
        T::Float32 => "real",
        T::Float64 => "double precision",
        T::Decimal { precision, scale } => return format!("numeric({precision},{scale})"),
        T::NumericText => "numeric",
        T::Text => "text",
        T::Binary => "bytea",
        T::Date => "date",
        T::Time => "time without time zone",
        T::Timestamp { utc: false } => "timestamp without time zone",
        T::Timestamp { utc: true } => "timestamp with time zone",
        T::Uuid => "uuid",
        T::Json if jsonb => "jsonb",
        T::Json => "json",
    }
    .into()
}

pub fn column_list<'a>(names: impl IntoIterator<Item = &'a str>) -> String {
    names.into_iter().map(quote).collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_modifiers() {
        // As in the server: ((precision << 16) | (scale & 0x7ff)) + 4.
        let ty = |precision: i32, scale: i32| decimal(((precision << 16) | (scale & 0x7ff)) + 4);
        assert_eq!(ty(38, 9), T::Decimal { precision: 38, scale: 9 });
        assert_eq!(ty(39, 0), T::NumericText);
        assert_eq!(ty(3, -2), T::Decimal { precision: 5, scale: 0 });
        assert_eq!(ty(2, 4), T::Decimal { precision: 4, scale: 4 });
        assert_eq!(ty(1000, -1000), T::NumericText);
        assert_eq!(decimal(-1), T::NumericText);
    }
}
