//! The rows a source has to read, as SQL.

use crate::protocol::{Bound, ColumnType, CursorValue, Error, Result, Window};

/// What the values of a cursor column are compared as.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Cursor {
    Int,
    Decimal,
    Date,
    Timestamp { utc: bool },
    Text,
}

impl Cursor {
    /// `None` if a column of this type cannot be a cursor.
    pub fn of(ty: &ColumnType) -> Option<Self> {
        Some(match ty {
            ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => Self::Int,
            ColumnType::Decimal { .. } | ColumnType::NumericText => Self::Decimal,
            ColumnType::Date => Self::Date,
            ColumnType::Timestamp { utc } => Self::Timestamp { utc: *utc },
            ColumnType::Text => Self::Text,
            _ => return None,
        })
    }

    /// The error for a column that cannot be one. `ty` is its type in the database.
    pub fn refused(column: &str, ty: &str) -> Error {
        Error::config(format!(
            "column {column:?} of type {ty} cannot be a cursor; use a whole number, decimal, date, \
             timestamp or text column"
        ))
    }

    /// A value the database gave as text: a date as days since 1970, a timestamp as microseconds.
    pub fn value(self, text: String) -> Result<CursorValue> {
        let number = || {
            let bad = |_| Error::fatal("the database did not answer with a number for a cursor");
            text.parse::<i64>().map_err(bad)
        };
        Ok(match self {
            Self::Int => CursorValue::Int(number()?),
            Self::Date => CursorValue::Date(number()? as i32),
            Self::Timestamp { utc } => CursorValue::TimestampMicros { micros: number()?, utc },
            Self::Decimal => CursorValue::Decimal(text),
            Self::Text => CursorValue::Text(text),
        })
    }
}

/// The condition for the rows inside a window. `column` is the quoted cursor column, `compared` how
/// it is compared, usually the same. `value` is a bound as SQL, or `None` if it is of another type
/// than the column. It is called once for each bound, the lower first.
pub fn condition(
    window: &Window,
    column: &str,
    compared: &str,
    mut value: impl FnMut(&Bound) -> Result<Option<String>>,
) -> Result<String> {
    let mut range = vec![];
    for (bound, op) in [(&window.lower, ">"), (&window.upper, "<")] {
        let Some(bound) = bound else { continue };
        let Some(value) = value(bound)? else {
            let (cursor, value) = (&window.cursor, &bound.value);
            let why = format!("cursor {cursor:?} cannot be compared with {value:?}");
            return Err(Error::config(why));
        };
        let or_equal = if bound.inclusive { "=" } else { "" };
        range.push(format!("{compared} {op}{or_equal} {value}"));
    }
    let range = range.join(" AND ");
    Ok(match (range.is_empty(), window.include_nulls) {
        (true, true) => "1 = 1".into(),
        (true, false) => format!("{column} IS NOT NULL"),
        (false, false) => format!("({range})"),
        (false, true) => format!("(({range}) OR {column} IS NULL)"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_are_read_as_their_column_is_compared() {
        let value = |ty, text: &str| Cursor::of(&ty).unwrap().value(text.into());
        let utc = ColumnType::Timestamp { utc: true };
        assert_eq!(value(ColumnType::Int16, "7").unwrap(), CursorValue::Int(7));
        assert_eq!(value(ColumnType::Date, "-1").unwrap(), CursorValue::Date(-1));
        let micros = CursorValue::TimestampMicros { micros: 5, utc: true };
        assert_eq!(value(utc.clone(), "5").unwrap(), micros);
        let exact = CursorValue::Decimal("1.50".into());
        assert_eq!(value(ColumnType::NumericText, "1.50").unwrap(), exact);
        assert_eq!(value(ColumnType::Text, "x").unwrap(), CursorValue::Text("x".into()));
        value(utc, "infinity").unwrap_err();
        assert_eq!(Cursor::of(&ColumnType::Float64), None);
    }

    #[test]
    fn windows_become_conditions() {
        let bound = |v, inclusive| Some(Bound { value: CursorValue::Int(v), inclusive });
        let sql = |lower, upper, include_nulls| {
            let window = Window { cursor: "c".into(), lower, upper, include_nulls };
            condition(&window, "\"c\"", "f(\"c\")", |b| match b.value {
                CursorValue::Int(9) => Ok(None),
                CursorValue::Int(v) => Ok(Some(v.to_string())),
                _ => unreachable!(),
            })
        };
        assert_eq!(sql(None, None, true).unwrap(), "1 = 1");
        assert_eq!(sql(None, None, false).unwrap(), "\"c\" IS NOT NULL");
        let both = sql(bound(1, false), bound(2, true), false).unwrap();
        assert_eq!(both, "(f(\"c\") > 1 AND f(\"c\") <= 2)");
        let nulls = sql(bound(1, true), None, true).unwrap();
        assert_eq!(nulls, "((f(\"c\") >= 1) OR \"c\" IS NULL)");
        let e = sql(bound(9, true), None, true).unwrap_err();
        assert!(e.message.contains("cursor \"c\" cannot be compared"), "{e}");
    }
}
