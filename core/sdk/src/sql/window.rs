//! The rows a source has to read, as SQL.

use crate::protocol::{Bound, Error, Result, Window};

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
    use crate::protocol::CursorValue;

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
