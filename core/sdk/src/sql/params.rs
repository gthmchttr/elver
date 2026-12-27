//! `$1` and `$2`, for databases that write the parameters of a statement another way.

use crate::protocol::{Error, Result};

/// With `name` of each number, as `@P1` or `:1`.
pub fn named(sql: &str, name: impl Fn(usize) -> String) -> String {
    rewrite(sql, |n| Ok(name(n))).expect("nothing fails")
}

/// With `?`, and the values in the order in which it takes them: one that is used twice comes twice.
pub fn positional<'a>(sql: &str, params: &[&'a str]) -> Result<(String, Vec<&'a str>)> {
    let mut values = vec![];
    let sql = rewrite(sql, |n| {
        let missing = || Error::fatal(format!("a statement uses ${n} of {}", params.len()));
        values.push(*n.checked_sub(1).and_then(|i| params.get(i)).ok_or_else(missing)?);
        Ok("?".into())
    })?;
    Ok((sql, values))
}

/// Leaves alone what is in quotes or in a comment. A quote inside quotes is written twice, which
/// looks like two of them next to each other.
fn rewrite(sql: &str, mut param: impl FnMut(usize) -> Result<String>) -> Result<String> {
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(c) = rest.chars().next() {
        let after = &rest[c.len_utf8()..];
        let end = |found: Option<usize>, len: usize| found.map_or(rest.len(), |i| i + 1 + len);
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        // `a$1` is a name.
        let in_name = out.ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '$');
        let taken = match c {
            '\'' | '"' | '`' => end(after.find(c), 1),
            '-' if after.starts_with('-') => end(after.find('\n'), 1),
            '/' if after.starts_with('*') => end(after[1..].find("*/"), 3),
            '$' if digits > 0 && !in_name => {
                let number = after[..digits].parse();
                out += &param(number.map_err(|_| Error::fatal("no such parameter"))?)?;
                rest = &after[digits..];
                continue;
            }
            _ => c.len_utf8(),
        };
        out += &rest[..taken];
        rest = &rest[taken..];
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_parameters_are_rewritten() {
        let at = |sql: &str| named(sql, |n| format!("@P{n}"));
        assert_eq!(at("a = $1 AND b=$12 OR $1"), "a = @P1 AND b=@P12 OR @P1");
        for same in [
            "'$1' \"$1\" `$1`",
            "'it''s $1' \"\"\"$1\" ''",
            "'\"' '$1' 'ü$1ü'",
            "a$1 _$1 $a $",
            "/* it's $1 */ -- it's $1\n",
            "-- $1",
            "'$1",
            "/* $1",
        ] {
            assert_eq!(at(same), same);
        }
        assert_eq!(at("/* ' */$1-- '\n$2'$1'$3"), "/* ' */@P1-- '\n@P2'$1'@P3");
    }

    #[test]
    fn values_follow_the_order_of_their_marks() {
        let (sql, values) = positional("$2 = $1 OR $2 = '$1'", &["a", "b"]).unwrap();
        assert_eq!((&*sql, values), ("? = ? OR ? = '$1'", vec!["b", "a", "b"]));
        for bad in ["$3", "$0", "$99999999999999999999999"] {
            positional(bad, &["secret", "b"]).unwrap_err();
        }
    }
}
