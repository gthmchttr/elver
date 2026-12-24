//! Just enough of `CREATE TABLE` to change a column's type and leave everything else as written.
//! SQLite cannot alter a type, so the table is built anew from its own statement.

use elver_sdk::sql::quote;

/// Where a token starts and ends. Comments and space are left out; a quoted name or string is one.
fn tokens(sql: &str) -> Vec<(usize, usize)> {
    let b = sql.as_bytes();
    let mut out = vec![];
    let mut i = 0;
    let until =
        |from: usize, end: &str| sql[from..].find(end).map_or(b.len(), |at| from + at + end.len());
    while i < b.len() {
        let start = i;
        let rest = &b[i..];
        if rest.starts_with(b"--") {
            i = until(i, "\n");
        } else if rest.starts_with(b"/*") {
            i = until(i + 2, "*/");
        } else if b[i].is_ascii_whitespace() {
            i += 1;
        } else {
            match b[i] {
                // A doubled quote reads as two tokens side by side, which changes nothing here.
                b'\'' => i = until(i + 1, "'"),
                b'"' => i = until(i + 1, "\""),
                b'`' => i = until(i + 1, "`"),
                b'[' => i = until(i + 1, "]"),
                c if c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80 => {
                    while i < b.len()
                        && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] >= 0x80)
                    {
                        i += 1;
                    }
                }
                _ => i += 1,
            }
            // Join the halves of a doubled quote again.
            if let Some(last) = out.last_mut() {
                let (s, e): &mut (usize, usize) = last;
                if *e == start && matches!(b[start], b'\'' | b'"' | b'`') && b[*s] == b[start] {
                    *e = i;
                    continue;
                }
            }
            out.push((start, i));
        }
    }
    out
}

fn unquoted(token: &str) -> String {
    let inner = |q: char| token.strip_prefix(q)?.strip_suffix(q);
    if let Some(name) = inner('"') {
        name.replace("\"\"", "\"")
    } else if let Some(name) = inner('`') {
        name.replace("``", "`")
    } else if let Some(name) = inner('\'') {
        name.replace("''", "'")
    } else {
        token.strip_prefix('[').and_then(|t| t.strip_suffix(']')).unwrap_or(token).into()
    }
}

/// The statement with another type for one column. `None` if the column is not found.
pub fn retype(sql: &str, column: &str, ty: &str) -> Option<String> {
    const CONSTRAINTS: [&str; 11] = [
        "constraint",
        "primary",
        "not",
        "null",
        "unique",
        "check",
        "default",
        "collate",
        "references",
        "generated",
        "as",
    ];
    let all = tokens(sql);
    let text = |i: usize| all.get(i).map_or("", |&(s, e)| &sql[s..e]);
    let mut i = (0..all.len()).find(|&i| text(i) == "(")? + 1;
    loop {
        if unquoted(text(i)).eq_ignore_ascii_case(column) {
            break;
        }
        // To the comma that ends this definition.
        let mut depth = 0;
        loop {
            match text(i) {
                "(" => depth += 1,
                ")" if depth == 0 => return None,
                ")" => depth -= 1,
                "," if depth == 0 => break,
                "" => return None,
                _ => {}
            }
            i += 1;
        }
        i += 1;
    }
    let name_end = all[i].1;
    let mut j = i + 1;
    let ends = |t: &str| {
        matches!(t, "," | ")" | "" | "(") || CONSTRAINTS.iter().any(|c| t.eq_ignore_ascii_case(c))
    };
    while !ends(text(j)) {
        j += 1;
    }
    if j > i + 1 && text(j) == "(" {
        while !matches!(text(j), ")" | "") {
            j += 1;
        }
        j += 1;
    }
    let (from, to) = match j > i + 1 {
        true => (all[i + 1].0, all[j - 1].1),
        false => (name_end, name_end),
    };
    let space = if from == name_end { " " } else { "" };
    Some(format!("{}{space}{ty}{}", &sql[..from], &sql[to..]))
}

/// The statement for a table of another name.
pub fn renamed(sql: &str, name: &str) -> Option<String> {
    let all = tokens(sql);
    let text = |i: usize| all.get(i).map_or("", |&(s, e)| &sql[s..e]);
    let open = (0..all.len()).find(|&i| text(i) == "(")?;
    let &(from, to) = all.get(open.checked_sub(1)?)?;
    Some(format!("{}{}{}", &sql[..from], quote(name), &sql[to..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_type_of_the_named_column_changes() {
        let sql = "CREATE TABLE \"t(\" (\n id INT4 PRIMARY KEY, -- the id, (really)\n \
                   [a,b] decimal(10, 2) NOT NULL DEFAULT (1 + (2)), c, \
                   \"d\"\"e\" /* ) */ TEXT CHECK (\"d\"\"e\" <> ','), UNIQUE (id, c))";
        let with = |column, ty| retype(sql, column, ty).unwrap();
        assert_eq!(with("ID", "INTEGER"), sql.replace("INT4", "INTEGER"));
        assert_eq!(with("a,b", "X(3,4)"), sql.replace("decimal(10, 2)", "X(3,4)"));
        assert_eq!(with("c", "TEXT"), sql.replace(" c,", " c TEXT,"));
        assert_eq!(with("d\"e", "BLOB"), sql.replace("TEXT CHECK", "BLOB CHECK"));
        assert_eq!(retype(sql, "nothing", "TEXT"), None);
        assert!(renamed(sql, "new").unwrap().starts_with("CREATE TABLE \"new\" (\n id"));
    }
}
