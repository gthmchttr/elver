//! What a table looks like in SQL, and whether two of them are the same.

use crate::catalog::{Column, Relation, ROW};
use crate::types;
use crate::wire::Version;
use elver_sdk::protocol::{ColumnType as T, Schema, SchemaChange};
use elver_sdk::sql::{list, literal, quote};

/// Starts the comment of a table that took the place of another. What follows says of which load.
pub const LOADED: &str = "Loaded by Elver ";

/// Whether an insert never rounds, cuts or fills up a value of type `ty` for this column without
/// a warning.
pub fn is_exact(c: &Column, ty: &T) -> bool {
    let kind = &*c.kind;
    let unicode = c.charset.as_deref() == Some("utf8mb4");
    !c.generated
        && match ty {
            T::Bool => c.ty.starts_with("tinyint(1)"),
            T::Int16 | T::Int32 | T::Int64 => matches!(kind, "smallint" | "int" | "bigint"),
            T::Float32 => c.ty == "float",
            T::Float64 => c.ty == "double",
            T::Decimal { scale, .. } => {
                kind == "decimal" && c.scale.is_some_and(|s| s as i64 >= i64::from(*scale))
            }
            T::NumericText => types::is_widest(c),
            T::Text => unicode && (kind == "varchar" || kind.ends_with("text")),
            T::Binary => kind == "varbinary" || kind.ends_with("blob"),
            T::Date => kind == "date",
            T::Time => kind == "time" && c.fraction == Some(6),
            T::Timestamp { .. } => kind == "datetime" && c.fraction == Some(6),
            T::Uuid => kind == "uuid" || c.ty == "char(36)",
            T::Json => kind == "json" || kind == "longtext",
        }
}

/// `CREATE TABLE`, up to its last parenthesis and with what follows it.
///
/// Texts are the same only if all their bytes are. A table without a key gets one that nobody sees:
/// several lanes can only write at the same time if there is one, and so do servers copy it faster.
pub fn create(
    name: &str,
    schema: &Schema,
    key: &[String],
    version: Version,
    type_name: impl Fn(&T) -> String,
) -> String {
    let is_key = |name: &String| key.contains(name);
    let keys: Vec<_> = schema.fields.iter().filter(|f| is_key(&f.name)).map(|f| &f.ty).collect();
    let mut parts = vec![];
    for f in &schema.fields {
        let ty = match is_key(&f.name) {
            true => {
                let mut others = keys.clone();
                others.remove(others.iter().position(|t| **t == f.ty).unwrap_or(0));
                types::key_name(&f.ty, &others, version)
            }
            false => type_name(&f.ty),
        };
        let null = if f.nullable && !is_key(&f.name) { "NULL" } else { "NOT NULL" };
        parts.push(format!("{} {ty} {null}", quote(&f.name)));
    }
    if !key.is_empty() {
        parts.push(format!("PRIMARY KEY ({})", list(key)));
    } else if version.hides_columns() {
        parts.push(format!(
            "\"{ROW}\" BIGINT NOT NULL AUTO_INCREMENT INVISIBLE, PRIMARY KEY (\"{ROW}\")"
        ));
    }
    format!("CREATE TABLE {name} ({}) {}", parts.join(", "), options(version))
}

pub fn options(version: Version) -> String {
    format!("ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE={}", types::exact(version))
}

/// Where the definition that starts here ends: at a comma or line end that is in no text and no
/// parentheses.
fn end(sql: &str) -> usize {
    let (mut inside, mut depth) = (None, 0);
    for (i, b) in sql.bytes().enumerate() {
        match (inside, b) {
            // A doubled quote ends the text and starts it again.
            (Some(quote), b) if b == quote => inside = None,
            (Some(_), _) => {}
            (None, b'\'' | b'"' | b'`') => inside = Some(b),
            (None, b'(') => depth += 1,
            (None, b')') => depth -= 1,
            (None, b',' | b'\n') if depth == 0 => return i,
            _ => {}
        }
    }
    sql.len()
}

/// What `SHOW CREATE TABLE` says about a column, after its name.
fn definition<'a>(shown: &'a str, column: &str) -> Option<&'a str> {
    let start = format!("\n  {} ", quote(column));
    let rest = &shown[shown.find(&start)? + start.len()..];
    Some(&rest[..end(rest)])
}

/// What follows `ALTER TABLE` and its name. `None` if a column is not where it should be.
pub fn alterations(
    relation: &Relation,
    shown: &str,
    changes: &[SchemaChange],
    type_name: impl Fn(&T) -> String,
) -> Option<Vec<String>> {
    let mut steps: Vec<String> = vec![];
    // All that a column needs has to be said at once, and all that it is again.
    let mut columns: Vec<(&str, String)> = vec![];
    for change in changes {
        let name = match change {
            SchemaChange::AddColumn { field } => {
                let ty = type_name(&field.ty);
                steps.push(format!("ADD COLUMN {} {ty} NULL", quote(&field.name)));
                continue;
            }
            // Part of what a primary key means. A null in it fails later, and says so.
            SchemaChange::AllowNull { column } if relation.primary_key.contains(column) => continue,
            SchemaChange::Widen { column, .. } | SchemaChange::AllowNull { column } => column,
        };
        if !columns.iter().any(|(n, _)| n == name) {
            columns.push((name, definition(shown, name)?.to_string()));
        }
        let now = &mut columns.iter_mut().find(|(n, _)| n == name)?.1;
        if let SchemaChange::Widen { to, .. } = change {
            let old = &relation.columns.iter().find(|c| c.name == *name)?.ty;
            *now = format!("{}{}", type_name(to), now.strip_prefix(old.as_str())?);
        } else {
            *now = now.replacen(" NOT NULL", " NULL", 1);
        }
    }
    let modify = |(name, definition)| format!("MODIFY COLUMN {} {definition}", quote(name));
    steps.extend(columns.into_iter().map(modify));
    Some(steps)
}

/// What `SHOW CREATE TABLE` says without what differs between two tables that are the same.
pub fn normalized(shown: &str) -> Option<String> {
    let (_, body) = shown.split_once("(\n")?;
    let (columns, options) = body.rsplit_once("\n) ")?;
    let without = |options: &str, name: &str| {
        let Some(from) = options.find(name) else { return options.to_string() };
        let rest = &options[from + name.len()..];
        format!("{}{}", &options[..from], rest.split_once(' ').map_or("", |(_, rest)| rest))
    };
    let comment = format!("COMMENT={}", literal(LOADED).trim_end_matches('\''));
    let options = match options.split_once(&comment) {
        Some((before, after)) => format!("{before}{}", after.split_once('\'')?.1),
        None => options.into(),
    };
    Some(format!("{columns}\n) {}", without(&options, "AUTO_INCREMENT=").trim_end()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use elver_sdk::sql::Table;

    const SHOWN: &str = "CREATE TABLE \"t\" (
  \"a\" int NOT NULL DEFAULT '5' COMMENT 'NOT NULL, or, ''so''',
  \"b,\" decimal(10,2) DEFAULT NULL,
  PRIMARY KEY (\"a\")
) ENGINE=InnoDB AUTO_INCREMENT=7 DEFAULT CHARSET=utf8mb4 COMMENT='Loaded by Elver 12ab'";

    #[test]
    fn a_column_keeps_what_does_not_change() {
        assert_eq!(definition(SHOWN, "b,"), Some("decimal(10,2) DEFAULT NULL"));
        let column =
            |name: &str, ty: &str| Column { name: name.into(), ty: ty.into(), ..Column::default() };
        let relation = Relation {
            table: Table { namespace: None, name: "t".into() },
            is_view: false,
            comment: String::new(),
            has_snapshots: true,
            columns: vec![column("a", "int"), column("b,", "decimal(10,2)")],
            row: None,
            row_at: 0,
            primary_key: vec![],
            indexes: vec![],
            has_history: false,
            cascades: None,
            rows: None,
            bytes: None,
        };
        let changes = [
            SchemaChange::Widen { column: "a".into(), to: T::Int64 },
            SchemaChange::AllowNull { column: "a".into() },
        ];
        let steps = alterations(&relation, SHOWN, &changes, |_| "BIGINT".into()).unwrap();
        assert_eq!(
            steps,
            ["MODIFY COLUMN \"a\" BIGINT NULL DEFAULT '5' COMMENT 'NOT NULL, or, ''so'''"]
        );
        let missing = [SchemaChange::AllowNull { column: "c".into() }];
        assert!(alterations(&relation, SHOWN, &missing, |_| String::new()).is_none());
    }

    #[test]
    fn a_number_and_our_comment_make_no_difference() {
        let other = SHOWN.replace("\"t\"", "\"u\"").replace("=7", "=80");
        let other = other.replace(" COMMENT='Loaded by Elver 12ab'", "");
        assert_eq!(normalized(SHOWN), normalized(&other));
        assert_ne!(normalized(SHOWN), normalized(&other.replace("int", "bigint")));
        let foreign = SHOWN.replace("Loaded by", "Not");
        assert_ne!(normalized(SHOWN), normalized(&foreign));
    }
}
