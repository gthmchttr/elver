//! The whole conformance suite, with the server prepared and read by another client.

mod support;

use elver_sdk::protocol::{ColumnType as T, Error, Field, Result, Role};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::text;
use mysql::prelude::Queryable;
use mysql::Conn;
use serde_json::{json, Value};
use std::path::Path;
use std::process::Command;
use support::{exact, is_maria, quote, rows, Database, PROGRAM};

const DAY: i64 = 86_400_000_000;
/// The years 1000 to 9999, in days since 1970.
const DAYS: std::ops::Range<i64> = -354_285..2_932_897;

fn failed(e: mysql::Error) -> Error {
    Error::fatal(e.to_string())
}

struct System(Value);

impl Harness for System {
    fn command(&self) -> Command {
        Command::new(PROGRAM)
    }
    fn sandbox(&self, _: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Sandboxed(Database::new(), self.0.clone())))
    }
    fn cannot_hold(&self, _: Role, ty: &T, value: &Cell) -> Option<String> {
        let years = || Some("MySQL has the years 1000 to 9999".into());
        match (ty, value) {
            (_, Cell::Float(bits)) if !f64::from_bits(*bits).is_finite() => {
                Some("MySQL has no NaN and no infinity".into())
            }
            (T::Date, Cell::Int(days)) if !DAYS.contains(days) => years(),
            (T::Timestamp { .. }, Cell::Int(v)) if !DAYS.contains(&v.div_euclid(DAY)) => years(),
            (T::NumericText, Cell::Text(v)) if !fits(v) => {
                Some("MySQL has 35 digits before the point and 30 after it".into())
            }
            _ => None,
        }
    }
}

fn fits(number: &str) -> bool {
    let digits = number.trim_start_matches('-');
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    digits.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && whole.len() <= 35
        && fraction.len() <= 30
}

/// What the column of each type is called.
fn name(ty: &T, is_key: bool) -> String {
    match ty {
        T::Bool => "tinyint(1)",
        T::Int16 => "smallint",
        T::Int32 => "int",
        T::Int64 => "bigint",
        T::Float32 => "float",
        T::Float64 => "double",
        T::Decimal { precision, scale } => return format!("decimal({precision},{scale})"),
        T::NumericText => "decimal(65,30)",
        T::Text if is_key => "varchar(500)",
        T::Text => "longtext",
        T::Binary if is_key => "varbinary(500)",
        T::Binary => "longblob",
        T::Date => "date",
        T::Time => "time(6)",
        T::Timestamp { utc: false } => "datetime(6)",
        T::Timestamp { utc: true } => "datetime(6) COMMENT 'UTC'",
        T::Uuid if is_maria() => "uuid",
        T::Uuid => "char(36) CHARACTER SET ascii COLLATE ascii_bin COMMENT 'UUID'",
        T::Json => "longtext COMMENT 'JSON'",
    }
    .into()
}

fn literal(ty: &T, cell: &Cell) -> String {
    let text = |v: &str| format!("'{}'", v.replace('\'', "''"));
    match cell {
        Cell::Null => "NULL".into(),
        Cell::Bool(v) => u8::from(*v).to_string(),
        Cell::Int(v) => match ty {
            T::Date => format!("DATE_ADD('1970-01-01', INTERVAL {v} DAY)"),
            T::Time => {
                let (seconds, micros) = (v / 1_000_000, v % 1_000_000);
                let (hours, minutes) = (seconds / 3600, seconds / 60 % 60);
                format!("'{hours:02}:{minutes:02}:{:02}.{micros:06}'", seconds % 60)
            }
            T::Timestamp { .. } => format!(
                "DATE_ADD(DATE_ADD(TIMESTAMP'1970-01-01 00:00:00.000000', INTERVAL {} DAY), \
                 INTERVAL {} MICROSECOND)",
                v.div_euclid(DAY),
                v.rem_euclid(DAY)
            ),
            _ => v.to_string(),
        },
        Cell::Float(bits) => format!("{:e}", f64::from_bits(*bits)),
        Cell::Decimal(unscaled) => {
            let T::Decimal { scale, .. } = ty else { panic!("a decimal in {ty:?}") };
            text::decimal(unscaled, *scale)
        }
        Cell::Text(v) => text(v),
        Cell::Bytes(v) if *ty == T::Uuid => {
            let hex = text::hex(v);
            let part = |from: usize, to: usize| &hex[from..to];
            format!(
                "'{}-{}-{}-{}-{}'",
                part(0, 8),
                part(8, 12),
                part(12, 16),
                part(16, 20),
                part(20, 32)
            )
        }
        Cell::Bytes(v) => format!("X'{}'", text::hex(v)),
    }
}

fn insert(db: &mut Conn, table: &TableDef, rows: &[Row]) -> Result<()> {
    for rows in rows.chunks(500) {
        let row = |row: &Row| {
            let values = table.schema.fields.iter().zip(row).map(|(f, c)| literal(&f.ty, c));
            format!("({})", values.collect::<Vec<_>>().join(", "))
        };
        let rows: Vec<_> = rows.iter().map(row).collect();
        let sql = format!("INSERT INTO {} VALUES {}", quote(&table.name), rows.join(", "));
        db.query_drop(&sql).map_err(failed)?;
    }
    Ok(())
}

fn matches(table: &TableDef, row: &Row) -> String {
    let is = |key: &String| {
        let i = table.column(key).expect("a key column");
        format!("{} = {}", quote(key), literal(&table.schema.fields[i].ty, &row[i]))
    };
    table.key.iter().map(is).collect::<Vec<_>>().join(" AND ")
}

struct Sandboxed(Database, Value);

impl Sandboxed {
    fn update(&self, table: &TableDef, old: &Row, new: &Row) -> String {
        let set = table.schema.fields.iter().zip(new);
        let set = set.map(|(f, c)| format!("{} = {}", quote(&f.name), literal(&f.ty, c)));
        let set = set.collect::<Vec<_>>().join(", ");
        format!("UPDATE {} SET {set} WHERE {}", quote(&table.name), matches(table, old))
    }
}

impl Sandbox for Sandboxed {
    fn source_settings(&self) -> Value {
        self.0.settings()
    }
    fn sink_settings(&self) -> Value {
        let mut settings = self.1.clone();
        settings["url"] = self.0.url().into();
        settings
    }

    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let column = |f: &Field| {
            let null = if f.nullable { "NULL" } else { "NOT NULL" };
            format!("{} {} {null}", quote(&f.name), name(&f.ty, table.key.contains(&f.name)))
        };
        let mut parts: Vec<_> = table.schema.fields.iter().map(column).collect();
        if !table.key.is_empty() {
            let key: Vec<_> = table.key.iter().map(|k| quote(k)).collect();
            parts.push(format!("PRIMARY KEY ({})", key.join(", ")));
        }
        let mut db = self.0.client();
        let create = format!(
            "CREATE TABLE {} ({}) CHARACTER SET utf8mb4 COLLATE {}",
            quote(&table.name),
            parts.join(", "),
            exact()
        );
        db.query_drop(&create).map_err(failed)?;
        db.query_drop("BEGIN").map_err(failed)?;
        insert(&mut db, table, rows)?;
        db.query_drop("COMMIT").map_err(failed)
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        let mut db = self.0.client();
        db.query_drop("BEGIN").map_err(failed)?;
        for change in changes {
            let sql = match change {
                Change::Insert(row) => {
                    insert(&mut db, table, std::slice::from_ref(row))?;
                    continue;
                }
                Change::Delete(row) => {
                    format!("DELETE FROM {} WHERE {}", quote(&table.name), matches(table, row))
                }
                Change::Update(row) => self.update(table, row, row),
                Change::Rekey { from, to } => self.update(table, from, to),
            };
            db.query_drop(&sql).map_err(failed)?;
        }
        db.query_drop("COMMIT").map_err(failed)
    }

    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        read_target(&mut self.0.client(), table)
    }

    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        // The second column of the table is text, and Elver takes a text with this comment for JSON.
        let column = &table.schema.fields[1].name;
        Ok(Staged::Impossible(format!("the server checks column {column}")))
    }

    /// The log does not say which rows were there.
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        let truncate = format!("TRUNCATE TABLE {}", quote(&table.name));
        self.0.client().query_drop(truncate).map_err(failed)?;
        Ok(Staged::Done)
    }
}

fn read_target(db: &mut Conn, table: &TableDef) -> Result<Option<Vec<Row>>> {
    let target = quote(&table.name);
    let sql = format!(
        "SELECT column_name, concat(column_type, if(column_comment = 'UTC', ' UTC', '')) \
         FROM information_schema.columns WHERE table_schema = database() AND table_name = '{}' \
         AND column_name <> '_elver_row' ORDER BY ordinal_position",
        table.name
    );
    let select: Vec<_> = table.schema.fields.iter().map(shown).collect();
    // A replace may change the table between the two looks at it, so look again.
    for _ in 0..20 {
        let columns = rows(db, &sql).map_err(failed)?;
        if columns.is_empty() {
            return Ok(None);
        }
        let columns: Vec<_> =
            columns.iter().map(|c| (c[0].clone().unwrap(), c[1].clone().unwrap())).collect();
        for field in &table.schema.fields {
            let found = columns.iter().find(|c| c.0 == field.name).map(|c| simple(&c.1));
            let expected = simple(&name(&field.ty, false).replace(" COMMENT 'UTC'", " UTC"));
            if found.as_ref() != Some(&expected) {
                let why = format!("column {:?} is {found:?}, not {expected:?}", field.name);
                return Err(Error::fatal(why));
            }
        }
        if columns.len() != table.schema.fields.len() {
            return Err(Error::fatal(format!("the target has other columns: {columns:?}")));
        }
        let sql = format!("SELECT {} FROM {target}", select.join(", "));
        match rows(db, &sql) {
            Ok(rows) => {
                let row = |row: Vec<Option<String>>| {
                    let cells = table.schema.fields.iter().zip(row);
                    cells.map(|(f, v)| cell(&f.ty, v)).collect::<Row>()
                };
                return Ok(Some(rows.into_iter().map(row).collect()));
            }
            Err(mysql::Error::MySqlError(e)) if [1146, 1412].contains(&e.code) => {}
            Err(e) => return Err(failed(e)),
        }
    }
    Err(Error::fatal("the target changes all the time"))
}

/// A type without its width, which MariaDB writes and MySQL does not, and without what a key needs.
fn simple(ty: &str) -> String {
    let bare = ty.split([' ', '(']).next().unwrap();
    match bare {
        "varchar" | "json" => "longtext".into(),
        "varbinary" => "longblob".into(),
        "bigint" | "int" | "smallint" | "char" => bare.into(),
        _ => ty.split(" COMMENT").next().unwrap().into(),
    }
}

/// An expression that reads a column as text that says everything about it.
fn shown(field: &Field) -> String {
    let name = quote(&field.name);
    match field.ty {
        T::Date => format!("DATEDIFF({name}, '1970-01-01')"),
        T::Time => format!(
            "(hour({name}) * 3600 + minute({name}) * 60 + second({name})) * 1000000 \
             + microsecond({name})"
        ),
        T::Timestamp { .. } => format!("TIMESTAMPDIFF(MICROSECOND, '1970-01-01', {name})"),
        T::Uuid => format!("replace({name}, '-', '')"),
        T::Binary => format!("hex({name})"),
        // As text, a float has six digits only.
        T::Float32 => format!("CAST({name} AS DOUBLE)"),
        _ => name,
    }
}

fn cell(ty: &T, value: Option<String>) -> Cell {
    let Some(value) = value else { return Cell::Null };
    match ty {
        T::Bool => Cell::Bool(value == "1"),
        T::Int16 | T::Int32 | T::Int64 | T::Date | T::Time | T::Timestamp { .. } => {
            Cell::Int(value.parse().unwrap())
        }
        T::Float32 => Cell::float(f64::from(value.parse::<f64>().unwrap() as f32)),
        T::Float64 => Cell::float(value.parse().unwrap()),
        T::Decimal { .. } => Cell::decimal(value.replace('.', "").parse().unwrap()),
        T::Binary | T::Uuid => Cell::Bytes(text::unhex(&value.to_lowercase()).unwrap()),
        T::NumericText => Cell::Text(value.trim_end_matches('0').trim_end_matches('.').into()),
        T::Text | T::Json => Cell::Text(value),
    }
}

#[test]
fn conformance() {
    let system = System(json!({"json_type": "longtext"}));
    conformance::run(&system, &Options::default()).assert();
}

/// The same for servers that allow no `LOAD DATA LOCAL`.
#[test]
fn conformance_with_insert() {
    let system = System(json!({"json_type": "longtext", "bulk": "insert"}));
    conformance::run(&system, &Options::default()).assert();
}
