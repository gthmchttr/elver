//! The whole conformance suite, with Postgres prepared and read by another client.

mod support;

use elver_sdk::protocol::{ColumnType as T, Error, Field, Result, Role};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use postgres::Client;
use std::path::Path;
use std::process::Command;
use support::{explain, Database};

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn failed(e: postgres::Error) -> Error {
    Error::fatal(explain(&e))
}

struct Postgres;

impl Harness for Postgres {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-postgres"))
    }
    fn sandbox(&self, _: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Sandboxed(Database::new())))
    }
    fn cannot_hold(&self, _: Role, _: &T, value: &Cell) -> Option<String> {
        match value {
            Cell::Text(v) if v.contains('\0') => Some("Postgres text has no zero byte".into()),
            _ => None,
        }
    }
}

/// What the column of each type is called in Postgres.
fn name(ty: &T) -> String {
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
        T::Json => "json",
    }
    .into()
}

fn decimal_text(unscaled: &str, scale: usize) -> String {
    let (sign, digits) = match unscaled.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", unscaled),
    };
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

fn literal(ty: &T, cell: &Cell) -> String {
    let hex = |v: &[u8]| v.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let text = match cell {
        Cell::Null => return "NULL".into(),
        Cell::Bool(v) => v.to_string(),
        Cell::Int(v) => match ty {
            T::Date => return format!("(DATE '1970-01-01' + ({v}))"),
            T::Time | T::Timestamp { .. } => {
                let (days, micros) = (v.div_euclid(86_400_000_000), v.rem_euclid(86_400_000_000));
                let start = match ty {
                    T::Time => "TIME '00:00'",
                    T::Timestamp { utc: true } => "TIMESTAMPTZ '1970-01-01 00:00Z'",
                    _ => "TIMESTAMP '1970-01-01'",
                };
                let days = if *ty == T::Time { 0 } else { days };
                return format!("({start} + INTERVAL '{days} days {micros} microseconds')");
            }
            _ => v.to_string(),
        },
        Cell::Float(bits) => format!("{:?}", f64::from_bits(*bits)).replace("inf", "Infinity"),
        Cell::Decimal(unscaled) => {
            let T::Decimal { scale, .. } = ty else { panic!("a decimal in {ty:?}") };
            decimal_text(unscaled, *scale as usize)
        }
        Cell::Text(v) => v.replace('\'', "''"),
        Cell::Bytes(v) if *ty == T::Uuid => hex(v),
        Cell::Bytes(v) => format!("\\x{}", hex(v)),
    };
    format!("'{text}'::{}", name(ty))
}

fn insert(db: &mut postgres::Transaction, table: &TableDef, rows: &[Row]) -> Result<()> {
    for rows in rows.chunks(500) {
        let row = |row: &Row| {
            let values = table.schema.fields.iter().zip(row).map(|(f, c)| literal(&f.ty, c));
            format!("({})", values.collect::<Vec<_>>().join(", "))
        };
        let rows: Vec<_> = rows.iter().map(row).collect();
        let sql = format!("INSERT INTO {} VALUES {}", quote(&table.name), rows.join(", "));
        db.batch_execute(&sql).map_err(failed)?;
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

struct Sandboxed(Database);

impl Sandboxed {
    fn update(&self, table: &TableDef, old: &Row, new: &Row) -> String {
        let set = table.schema.fields.iter().zip(new);
        let set = set.map(|(f, c)| format!("{} = {}", quote(&f.name), literal(&f.ty, c)));
        let set = set.collect::<Vec<_>>().join(", ");
        format!("UPDATE {} SET {set} WHERE {}", quote(&table.name), matches(table, old))
    }
}

impl Sandbox for Sandboxed {
    fn source_settings(&self) -> serde_json::Value {
        self.0.settings()
    }
    fn sink_settings(&self) -> serde_json::Value {
        self.0.settings()
    }

    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let column = |f: &Field| {
            let not_null = if f.nullable { "" } else { " NOT NULL" };
            format!("{} {}{not_null}", quote(&f.name), name(&f.ty))
        };
        let mut parts: Vec<_> = table.schema.fields.iter().map(column).collect();
        if !table.key.is_empty() {
            let key: Vec<_> = table.key.iter().map(|k| quote(k)).collect();
            parts.push(format!("PRIMARY KEY ({})", key.join(", ")));
        }
        let mut client = self.0.client();
        let mut db = client.transaction().map_err(failed)?;
        let create = format!("CREATE TABLE {} ({})", quote(&table.name), parts.join(", "));
        db.batch_execute(&create).map_err(failed)?;
        insert(&mut db, table, rows)?;
        db.commit().map_err(failed)
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        let mut client = self.0.client();
        let mut db = client.transaction().map_err(failed)?;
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
            let changed = db.execute(&sql, &[]).map_err(failed)?;
            assert_eq!(changed, 1, "{sql}");
        }
        db.commit().map_err(failed)
    }

    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        read_target(&mut self.0.client(), table)
    }

    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        // Text that is not UTF-8 can only exist in a database that does not check. Make it one.
        let name = &self.0.name;
        self.0.run(&format!("UPDATE pg_database SET encoding = 0 WHERE datname = '{name}'"));
        self.0.run(&format!("INSERT INTO {} VALUES (1000000, E'\\xff')", quote(&table.name)));
        Ok(Staged::Done)
    }

    fn lose_position(&self, _: &TableDef) -> Result<Staged> {
        self.0.run(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
             WHERE database = current_database()",
        );
        Ok(Staged::Done)
    }
}

fn read_target(client: &mut Client, table: &TableDef) -> Result<Option<Vec<Row>>> {
    let sql = "SELECT attname::text, format_type(atttypid, atttypmod) FROM pg_attribute \
               WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped";
    let mut db = client.transaction().map_err(failed)?;
    let target = quote(&table.name);
    // Keeps a replace from changing the table between the two looks at it.
    if db.batch_execute(&format!("SAVEPOINT s; LOCK TABLE {target} IN ACCESS SHARE MODE")).is_err()
    {
        return Ok(None);
    }
    let columns: Vec<(String, String)> =
        db.query(sql, &[&target]).map_err(failed)?.iter().map(|r| (r.get(0), r.get(1))).collect();
    for field in &table.schema.fields {
        let expected = name(&field.ty);
        match columns.iter().find(|c| c.0 == field.name) {
            Some(c) if c.1 == expected => {}
            found => {
                let why = format!("column {:?} is {found:?}, not {expected:?}", field.name);
                return Err(Error::fatal(why));
            }
        }
    }
    if columns.len() != table.schema.fields.len() {
        return Err(Error::fatal(format!("the target has other columns: {columns:?}")));
    }
    let select: Vec<_> = table.schema.fields.iter().map(shown).collect();
    let sql = format!("SELECT {} FROM {target}", select.join(", "));
    let rows = db.query(&sql, &[]).map_err(failed)?;
    let row = |row: &postgres::Row| {
        let cells = table.schema.fields.iter().enumerate();
        cells.map(|(i, f)| cell(&f.ty, row.get(i))).collect::<Row>()
    };
    Ok(Some(rows.iter().map(row).collect()))
}

/// An expression that reads a column as text that says everything about it.
fn shown(field: &Field) -> String {
    let name = quote(&field.name);
    match field.ty {
        T::Date => format!("({name} - DATE '1970-01-01')::text"),
        T::Time | T::Timestamp { .. } => {
            format!("(extract(epoch FROM {name}) * 1000000)::bigint::text")
        }
        T::Uuid => format!("replace({name}::text, '-', '')"),
        T::Binary => format!("encode({name}, 'hex')"),
        _ => format!("{name}::text"),
    }
}

fn cell(ty: &T, value: Option<String>) -> Cell {
    let Some(value) = value else { return Cell::Null };
    match ty {
        T::Bool => Cell::Bool(value == "true"),
        T::Int16 | T::Int32 | T::Int64 | T::Date | T::Time | T::Timestamp { .. } => {
            Cell::Int(value.parse().unwrap())
        }
        T::Float32 => Cell::float(f64::from(value.parse::<f32>().unwrap())),
        T::Float64 => Cell::float(value.parse().unwrap()),
        T::Decimal { .. } => Cell::decimal(value.replace('.', "").parse().unwrap()),
        T::Binary | T::Uuid => {
            let byte = |i| u8::from_str_radix(&value[i..i + 2], 16).unwrap();
            Cell::Bytes((0..value.len()).step_by(2).map(byte).collect())
        }
        T::Text | T::NumericText | T::Json => Cell::Text(value),
    }
}

#[test]
fn conformance() {
    conformance::run(&Postgres, &Options::default()).assert();
}
