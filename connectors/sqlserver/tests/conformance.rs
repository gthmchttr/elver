//! The whole conformance suite, with the server prepared and read by another client.

mod support;

use elver_sdk::protocol::{ColumnType as T, Error, Field, Result, Role};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::text;
use serde_json::{json, Value};
use std::path::Path;
use std::process::Command;
use support::{quote, Database, Db, EXACT, PROGRAM};

const DAY: i64 = 86_400_000_000;
/// The years 1 to 9999, in days since 1970.
const DAYS: std::ops::Range<i64> = -719_162..2_932_897;

struct System(Value);

impl Harness for System {
    fn command(&self) -> Command {
        Command::new(PROGRAM)
    }
    fn sandbox(&self, _: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Sandboxed(Database::new(), self.0.clone())))
    }
    fn cannot_hold(&self, _: Role, ty: &T, value: &Cell) -> Option<String> {
        let years = || Some("SQL Server has the years 1 to 9999".into());
        match (ty, value) {
            (_, Cell::Float(bits)) if !f64::from_bits(*bits).is_finite() => {
                Some("SQL Server has no NaN and no infinity".into())
            }
            (T::Date, Cell::Int(days)) if !DAYS.contains(days) => years(),
            (T::Timestamp { .. }, Cell::Int(v)) if !DAYS.contains(&v.div_euclid(DAY)) => years(),
            _ => None,
        }
    }
}

/// What the column of each type is called.
fn name(ty: &T, is_key: bool) -> String {
    match ty {
        T::Bool => "bit",
        T::Int16 => "smallint",
        T::Int32 => "int",
        T::Int64 => "bigint",
        T::Float32 => "real",
        T::Float64 => "float",
        T::Decimal { precision, scale } => return format!("decimal({precision},{scale})"),
        T::NumericText if is_key => "varchar(400)",
        T::NumericText => "varchar(max)",
        T::Text | T::Json if is_key => "nvarchar(400)",
        T::Text | T::Json => "nvarchar(max)",
        T::Binary if is_key => "varbinary(800)",
        T::Binary => "varbinary(max)",
        T::Date => "date",
        T::Time => "time(7)",
        T::Timestamp { utc: false } => "datetime2(6)",
        T::Timestamp { utc: true } => "datetimeoffset(7)",
        T::Uuid => "uniqueidentifier",
    }
    .into()
}

/// Rows of one statement have one type for each column, so every value says its own.
fn literal(ty: &T, is_key: bool, cell: &Cell) -> String {
    let text = |v: &str| format!("N'{}'", v.replace('\'', "''"));
    let value = match cell {
        Cell::Null => "NULL".into(),
        Cell::Bool(v) => u8::from(*v).to_string(),
        Cell::Int(v) => match ty {
            T::Date => format!("DATEADD(day, {v}, CAST('1970-01-01' AS date))"),
            T::Time => since("CAST('00:00' AS time(6))", *v),
            T::Timestamp { utc } => {
                let day = v.div_euclid(DAY);
                let day = format!("DATEADD(day, {day}, CAST('1970-01-01' AS datetime2(6)))");
                let moment = since(&day, v.rem_euclid(DAY));
                match utc {
                    true => format!("TODATETIMEOFFSET({moment}, 0)"),
                    false => moment,
                }
            }
            _ => v.to_string(),
        },
        Cell::Float(bits) => format!("'{:e}'", f64::from_bits(*bits)),
        Cell::Decimal(unscaled) => {
            let T::Decimal { scale, .. } = ty else { panic!("a decimal in {ty:?}") };
            format!("'{}'", text::decimal(unscaled, *scale))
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
        Cell::Bytes(v) => format!("0x{}", text::hex(v)),
    };
    format!("CAST({value} AS {})", name(ty, is_key))
}

fn since(start: &str, micros: i64) -> String {
    let (seconds, micros) = (micros / 1_000_000, micros % 1_000_000);
    format!("DATEADD(microsecond, {micros}, DATEADD(second, {seconds}, {start}))")
}

fn literal_of(table: &TableDef, i: usize, cell: &Cell) -> String {
    let field = &table.schema.fields[i];
    literal(&field.ty, table.key.contains(&field.name), cell)
}

fn insert(db: &mut Db, table: &TableDef, rows: &[Row]) -> Result<()> {
    for rows in rows.chunks(200) {
        let row = |row: &Row| {
            let values = row.iter().enumerate().map(|(i, c)| literal_of(table, i, c));
            format!("({})", values.collect::<Vec<_>>().join(", "))
        };
        let rows: Vec<_> = rows.iter().map(row).collect();
        let sql = format!("INSERT INTO {} VALUES {}", quote(&table.name), rows.join(", "));
        db.try_run(&sql).map_err(Error::fatal)?;
    }
    Ok(())
}

fn matches(table: &TableDef, row: &Row) -> String {
    let is = |key: &String| {
        let i = table.column(key).expect("a key column");
        format!("{} = {}", quote(key), literal_of(table, i, &row[i]))
    };
    table.key.iter().map(is).collect::<Vec<_>>().join(" AND ")
}

fn update(table: &TableDef, old: &Row, new: &Row) -> String {
    let set = table.schema.fields.iter().zip(new).enumerate();
    let set = set.map(|(i, (f, c))| format!("{} = {}", quote(&f.name), literal_of(table, i, c)));
    let set = set.collect::<Vec<_>>().join(", ");
    format!("UPDATE {} SET {set} WHERE {}", quote(&table.name), matches(table, old))
}

struct Sandboxed(Database, Value);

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
            let ty = name(&f.ty, table.key.contains(&f.name));
            let collation = match ty.contains("char") {
                true => format!(" COLLATE {EXACT}"),
                false => String::new(),
            };
            let null = if f.nullable { "NULL" } else { "NOT NULL" };
            format!("{} {ty}{collation} {null}", quote(&f.name))
        };
        let mut parts: Vec<_> = table.schema.fields.iter().map(column).collect();
        if !table.key.is_empty() {
            let key: Vec<_> = table.key.iter().map(|k| quote(k)).collect();
            parts.push(format!("PRIMARY KEY NONCLUSTERED ({})", key.join(", ")));
        }
        let mut db = self.0.client();
        let run = |db: &mut Db, sql: &str| db.try_run(sql).map_err(Error::fatal);
        run(&mut db, &format!("CREATE TABLE {} ({})", quote(&table.name), parts.join(", ")))?;
        for field in &table.schema.fields {
            let mark = match field.ty {
                T::Json => "json",
                T::NumericText => "numeric",
                _ => continue,
            };
            let mark = format!(
                "EXEC sp_addextendedproperty 'elver_type', '{mark}', 'SCHEMA', 'dbo', 'TABLE', \
                 {}, 'COLUMN', {}",
                quote(&table.name),
                quote(&field.name)
            );
            run(&mut db, &mark)?;
        }
        if !table.key.is_empty() {
            let track = format!("ALTER TABLE {} ENABLE CHANGE_TRACKING", quote(&table.name));
            run(&mut db, &track)?;
        }
        run(&mut db, "BEGIN TRANSACTION")?;
        insert(&mut db, table, rows)?;
        run(&mut db, "COMMIT")
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        let mut db = self.0.client();
        db.try_run("BEGIN TRANSACTION").map_err(Error::fatal)?;
        for change in changes {
            let sql = match change {
                Change::Insert(row) => {
                    insert(&mut db, table, std::slice::from_ref(row))?;
                    continue;
                }
                Change::Delete(row) => {
                    format!("DELETE FROM {} WHERE {}", quote(&table.name), matches(table, row))
                }
                Change::Update(row) => update(table, row, row),
                Change::Rekey { from, to } => update(table, from, to),
            };
            db.try_run(&sql).map_err(Error::fatal)?;
        }
        db.try_run("COMMIT").map_err(Error::fatal)
    }

    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        read_target(&mut self.0.client(), table)
    }

    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        // Half of a character, which the server does not mind.
        self.0.run(&format!(
            "INSERT INTO {} VALUES (1000000, CAST(0x00D8 AS nvarchar(max)))",
            quote(&table.name)
        ));
        Ok(Staged::Done)
    }

    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        let table = quote(&table.name);
        self.0.run(&format!(
            "ALTER TABLE {table} DISABLE CHANGE_TRACKING; ALTER TABLE {table} ENABLE CHANGE_TRACKING"
        ));
        Ok(Staged::Done)
    }
}

fn read_target(db: &mut Db, table: &TableDef) -> Result<Option<Vec<Row>>> {
    let target = quote(&table.name);
    let sql = format!(
        "SELECT c.name, t.name + CASE WHEN t.name = 'decimal' THEN CONCAT('(', c.precision, ',', \
         c.scale, ')') WHEN t.name IN ('time', 'datetime2', 'datetimeoffset') \
         THEN CONCAT('(', c.scale, ')') ELSE '' END \
         FROM sys.columns AS c JOIN sys.types AS t ON t.user_type_id = c.user_type_id \
         WHERE c.object_id = OBJECT_ID(N'{}') ORDER BY c.column_id",
        target.replace('\'', "''")
    );
    let exists = format!(
        "SELECT 1 FROM sys.tables WHERE schema_id = SCHEMA_ID() AND name = N'{}'",
        table.name.replace('\'', "''")
    );
    let select: Vec<_> = table.schema.fields.iter().map(shown).collect();
    // A replace may change the table between the two looks at it, so look again.
    let mut last = String::new();
    for _ in 0..20 {
        let columns = db.try_rows(&sql).map_err(Error::fatal)?;
        if columns.is_empty() {
            // The number of a table that was dropped after it was looked up has no columns either.
            if db.try_rows(&exists).map_err(Error::fatal)?.is_empty() {
                return Ok(None);
            }
            continue;
        }
        let columns: Vec<_> =
            columns.iter().map(|c| (c[0].clone().unwrap(), c[1].clone().unwrap())).collect();
        for field in &table.schema.fields {
            let found = columns.iter().find(|c| c.0 == field.name).map(|c| &c.1);
            let expected = name(&field.ty, false).replace("(max)", "");
            if found != Some(&expected) {
                let why = format!("column {:?} is {found:?}, not {expected:?}", field.name);
                return Err(Error::fatal(why));
            }
        }
        if columns.len() != table.schema.fields.len() {
            return Err(Error::fatal(format!("the target has other columns: {columns:?}")));
        }
        match db.try_rows(&format!("SELECT {} FROM {target}", select.join(", "))) {
            Ok(rows) => {
                let row = |row: Vec<Option<String>>| {
                    let cells = table.schema.fields.iter().zip(row);
                    cells.map(|(f, v)| cell(&f.ty, v)).collect::<Row>()
                };
                return Ok(Some(rows.into_iter().map(row).collect()));
            }
            Err(e) => last = e,
        }
    }
    Err(Error::fatal(format!("the target changes all the time: {last}")))
}

/// An expression that says everything about a column.
fn shown(field: &Field) -> String {
    let name = quote(&field.name);
    match field.ty {
        T::Date => format!("DATEDIFF(day, '1970-01-01', {name})"),
        T::Time => format!("DATEDIFF_BIG(microsecond, CAST('00:00' AS time), {name})"),
        T::Timestamp { .. } => {
            format!("DATEDIFF_BIG(microsecond, CAST('1970-01-01' AS datetime2), {name})")
        }
        T::Decimal { .. } => format!("CAST({name} AS varchar(60))"),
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
        T::Float32 => Cell::float(f64::from(value.parse::<f32>().unwrap())),
        T::Float64 => Cell::float(value.parse().unwrap()),
        T::Decimal { .. } => Cell::decimal(value.replace('.', "").parse().unwrap()),
        T::Binary => Cell::Bytes(text::unhex(&value).unwrap()),
        T::Uuid => Cell::Bytes(text::unhex(&value.replace('-', "")).unwrap()),
        T::NumericText | T::Text | T::Json => Cell::Text(value),
    }
}

#[test]
fn conformance() {
    conformance::run(&System(json!({})), &Options::default()).assert();
}
