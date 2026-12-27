//! Runs the shared SQL sink against a real database. The dialect here is deliberately thin: only
//! what SQLite cannot do in the default way, plus switches to make things fail.

use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::{DataType, SchemaRef};
use elver_sdk::protocol::{ColumnType::*, *};
use elver_sdk::sql::{definitions, quote, Ddl, Dialect, SqlTarget, Stage, Swap, Table};
use elver_sdk::{convert, Cancel, Error, ErrorClass, Result, StageWriter, Target};
use rusqlite::{params_from_iter, types::Value as Lite, Connection};
use serde_json::{json, Value};
use std::cell::Cell;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

// ---- The dialect

#[derive(Clone, Default)]
struct Switches {
    direct: bool,
    swap: bool,
    /// Statements that change tables end the transaction.
    separate: bool,
    /// Fail the statement after this many others.
    fail_after: Option<u32>,
    fault: Fault,
    /// Report a failed commit, after really doing it or not.
    commit: Option<bool>,
    rollback_fails: bool,
    /// The same for a rename.
    publish: Option<bool>,
    /// Says that a stage has this many rows.
    staged: Option<u64>,
    /// A table that somebody has just dropped.
    gone: Option<String>,
    locked: Vec<String>,
    /// Every name that a staging table ever had.
    names: HashSet<String>,
}

/// What `fail_after` does.
#[derive(Clone, Copy, Default, PartialEq, Debug)]
enum Fault {
    /// The connection is gone before the statement, so all after it fail too.
    #[default]
    Dead,
    /// The connection is gone after the statement was run.
    Lost,
    /// The database refuses this one statement.
    Refused,
}

type Shared<T> = Arc<Mutex<T>>;

struct Sqlite {
    conn: Shared<Connection>,
    switches: Shared<Switches>,
    /// Rows written directly.
    added: Arc<AtomicU32>,
}

fn failed(e: rusqlite::Error) -> Error {
    match e.sqlite_error_code() {
        Some(rusqlite::ErrorCode::ConstraintViolation) => {
            Error::new(ErrorClass::BadData, e.to_string())
        }
        _ => Error::fatal(e.to_string()),
    }
}

impl Sqlite {
    /// Runs one statement, or fails as the switches say.
    fn step<T>(&self, run: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let injected = || Error::new(ErrorClass::Transient, "injected");
        let mut lost = false;
        {
            let mut switches = self.switches.lock().unwrap();
            match switches.fail_after {
                Some(0) if switches.fault == Fault::Refused => {
                    switches.fail_after = None;
                    return Err(injected());
                }
                Some(0) if switches.fault == Fault::Lost => {
                    switches.fault = Fault::Dead;
                    lost = true;
                }
                Some(0) => return Err(injected()),
                Some(n) => switches.fail_after = Some(n - 1),
                None => {}
            }
        }
        let done = run(&self.conn.lock().unwrap());
        if lost {
            Err(injected())
        } else {
            done
        }
    }

    /// Several statements that a database with separate DDL would have as one.
    fn at_once(&mut self, sql: &str) -> Result<()> {
        self.step(|conn| {
            assert!(conn.is_autocommit(), "this would commit: {sql}");
            let done = conn.execute_batch(&format!("BEGIN; {sql}; COMMIT"));
            if done.is_err() && !conn.is_autocommit() {
                conn.execute_batch("ROLLBACK").unwrap();
            }
            done.map_err(|e| failed(e).context(sql))
        })
    }

    /// Whether the statement that failed last had no answer.
    fn is_dead(&self) -> bool {
        self.switches.lock().unwrap().fail_after == Some(0)
    }

    fn new_name(&self, table: &Table) {
        let new = self.switches.lock().unwrap().names.insert(table.name.clone());
        assert!(new, "{} was used before", table.name);
    }
}

impl Dialect for Sqlite {
    fn execute(&mut self, sql: &str, params: &[&str]) -> Result<()> {
        let changes_table = ["CREATE", "ALTER", "DROP"].iter().any(|w| sql.starts_with(w));
        let separate = changes_table && self.ddl() == Ddl::Separate;
        self.step(|conn| {
            assert!(!separate || conn.is_autocommit(), "this would commit: {sql}");
            conn.execute(sql, params_from_iter(params)).map_err(|e| failed(e).context(sql))
        })?;
        Ok(())
    }
    fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        self.step(|conn| {
            let mut query = conn.prepare(sql).map_err(|e| failed(e).context(sql))?;
            let columns = query.column_count();
            let rows = query.query_map(params_from_iter(params), |r| {
                (0..columns).map(|i| r.get(i)).collect::<rusqlite::Result<Vec<_>>>()
            });
            rows.and_then(Iterator::collect).map_err(|e| failed(e).context(sql))
        })
    }
    fn ddl(&self) -> Ddl {
        match self.switches.lock().unwrap().separate {
            true => Ddl::Separate,
            false => Ddl::InTransaction,
        }
    }
    /// SQLite has no such thing. With separate DDL the key must come before the rows anyway.
    fn adds_key_later(&self) -> bool {
        self.ddl() == Ddl::Separate
    }
    fn publish(&mut self, swaps: &[Swap]) -> Result<()> {
        let mut sql = vec![];
        for Swap { new, target, old } in swaps {
            if let Some(old) = old {
                self.new_name(old);
                sql.push(format!("ALTER TABLE {} RENAME TO {}", target.sql(), old.sql()));
            }
            sql.push(format!("ALTER TABLE {} RENAME TO {}", new.sql(), target.sql()));
        }
        let unknown = |e: Error| Error::new(ErrorClass::CommitUnknown, e.message);
        let fault = self.switches.lock().unwrap().publish;
        if fault != Some(false) {
            let done = self.at_once(&sql.join("; "));
            done.map_err(|e| if self.is_dead() { unknown(e) } else { e })?;
        }
        fault.map_or(Ok(()), |_| Err(unknown(Error::fatal("connection lost"))))
    }
    /// As the name of an index, which goes with its table.
    fn mark(&mut self, table: &Table, token: &str) -> Result<()> {
        let index = quote(&format!("mark {token} {}", table.name));
        self.at_once(&format!("CREATE INDEX {index} ON {} (1)", table.sql()))
    }
    fn marked(&mut self, table: &Table) -> Result<Option<String>> {
        // The newest one, as marks are never removed here.
        let sql = "SELECT substr(name, 6, 16) FROM sqlite_schema WHERE type = 'index' \
                   AND tbl_name = $1 AND name LIKE 'mark %' ORDER BY rowid DESC";
        Ok(self.query(sql, &[&table.name])?.into_iter().next().and_then(|mut r| r.remove(0)))
    }
    fn create_stage(&mut self, stage: &Stage) -> Result<()> {
        self.new_name(&stage.table);
        self.create_table(&stage.table, &stage.schema, &[])
    }
    fn lock(&mut self, targets: &[Table]) -> Result<()> {
        let names = targets.iter().map(|t| t.name.clone()).collect();
        self.switches.lock().unwrap().locked = names;
        Ok(())
    }
    fn type_name(&self, ty: &ColumnType) -> String {
        let name = match ty {
            Int32 => "INT4",
            Int64 => "INT8",
            Text => "TEXT",
            NumericText => "TEXT_NUMERIC",
            Bool => "BOOLEAN",
            Float64 => "DOUBLE",
            other => panic!("not tested: {other:?}"),
        };
        name.into()
    }
    fn describe(&mut self, table: &Table) -> Result<Option<Schema>> {
        if self.switches.lock().unwrap().gone.as_ref() == Some(&table.name) {
            return Ok(None);
        }
        let sql = "SELECT name, type, CAST(\"notnull\" AS TEXT) FROM pragma_table_info($1)";
        let field = |row: Vec<Option<String>>| {
            let row: Vec<String> = row.into_iter().flatten().collect();
            let ty = match &*row[1] {
                "INT4" => Int32,
                "INT8" => Int64,
                "TEXT_NUMERIC" => NumericText,
                "BOOLEAN" => Bool,
                "DOUBLE" => Float64,
                _ => Text,
            };
            Field::new(&row[0], ty, row[2] == "0")
        };
        let fields: Vec<_> = self.query(sql, &[&table.name])?.into_iter().map(field).collect();
        Ok((!fields.is_empty()).then_some(Schema { fields }))
    }
    fn tables(&mut self, like: &Table) -> Result<Vec<Table>> {
        let sql = "SELECT name FROM sqlite_schema WHERE type = 'table' AND name LIKE $1 || '%'";
        let rows = self.query(sql, &[&like.name])?;
        Ok(rows.into_iter().flatten().flatten().map(|name| like.sibling(name)).collect())
    }
    fn writer(&mut self, stage: &Stage, _: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        let marks = vec!["?"; stage.schema.fields.len()].join(", ");
        let names: Vec<_> = stage.schema.fields.iter().map(|f| quote(&f.name)).collect();
        let (table, names) = (stage.table.sql(), names.join(", "));
        Ok(Box::new(Writer {
            conn: self.conn.clone(),
            sql: format!("INSERT INTO {table} ({names}) VALUES ({marks})"),
            rows: 0,
            added: stage.direct.then(|| self.added.clone()),
        }))
    }
    fn ignores_case(&self) -> bool {
        true
    }
    fn max_name(&self) -> usize {
        100
    }
    fn commit(&mut self) -> Result<()> {
        let unknown = |e| Error::new(ErrorClass::CommitUnknown, format!("{e}"));
        let fault = self.switches.lock().unwrap().commit;
        if fault != Some(false) {
            let done = self.execute("COMMIT", &[]);
            let refused = self.ddl() == Ddl::Separate && !self.is_dead();
            done.map_err(|e| if refused { e } else { unknown(e) })?;
        }
        fault.map_or(Ok(()), |_| Err(unknown(Error::fatal("connection lost"))))
    }
    fn rollback(&mut self) -> Result<()> {
        let dead = self.ddl() == Ddl::Separate && self.is_dead();
        if dead || self.switches.lock().unwrap().rollback_fails {
            return Err(Error::fatal("connection lost"));
        }
        self.added.store(0, SeqCst);
        let conn = self.conn.lock().unwrap();
        if conn.is_autocommit() {
            return Ok(());
        }
        conn.execute("ROLLBACK", []).map(drop).map_err(failed)
    }
    /// SQLite can only add columns, so anything else rebuilds the table.
    fn alter(&mut self, t: &Table, now: &Schema, new: &Schema, _: &[SchemaChange]) -> Result<()> {
        let keys = "SELECT name FROM pragma_table_info($1) WHERE pk > 0 ORDER BY pk";
        let keys = self.query(keys, &[&t.name])?;
        let keys: Vec<String> = keys.into_iter().flatten().flatten().collect();
        let rebuilt = t.sibling("rebuilding");
        let names: Vec<_> = now.fields.iter().map(|f| quote(&f.name)).collect();
        let (names, from, to) = (names.join(", "), t.sql(), rebuilt.sql());
        let columns = definitions(new, &keys, |ty| self.type_name(ty));
        let steps = [
            format!("CREATE TABLE {to} ({columns})"),
            format!("INSERT INTO {to} ({names}) SELECT {names} FROM {from}"),
            format!("DROP TABLE {from}"),
            format!("ALTER TABLE {to} RENAME TO {from}"),
        ];
        if self.ddl() == Ddl::Separate {
            return self.at_once(&steps.join("; "));
        }
        steps.iter().try_for_each(|sql| self.execute(sql, &[]))
    }
    fn staged(&mut self, _: &Stage) -> Result<Option<u64>> {
        Ok(self.switches.lock().unwrap().staged)
    }
    fn direct(&self, _: &StreamLoad) -> bool {
        self.switches.lock().unwrap().direct
    }
    fn finish_direct(&mut self, _: &Table) -> Result<u64> {
        self.step(|_| Ok(()))?;
        Ok(self.added.swap(0, SeqCst).into())
    }
    fn can_swap(&mut self, _: &Table, _: &Table) -> Result<bool> {
        Ok(self.switches.lock().unwrap().swap)
    }
    fn sort_key(&self, column: &str, ty: &ColumnType) -> String {
        match ty {
            NumericText => format!("CAST({column} AS REAL)"),
            _ => column.into(),
        }
    }
}

struct Writer {
    conn: Shared<Connection>,
    sql: String,
    rows: u64,
    added: Option<Arc<AtomicU32>>,
}

impl StageWriter for Writer {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        use elver_sdk::arrow::datatypes as t;
        let conn = self.conn.lock().unwrap();
        let mut insert = conn.prepare_cached(&self.sql).map_err(failed)?;
        for i in 0..batch.num_rows() {
            let value = |c: &ArrayRef| match c.data_type() {
                _ if c.is_null(i) => Lite::Null,
                DataType::Int32 => Lite::Integer(c.as_primitive::<t::Int32Type>().value(i).into()),
                DataType::Int64 => Lite::Integer(c.as_primitive::<t::Int64Type>().value(i)),
                DataType::Float64 => Lite::Real(c.as_primitive::<t::Float64Type>().value(i)),
                DataType::Boolean => Lite::Integer(c.as_boolean().value(i).into()),
                DataType::Utf8 => Lite::Text(c.as_string::<i32>().value(i).into()),
                other => panic!("not tested: {other}"),
            };
            let row = batch.columns().iter().map(value);
            insert.execute(params_from_iter(row)).map_err(failed)?;
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }
    fn finish(self: Box<Self>) -> Result<u64> {
        if let Some(added) = self.added {
            added.fetch_add(self.rows as u32, SeqCst);
        }
        Ok(self.rows)
    }
}

// ---- Helpers

thread_local! {
    /// Every database of this test has separate DDL.
    static SEPARATE: Cell<bool> = const { Cell::new(false) };
}

struct Db {
    dir: PathBuf,
    /// Sees only what was committed. Stays open, which spares SQLite from tidying up every time
    /// that another connection closes.
    reader: Connection,
    switches: Shared<Switches>,
}

impl Drop for Db {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn connect(dir: &Path) -> Connection {
    let conn = Connection::open(dir.join("db")).unwrap();
    conn.pragma_update(None, "journal_mode", "wal").unwrap();
    // The tests kill connections, not the machine.
    conn.pragma_update(None, "synchronous", "off").unwrap();
    conn
}

type Rows<'a> = &'a [Value];

impl Db {
    fn new() -> Self {
        Self::with(Switches::default())
    }
    fn with(mut switches: Switches) -> Self {
        switches.separate |= SEPARATE.get();
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!("elver-sql-{}-{}", std::process::id(), NEXT.fetch_add(1, SeqCst));
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let reader = connect(&dir);
        Self { dir, reader, switches: Arc::new(Mutex::new(switches)) }
    }
    fn set(&self, change: impl FnOnce(&mut Switches)) {
        change(&mut self.switches.lock().unwrap());
    }
    fn try_open(&self, streams: &[&str], run: &str) -> Result<SqlTarget<Sqlite>> {
        self.open_as("p", streams, run)
    }
    fn open_as(&self, p: &str, streams: &[&str], run: &str) -> Result<SqlTarget<Sqlite>> {
        let id = |s: &&str| StreamId { namespace: None, name: s.to_string() };
        let streams: Vec<_> = streams.iter().map(id).collect();
        let (conn, switches) = (Arc::new(Mutex::new(connect(&self.dir))), self.switches.clone());
        SqlTarget::open(Sqlite { conn, switches, added: Arc::default() }, p, &streams, run)
    }
    fn open(&self, streams: &[&str], run: &str) -> SqlTarget<Sqlite> {
        self.try_open(streams, run).unwrap()
    }
    fn sql(&self, sql: &str) {
        self.reader.execute_batch(sql).unwrap();
    }
    /// Rows as text, sorted.
    fn rows(&self, sql: &str) -> Vec<String> {
        // Only running a statement notices that another connection has changed a table.
        self.reader.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(())).unwrap();
        let mut query = self.reader.prepare(sql).unwrap();
        let columns = query.column_count();
        let text = |v: Lite| match v {
            Lite::Null => "-".into(),
            Lite::Integer(i) => i.to_string(),
            Lite::Real(r) => r.to_string(),
            Lite::Text(t) => t,
            Lite::Blob(_) => unreachable!(),
        };
        let row = |r: &rusqlite::Row| {
            let values = (0..columns).map(|i| r.get(i).map(text));
            Ok(values.collect::<rusqlite::Result<Vec<String>>>()?.join(" "))
        };
        let mut rows: Vec<_> = query.query_map([], row).unwrap().map(|r| r.unwrap()).collect();
        rows.sort();
        rows
    }
    fn table(&self, name: &str) -> Vec<String> {
        self.rows(&format!("SELECT * FROM {}", quote(name)))
    }
    fn staging(&self) -> Vec<String> {
        self.rows(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name LIKE '_elver_stage_%'",
        )
    }
    /// Everything a user could notice: definitions and contents, except staging and times.
    fn everything(&self) -> Vec<String> {
        let mut all = self.rows("SELECT name, sql FROM sqlite_schema WHERE type = 'table'");
        all.retain(|t| !t.starts_with("_elver_"));
        let names = self.rows("SELECT name FROM sqlite_schema WHERE type = 'table'");
        for name in names.iter().filter(|n| !n.starts_with("_elver_")) {
            all.extend(self.table(name).iter().map(|r| format!("{name}: {r}")));
        }
        all
    }

    /// One whole load of one table.
    fn load(&self, run: &str, load: &StreamLoad, rows: Rows) -> Result<()> {
        let target = self.open(&["t"], run);
        let schema = target.status()?.remove(0).schema;
        let alter = schema.map_or(Ok(vec![]), |s| load.schema.changes_for(&s))?;
        let load = StreamLoad { alter, ..load.clone() };
        prepare(&target, std::slice::from_ref(&load))?;
        let n = write(&target, slot(0, 0, 0), &load, rows)?;
        commit(&target, 0, true, &[n]).map(drop)
    }
}

fn load(mode: WriteMode, fields: &[(&str, ColumnType, bool)], key: &[&str]) -> StreamLoad {
    let field = |(n, t, null): &(&str, ColumnType, bool)| Field::new(*n, t.clone(), *null);
    StreamLoad {
        schema: Schema { fields: fields.iter().map(field).collect() },
        mode,
        key: key.iter().map(|k| k.to_string()).collect(),
        changes: false,
        alter: vec![],
        dedup_cursor: None,
        errors: false,
        chunks: false,
    }
}

/// `id` is the key, `v` is text.
fn simple(mode: WriteMode) -> StreamLoad {
    load(mode, &[("id", Int64, false), ("v", Text, true)], &["id"])
}

fn changes(mode: WriteMode) -> StreamLoad {
    StreamLoad { changes: true, ..simple(mode) }
}

fn slot(stream: u32, partition: u32, chunk: u32) -> Slot {
    Slot { stream, partition, chunk }
}

fn prepare(target: &dyn Target, loads: &[StreamLoad]) -> Result<()> {
    let schema = |l: &StreamLoad| convert::to_arrow(&l.lane_schema().unwrap());
    target.prepare(loads, &loads.iter().map(schema).collect::<Vec<_>>())
}

fn batch(schema: &SchemaRef, rows: Rows) -> RecordBatch {
    let column = |(i, f): (usize, &Arc<elver_sdk::arrow::datatypes::Field>)| -> ArrayRef {
        let values = rows.iter().map(|r| &r[i]);
        match f.data_type() {
            DataType::Int32 => {
                Arc::new(values.map(|v| v.as_i64().map(|v| v as i32)).collect::<Int32Array>())
            }
            DataType::Int64 => Arc::new(values.map(Value::as_i64).collect::<Int64Array>()),
            // JSON has no NaN.
            DataType::Float64 => Arc::new(
                values
                    .map(|v| if v == "NaN" { Some(f64::NAN) } else { v.as_f64() })
                    .collect::<Float64Array>(),
            ),
            DataType::Boolean => Arc::new(values.map(Value::as_bool).collect::<BooleanArray>()),
            DataType::Utf8 => Arc::new(values.map(Value::as_str).collect::<StringArray>()),
            other => panic!("not tested: {other}"),
        }
    };
    let columns = schema.fields().iter().enumerate().map(column).collect();
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

/// Writes one lane, one batch for every two rows.
fn write(target: &dyn Target, slot: Slot, load: &StreamLoad, rows: Rows) -> Result<u64> {
    let schema = convert::to_arrow(&load.lane_schema()?);
    let mut writer = target.writer(slot, &Cancel::default())?;
    rows.chunks(2).try_for_each(|r| writer.write(batch(&schema, r)))?;
    writer.finish()
}

fn commit(target: &dyn Target, chunk: u32, last: bool, rows: &[u64]) -> Result<Vec<CommitReceipt>> {
    let stream = |(i, n): (usize, &u64)| {
        let state = json!({"chunk": chunk, "stream": i, "text": "it's \"quoted\" \u{0}"});
        StreamCommit { staged_rows: *n, state }
    };
    let streams = rows.iter().enumerate().map(stream).collect();
    target.commit(&CommitSpec { chunk, last, streams })
}

use WriteMode::{Append, Merge, Replace};

// ---- Tests

#[test]
fn every_mode_loads_and_leaves_a_receipt() {
    for (direct, swap) in [(false, false), (true, true)] {
        let db = Db::with(Switches { direct, swap, ..Switches::default() });
        let mut runs = 0;
        let mut run = |mode, rows: Rows, expected: &[&str]| {
            runs += 1;
            let run = format!("r{runs}");
            let target = db.open(&["t"], &run);
            prepare(&target, &[simple(mode)]).unwrap();
            // Two lanes.
            let (a, b) = rows.split_at(1);
            let n = write(&target, slot(0, 0, 0), &simple(mode), a).unwrap()
                + write(&target, slot(0, 1, 0), &simple(mode), b).unwrap();
            assert_eq!(target.lookup(&run, 0).unwrap(), [None]);
            let receipts = commit(&target, 0, true, &[n]).unwrap();
            assert_eq!(db.table("t"), expected, "{mode:?}");
            assert_eq!(target.lookup(&run, 0).unwrap()[0].as_ref(), Some(&receipts[0]));
            assert_eq!(target.lookup(&run, 1).unwrap(), [None]);
            assert_eq!(target.lookup("other", 0).unwrap(), [None]);
            drop(target);
            // The next run sees the newest state.
            let status = db.open(&["t"], "next").status().unwrap().remove(0);
            assert_eq!(status.last_commit.as_ref(), Some(&receipts[0]));
            assert_eq!(status.schema.unwrap(), simple(mode).schema);
            assert!(db.staging().is_empty());
        };
        run(Append, &[json!([1, "a"]), json!([2, null])], &["1 a", "2 -"]);
        run(Append, &[json!([2, "b"]), json!([3, "c"])], &["1 a", "2 -", "2 b", "3 c"]);
        run(Replace, &[json!([1, "x"]), json!([2, "y"])], &["1 x", "2 y"]);
        run(Merge, &[json!([2, "z"]), json!([3, "new"])], &["1 x", "2 z", "3 new"]);
    }
}

#[test]
fn old_receipts_and_their_states_are_forgotten() {
    let db = Db::new();
    let other = db.open(&["t"], "other");
    let load = |run: &str| db.load(run, &simple(Append), &[json!([1, "a"])]).unwrap();
    (1..=105).for_each(|n| load(&format!("r{n}")));
    drop(other);
    let count = |which: &str| -> u32 {
        let sql = format!("SELECT count(*) FROM _etl_commits WHERE {which}");
        db.reader.query_row(&sql, [], |r| r.get(0)).unwrap()
    };
    assert_eq!(count("true"), 100);
    assert_eq!(count("run_id IN ('r5', 'r1')"), 0);
    assert_eq!(count("state <> 'null'"), 1);
    assert_eq!(count("state <> 'null' AND run_id = 'r105'"), 1);
    // One that has lost its state can still be asked for.
    assert!(db.open(&["t"], "next").lookup("r6", 0).unwrap()[0].is_some());
    // Those of another table stay.
    db.reader.execute("UPDATE _etl_commits SET target = 'u'", []).unwrap();
    load("again");
    assert_eq!((count("target = 'u'"), count("target = 't'")), (100, 1));
}

#[test]
fn state_belongs_to_one_pipeline() {
    let db = Db::new();
    db.load("r1", &simple(Append), &[json!([1, "a"])]).unwrap();
    let conn = Arc::new(Mutex::new(connect(&db.dir)));
    let other = Sqlite { conn, switches: db.switches.clone(), added: Arc::default() };
    let t = StreamId { namespace: None, name: "t".into() };
    let other = SqlTarget::open(other, "another", &[t], "r2").unwrap();
    assert!(other.status().unwrap()[0].last_commit.is_none());
}

#[test]
fn merge_keeps_one_row_per_key() {
    let db = Db::new();
    let fields = [("a", Int64, false), ("b", Text, false), ("at", NumericText, true)];
    let mut l = load(Merge, &fields, &["a", "b"]);
    l.dedup_cursor = Some("at".into());
    db.load("r0", &l, &[json!([1, "x", "0"]), json!([9, "x", "0"])]).unwrap();

    let target = db.open(&["t"], "r1");
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    // Written out of order, because lanes are.
    let late = [json!([1, "x", "9"]), json!([2, "x", null]), json!([3, "x", "5"])];
    let early = [
        json!([1, "x", "10"]),  // highest, though not as text and not latest
        json!([1, "y", "1"]),   // another key
        json!([2, "x", "1"]),   // null loses
        json!([3, "x", "5.0"]), // a tie, and the later partition wins
    ];
    let n = write(&target, slot(0, 1, 0), &l, &late).unwrap()
        + write(&target, slot(0, 0, 0), &l, &early).unwrap();
    commit(&target, 0, true, &[n]).unwrap();
    assert_eq!(db.table("t"), ["1 x 10", "1 y 1", "2 x 1", "3 x 5", "9 x 0"]);

    // Without a cursor the last row wins, also within one batch.
    l.dedup_cursor = None;
    db.load("r2", &l, &[json!([1, "x", "7"]), json!([1, "x", "6"]), json!([1, "x", "5"])]).unwrap();
    assert_eq!(db.table("t")[0], "1 x 5");
}

#[test]
fn a_table_of_only_keys_can_be_merged() {
    let db = Db::new();
    let l = load(Merge, &[("id", Int64, false)], &["id"]);
    db.load("r1", &l, &[json!([1])]).unwrap();
    db.load("r2", &l, &[json!([1]), json!([2]), json!([2])]).unwrap();
    assert_eq!(db.table("t"), ["1", "2"]);
}

#[test]
fn changes_are_applied_in_sequence_across_lanes() {
    let db = Db::new();
    db.load("r0", &simple(Merge), &[json!([1, "a"]), json!([2, "b"]), json!([3, "c"])]).unwrap();
    let (l, target) = (changes(Merge), db.open(&["t"], "r1"));
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    let first = [
        json!([1, null, true, 20]), // deleted for good: only the key is there
        json!([2, "b3", false, 30]),
        json!([5, null, true, 11]), // never existed
        json!([6, "f", false, 40]),
    ];
    let second = [
        json!([1, "a2", false, 10]),
        json!([2, null, true, 25]), // deleted, then back
        json!([3, "c2", false, 12]),
        json!([6, null, true, 41]), // came and went
    ];
    let n = write(&target, slot(0, 0, 0), &l, &first).unwrap()
        + write(&target, slot(0, 1, 0), &l, &second).unwrap();
    commit(&target, 0, true, &[n]).unwrap();
    assert_eq!(db.table("t"), ["2 b3", "3 c2"]);
}

#[test]
fn appended_changes_are_a_history() {
    for direct in [false, true] {
        let db = Db::with(Switches { direct, ..Switches::default() });
        let l = changes(Append);
        db.load("r1", &l, &[json!([1, "a", false, 1]), json!([1, null, true, 2])]).unwrap();
        db.load("r2", &l, &[json!([1, "b", false, 3])]).unwrap();
        assert_eq!(db.table("t"), ["1 - 1 2", "1 a 0 1", "1 b 0 3"]);
        let schema = db.open(&["t"], "r3").status().unwrap().remove(0).schema.unwrap();
        assert!(schema.fields.iter().all(|f| !f.name.starts_with('_')), "{schema:?}");
        // Anything else would leave a table that is neither.
        for other in [simple(Append), simple(Merge), simple(Replace), changes(Merge)] {
            let e = db.load("r4", &other, &[]).unwrap_err();
            assert!(e.class == ErrorClass::Schema && e.message.contains("history"), "{e}");
        }
    }
    let db = Db::new();
    db.load("r1", &simple(Append), &[]).unwrap();
    assert_eq!(db.load("r2", &changes(Append), &[]).unwrap_err().class, ErrorClass::Schema);
}

#[test]
fn schema_changes_happen_with_the_data() {
    let old = [("id", Int32, false), ("gone", Text, false), ("n", Int32, true)];
    let new = [("id", Int64, false), ("n", NumericText, true), ("extra", Text, false)];
    let rows = [json!([1, "12345678901234567890", "e"]), json!([1i64 << 40, "7", "e"])];
    let after = |mode| match mode {
        Append => vec!["1 - 12345678901234567890 e", "1 x 1 -", "1099511627776 - 7 e", "2 x 2 -"],
        // An update leaves a column it does not have alone.
        Merge => vec!["1 x 12345678901234567890 e", "1099511627776 - 7 e", "2 x 2 -"],
        Replace => vec!["1 - 12345678901234567890 e", "1099511627776 - 7 e"],
    };
    for (mode, swap) in [(Append, false), (Merge, false), (Replace, false), (Replace, true)] {
        let db = Db::with(Switches { swap, direct: true, ..Switches::default() });
        let first = load(Append, &old, &["id"]);
        db.load("r1", &first, &[json!([1, "x", 1]), json!([2, "x", 2])]).unwrap();

        // Changes the plan did not allow are refused, before and after.
        let target = db.open(&["t"], "r2");
        let l = load(mode, &new, &["id"]);
        prepare(&target, std::slice::from_ref(&l)).unwrap();
        let before = db.everything();
        let done =
            write(&target, slot(0, 0, 0), &l, &rows).and_then(|n| commit(&target, 0, true, &[n]));
        assert_eq!(done.unwrap_err().class, ErrorClass::Schema, "{mode:?}");
        assert_eq!(db.everything(), before);
        drop(target);

        db.load("r3", &l, &rows).unwrap();
        assert_eq!(db.table("t"), after(mode), "{mode:?}");
        // Then the target is wider than the load.
        db.load("r4", &load(Append, &old, &[]), &[json!([5, "back", 5])]).unwrap();
        assert!(db.table("t").contains(&"5 back 5 -".to_string()));
        let types = db.rows("SELECT name, type FROM pragma_table_info('t')");
        assert_eq!(types, ["extra TEXT", "gone TEXT", "id INT8", "n TEXT_NUMERIC"]);
    }
}

#[test]
fn an_alter_planned_for_every_chunk_happens_once() {
    let db = Db::new();
    db.load("r1", &load(Append, &[("id", Int32, false)], &[]), &[json!([1])]).unwrap();
    let mut l = simple(Merge);
    let target = db.open(&["t"], "r2");
    l.alter = l.schema.changes_for(&target.status().unwrap()[0].schema.clone().unwrap()).unwrap();
    assert_eq!(l.alter.len(), 2);
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    for chunk in 0..3 {
        let n = write(&target, slot(0, 0, chunk), &l, &[json!([chunk, "v"])]).unwrap();
        commit(&target, chunk, chunk == 2, &[n]).unwrap();
        assert_eq!(db.table("t").len(), 2.max(chunk as usize + 1));
    }
}

#[test]
fn hostile_names_are_only_names() {
    let names = [
        "a.b",
        "SELECT",
        "x\"; DROP TABLE t; --",
        "Größe 表 🦀",
        "it's $1 ? :a",
        " ",
        "Mixed",
        "$2",
        "_elver_t.x",
        "%_",
    ];
    let columns = ["Id", "\"", "select", "a\"\"b", "naïve ß", "$1", "it's", "rowid", "t"];
    for direct in [false, true] {
        let db = Db::with(Switches { direct, swap: direct, ..Switches::default() });
        db.sql("CREATE TABLE t (keep); INSERT INTO t VALUES (1)");
        for name in names {
            let fields: Vec<_> = columns.iter().map(|c| (*c, Text, *c == "t")).collect();
            let row = |s: &str| json!(vec![s; columns.len()]);
            let steps = [(Append, 2), (Merge, 3), (Replace, 2), (Merge, 3)];
            for (run, (mode, expected)) in steps.into_iter().enumerate() {
                let target = db.open(&[name], &run.to_string());
                let mut l = load(mode, &fields, &columns[..3]);
                l.dedup_cursor = Some("a\"\"b".into());
                prepare(&target, std::slice::from_ref(&l)).unwrap();
                let rows = [row("in every load"), row(&format!("{mode:?}"))];
                let n = write(&target, slot(0, 0, 0), &l, &rows).unwrap();
                commit(&target, 0, true, &[n]).unwrap();
                assert!(target.status().unwrap()[0].last_commit.is_some());
                assert_eq!(db.table(name).len(), expected, "{name} {mode:?}");
            }
        }
        assert_eq!(db.table("t"), ["1"]);
        assert!(db.staging().is_empty());
    }
}

#[test]
fn names_the_database_would_mix_up_are_refused() {
    let db = Db::new();
    let class = |r: Result<SqlTarget<Sqlite>>| r.err().expect("refused").class;
    assert_eq!(class(db.try_open(&["Orders", "orders"], "r")), ErrorClass::Config);
    assert_eq!(class(db.try_open(&["_ETL_commits"], "r")), ErrorClass::Config);
    assert_eq!(class(db.try_open(&["_elver_stage_x"], "r")), ErrorClass::Config);
    for bad in ["", "nul\0", &"é".repeat(51)] {
        assert_eq!(class(db.try_open(&[bad], "r")), ErrorClass::Schema);
        let l = load(Append, &[(bad, Text, true)], &[]);
        assert_eq!(db.load("r", &l, &[]).unwrap_err().class, ErrorClass::Schema);
    }
    for clash in [["id", "ID"], ["id", "_ELVER_seq"]] {
        let l = load(Append, &clash.map(|c| (c, Text, true)), &[]);
        assert_eq!(db.load("r", &l, &[]).unwrap_err().class, ErrorClass::Schema);
    }
    // State must be found again if only the case changed.
    db.load("r1", &simple(Append), &[]).unwrap();
    assert!(db.open(&["T"], "r2").status().unwrap()[0].last_commit.is_some());
}

#[test]
fn targets_are_locked_in_one_order() {
    let db = Db::new();
    db.open(&["c", "a", "b"], "r");
    assert_eq!(db.switches.lock().unwrap().locked, ["a", "b", "c"]);
}

#[test]
fn null_keys_are_refused_not_dropped_or_duplicated() {
    let db = Db::new();
    let fields = [("a", Int64, true), ("b", Float64, true)];
    let l = load(Merge, &fields, &["a", "b"]);
    db.load("r0", &l, &[json!([1, 1.5])]).unwrap();
    let before = db.everything();
    // SQLite stores NaN as null, which only the database can tell.
    for bad in [json!([1, null]), json!([null, 1.0]), json!([1, "NaN"])] {
        let e = db.load("r1", &l, &[json!([2, 2.0]), bad]).unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData);
        assert!(e.message.contains("key column"), "{e}");
        assert_eq!(db.everything(), before);
    }
    // The others are found at once, not after hours of loading.
    let target = db.open(&["t"], "r1");
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    assert!(write(&target, slot(0, 0, 0), &l, &[json!([1, null])]).is_err());
    drop(target);
    // Elsewhere they are ordinary values.
    db.load("r2", &StreamLoad { mode: Append, ..l }, &[json!([null, null])]).unwrap();
    assert_eq!(db.table("t"), ["- -", "1 1.5"]);
}

#[test]
fn staging_of_dead_runs_is_cleared_but_only_for_locked_targets() {
    let db = Db::new();
    for name in ["t", "other"] {
        let target = db.open(&[name], "dead");
        prepare(&target, &[simple(Merge)]).unwrap();
        write(&target, slot(0, 0, 0), &simple(Merge), &[json!([1, "never"])]).unwrap();
        // Dropped without abort, like a crash.
    }
    assert_eq!(db.staging().len(), 2);
    let target = db.open(&["t"], "r2");
    assert_eq!(db.staging().len(), 1, "the other target may be loading right now");
    assert!(target.lookup("dead", 0).unwrap()[0].is_none());
    assert!(target.status().unwrap()[0].schema.is_none());
    drop(target);
    // Also if a run starts again under the same name.
    db.open(&["other"], "dead");
    assert!(db.staging().is_empty());
}

#[test]
fn abort_leaves_nothing_behind() {
    for direct in [false, true] {
        let db = Db::with(Switches { direct, ..Switches::default() });
        let target = db.open(&["t"], "r1");
        prepare(&target, &[simple(Append)]).unwrap();
        write(&target, slot(0, 0, 0), &simple(Append), &[json!([1, "a"])]).unwrap();
        target.abort();
        assert!(db.staging().is_empty());
        assert!(db.rows("SELECT name FROM sqlite_schema WHERE name = 't'").is_empty());
        assert!(commit(&target, 0, true, &[1]).is_err());
    }
}

/// Loads `loads` as one chunk after an earlier run, with every statement failing in turn.
fn fail_everywhere(switches: Switches, loads: &[StreamLoad], rows: &[Rows], chunks: u32) {
    let names = &["t", "u"][..loads.len()];
    for step in 0.. {
        let db = Db::with(switches.clone());
        let first = [json!([1, "old"]), json!([2, "old"])];
        let target = db.open(names, "r0");
        let old: Vec<_> = names.iter().map(|_| simple(Append)).collect();
        prepare(&target, &old).unwrap();
        for (i, old) in (0..).zip(&old) {
            write(&target, slot(i, 0, 0), old, &first).unwrap();
        }
        commit(&target, 0, true, &vec![2; names.len()]).unwrap();
        drop(target);

        let target = db.open(names, "r1");
        prepare(&target, loads).unwrap();
        let mut counts = vec![];
        for chunk in 0..chunks {
            counts = (0..loads.len())
                .map(|i| write(&target, slot(i as u32, 0, chunk), &loads[i], rows[i]).unwrap())
                .collect::<Vec<_>>();
            if chunk + 1 < chunks {
                commit(&target, chunk, false, &counts).unwrap();
            }
        }
        let last = chunks - 1;
        let before = db.everything();
        db.set(|s| s.fail_after = Some(step));
        let done = commit(&target, last, true, &counts);
        db.set(|s| s.fail_after = None);
        let Err(e) = done else {
            assert!(target.lookup("r1", last).unwrap().iter().all(Option::is_some));
            assert!(db.staging().is_empty());
            assert!(step > 4, "only {step} steps can fail");
            return;
        };
        assert_eq!(db.everything(), before, "step {step} changed something");
        let expected = target.lookup("r1", last).unwrap();
        assert!(expected.iter().all(Option::is_none));
        // The connector survived, so the staged rows are still good.
        let again = commit(&target, last, true, &counts);
        assert!(again.is_ok(), "step {step}: {e}, then {:?}", again.err());
        assert_ne!(db.everything(), before);
    }
}

#[test]
fn a_failure_at_any_step_changes_nothing() {
    let rows = [json!([2, "new"]), json!([3, "new"]), json!([3, "newer"])];
    let changed = [json!([2, null, true, 1]), json!([3, "new", false, 2])];
    let wider = |mode| {
        let mut l = load(mode, &[("id", Int64, true), ("v", Text, true)], &["id"]);
        l.alter = vec![SchemaChange::AllowNull { column: "id".into() }];
        l
    };
    let go = |switches: &Switches, loads: &[StreamLoad], rows: &[Rows], chunks| {
        fail_everywhere(switches.clone(), loads, rows, chunks);
    };
    let (plain, swap) = (Switches::default(), Switches { swap: true, ..Switches::default() });
    let direct = Switches { direct: true, ..Switches::default() };
    go(&plain, &[simple(Append)], &[&rows], 1);
    go(&plain, &[wider(Append)], &[&rows], 1);
    go(&plain, &[simple(Merge)], &[&rows], 1);
    go(&plain, &[wider(Merge)], &[&rows], 2);
    go(&plain, &[changes(Merge)], &[&changed], 1);
    for s in [&plain, &swap] {
        go(s, &[simple(Replace)], &[&rows], 1);
        go(s, &[wider(Replace)], &[&rows], 1);
        go(s, &[simple(Replace)], &[&rows], 3);
    }
    go(&plain, &[simple(Merge), simple(Replace)], &[&rows, &rows], 1);
    // Rows written directly are gone after a failure, and must not be reported as loaded.
    let db = Db::with(direct);
    for step in 0..2 {
        let (l, target) = (simple(Append), db.open(&["t"], "r"));
        prepare(&target, std::slice::from_ref(&l)).unwrap();
        let n = write(&target, slot(0, 0, 0), &l, &rows).unwrap();
        db.set(|s| s.fail_after = Some(step));
        assert!(commit(&target, 0, true, &[n]).is_err());
        db.set(|s| s.fail_after = None);
        assert!(db.rows("SELECT name FROM sqlite_schema WHERE name = 't'").is_empty());
        assert!(commit(&target, 0, true, &[n]).is_err(), "the rows are gone");
        assert!(target.lookup("r", 0).unwrap()[0].is_none());
    }
}

#[test]
fn a_failure_before_the_commit_is_harmless_too() {
    let db = Db::with(Switches { direct: true, ..Switches::default() });
    let l = simple(Append);
    // Taking the lock, with the staging of a dead run to clear.
    let dead = db.open(&["t"], "dead");
    prepare(&dead, &[simple(Merge)]).unwrap();
    write(&dead, slot(0, 0, 0), &simple(Merge), &[json!([1, "never"])]).unwrap();
    drop(dead);
    let mut steps = 0..;
    let target = loop {
        db.set(|s| s.fail_after = steps.next());
        match db.try_open(&["t"], "r1") {
            Ok(target) => break target,
            Err(e) => assert_eq!(e.class, ErrorClass::Transient),
        }
    };
    assert!(steps.next() > Some(3) && db.staging().is_empty());
    // Opening the transaction of a direct append.
    db.set(|s| s.fail_after = None);
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    for step in 0..3 {
        db.set(|s| s.fail_after = Some(step));
        assert!(write(&target, slot(0, 0, 0), &l, &[]).is_err());
    }
    db.set(|s| s.fail_after = None);
    write(&target, slot(0, 0, 0), &l, &[json!([1, "a"])]).unwrap();
    commit(&target, 0, true, &[1]).unwrap();
    assert_eq!(db.table("t"), ["1 a"]);
}

#[test]
fn an_unknown_commit_is_reported_and_can_be_looked_up() {
    for (applied, rollback_fails) in [(true, false), (true, true), (false, false), (false, true)] {
        let db = Db::new();
        let target = db.open(&["t"], "r1");
        prepare(&target, &[simple(Append)]).unwrap();
        write(&target, slot(0, 0, 0), &simple(Append), &[json!([1, "a"])]).unwrap();
        db.set(|s| (s.commit, s.rollback_fails) = (Some(applied), rollback_fails));
        let e = commit(&target, 0, true, &[1]).unwrap_err();
        assert_eq!(e.class, ErrorClass::CommitUnknown);
        // This connection may still see its own uncommitted receipt, so it must not answer.
        match target.lookup("r1", 0) {
            Err(e) => assert!(rollback_fails && e.class == ErrorClass::Transient),
            Ok(found) => assert!(!rollback_fails && found[0].is_some() == applied),
        }
        drop(target);
        db.set(|s| (s.commit, s.rollback_fails) = (None, false));
        assert_eq!(db.open(&["t"], "r2").lookup("r1", 0).unwrap()[0].is_some(), applied);
        assert_eq!(
            db.rows("SELECT * FROM sqlite_schema WHERE name = 't'").len(),
            usize::from(applied)
        );
    }
}

#[test]
fn a_wrong_count_or_a_second_commit_is_refused() {
    for direct in [false, true] {
        let db = Db::with(Switches { direct, ..Switches::default() });
        let l = simple(Append);
        let target = db.open(&["t"], "r1");
        prepare(&target, std::slice::from_ref(&l)).unwrap();
        for wrong in [1, 3] {
            write(&target, slot(0, 0, wrong), &l, &[json!([1, "a"]), json!([2, "b"])]).unwrap();
            let e = commit(&target, wrong, true, &[wrong.into()]).unwrap_err();
            assert!(e.message.contains("rows expected"), "{e}");
        }
        drop(target);
        db.load("r1", &l, &[json!([1, "a"])]).unwrap();
        let before = db.everything();
        assert_eq!(db.load("r1", &l, &[json!([1, "a"])]).unwrap_err().class, ErrorClass::BadData);
        assert_eq!(db.everything(), before);
    }
}

#[test]
fn a_reported_count_must_match_and_never_stands_for_the_keys_of_a_merge() {
    let rows = [json!([1, "a"]), json!([2, "b"])];
    for mode in [WriteMode::Append, WriteMode::Replace, WriteMode::Merge] {
        let db = Db::new();
        db.set(|s| s.staged = Some(3));
        let done = db.load("wrong", &simple(mode), &rows);
        if mode == WriteMode::Merge {
            done.unwrap();
            continue;
        }
        let e = done.unwrap_err();
        assert!(e.message.contains("2 rows expected, 3 staged"), "{e}");
        assert!(!db.everything().iter().any(|t| t.starts_with("t")));
        db.set(|s| s.staged = Some(2));
        db.load("right", &simple(mode), &rows).unwrap();
        assert_eq!(db.table("t"), ["1 a", "2 b"]);
    }
}

#[test]
fn a_column_that_allowed_null_still_does_after_a_replace() {
    for swap in [false, true] {
        let db = Db::with(Switches { swap, ..Switches::default() });
        let load =
            |v_nullable| load(Replace, &[("id", Int64, false), ("v", Text, v_nullable)], &[]);
        db.load("r1", &load(true), &[json!([1, "old"])]).unwrap();
        db.load("r2", &load(false), &[json!([2, "new"])]).unwrap();
        assert_eq!(db.table("t"), ["2 new"]);
        let not_null = db.rows("SELECT name, \"notnull\" FROM pragma_table_info('t')");
        assert_eq!(not_null, ["id 1", "v 0"], "swap: {swap}");
    }
}

#[test]
fn a_chunked_replace_appears_only_at_the_end() {
    for swap in [false, true] {
        let db = Db::with(Switches { swap, ..Switches::default() });
        db.load("r0", &simple(Append), &[json!([9, "old"])]).unwrap();
        let l = simple(Replace);
        let chunk = |target: &SqlTarget<Sqlite>, n: u32, last| {
            prepare(target, std::slice::from_ref(&l)).unwrap();
            let rows = write(target, slot(0, 0, n), &l, &[json!([n, "new"])]).unwrap();
            commit(target, n, last, &[rows]).map(drop)
        };
        let target = db.open(&["t"], "r1");
        for n in 0..2 {
            chunk(&target, n, false).unwrap();
            assert_eq!(db.table("t"), ["9 old"]);
        }
        // A crash with half a chunk staged. The same run goes on after its last receipt.
        write(&target, slot(0, 0, 2), &l, &[json!([7, "half"])]).unwrap();
        drop(target);
        let target = db.open(&["t"], "r1");
        assert_eq!(target.status().unwrap()[0].last_commit.as_ref().unwrap().chunk, 1);
        chunk(&target, 2, true).unwrap();
        assert_eq!(db.table("t"), ["0 new", "1 new", "2 new"]);
        assert!(db.staging().is_empty());
        drop(target);

        // If another run came in between, the first chunks are gone, and that is noticed.
        chunk(&db.open(&["t"], "r2"), 0, false).unwrap();
        db.open(&["t"], "r3");
        assert!(db.staging().is_empty());
        let e = chunk(&db.open(&["t"], "r2"), 1, true).unwrap_err();
        assert!(e.message.contains("start it again"), "{e}");
        assert_eq!(db.table("t").len(), 3);
    }
}

#[test]
fn a_replace_may_have_more_chunks_than_receipts_are_kept() {
    let db = Db::new();
    let (l, target) = (simple(Replace), db.open(&["t"], "r1"));
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    for chunk in 0..=120 {
        write(&target, slot(0, 0, chunk), &l, &[json!([chunk, "a"])]).unwrap();
        commit(&target, chunk, chunk == 120, &[1]).unwrap();
    }
    assert_eq!(db.table("t").len(), 121);
    drop(target);
    db.load("r2", &l, &[]).unwrap();
    assert_eq!(db.rows("SELECT count(*) FROM _etl_commits"), ["100"]);
}

#[test]
fn a_chunk_lost_from_a_replace_is_noticed() {
    let db = Db::new();
    let (l, target) = (simple(Replace), db.open(&["t"], "r1"));
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    let n = write(&target, slot(0, 0, 0), &l, &[json!([1, "a"]), json!([2, "b"])]).unwrap();
    commit(&target, 0, false, &[n]).unwrap();
    assert!(commit(&target, 2, true, &[0]).unwrap_err().message.contains("start it again"));
    for table in db.staging() {
        db.sql(&format!("DELETE FROM {} WHERE id = 1", quote(&table)));
    }
    assert!(commit(&target, 1, true, &[0]).unwrap_err().message.contains("rows expected"));
}

#[test]
fn an_empty_load_still_counts() {
    let db = Db::new();
    db.load("r0", &simple(Append), &[json!([1, "a"])]).unwrap();
    for (run, mode, left) in [("r1", Append, 1), ("r2", Merge, 1), ("r3", Replace, 0)] {
        // Not even one lane was opened.
        let target = db.open(&["t"], run);
        prepare(&target, &[simple(mode)]).unwrap();
        commit(&target, 0, true, &[0]).unwrap();
        assert!(target.lookup(run, 0).unwrap()[0].is_some());
        assert_eq!(db.table("t").len(), left);
    }
}

#[test]
fn a_direct_append_is_invisible_until_its_chunk_commits() {
    let db = Db::with(Switches { direct: true, ..Switches::default() });
    let (l, target) = (simple(Append), db.open(&["t"], "r1"));
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    for chunk in 0..2 {
        let before = db.everything();
        write(&target, slot(0, 0, chunk), &l, &[json!([chunk, "a"])]).unwrap();
        write(&target, slot(0, 1, chunk), &l, &[json!([chunk, "b"])]).unwrap();
        assert_eq!(db.everything(), before);
        assert!(db.staging().is_empty(), "it was staged after all");
        // Otherwise the rows of one chunk would commit with the state of another.
        assert!(write(&target, slot(0, 0, chunk + 1), &l, &[]).is_err());
        commit(&target, chunk, chunk == 1, &[2]).unwrap();
        assert_eq!(db.table("t").len(), 2 * (chunk as usize + 1));
    }
}

#[test]
fn a_group_commits_together() {
    let db = Db::with(Switches { direct: true, ..Switches::default() });
    let loads = [simple(Append), simple(Merge)];
    let target = db.open(&["b", "a"], "r1");
    prepare(&target, &loads).unwrap();
    write(&target, slot(0, 0, 0), &loads[0], &[json!([1, "b"])]).unwrap();
    write(&target, slot(1, 0, 0), &loads[1], &[json!([1, "a"]), json!([2, "a"])]).unwrap();
    // The second count is wrong, so the first must not appear either.
    assert!(commit(&target, 0, true, &[1, 1]).is_err());
    assert!(db.rows("SELECT name FROM sqlite_schema WHERE name IN ('a', 'b')").is_empty());
    let receipts = commit(&target, 0, true, &[1, 2]).unwrap();
    let found: Vec<_> = target.lookup("r1", 0).unwrap().into_iter().flatten().collect();
    assert_eq!(found, receipts);
    assert_eq!((db.table("b").len(), db.table("a").len()), (1, 2));
}

// ---- Where changing a table ends the transaction

#[test]
fn what_holds_in_one_transaction_holds_with_separate_ddl() {
    SEPARATE.set(true);
    every_mode_loads_and_leaves_a_receipt();
    old_receipts_and_their_states_are_forgotten();
    state_belongs_to_one_pipeline();
    merge_keeps_one_row_per_key();
    a_table_of_only_keys_can_be_merged();
    changes_are_applied_in_sequence_across_lanes();
    appended_changes_are_a_history();
    an_alter_planned_for_every_chunk_happens_once();
    schema_changes_happen_with_the_data();
    hostile_names_are_only_names();
    null_keys_are_refused_not_dropped_or_duplicated();
    staging_of_dead_runs_is_cleared_but_only_for_locked_targets();
    abort_leaves_nothing_behind();
    a_wrong_count_or_a_second_commit_is_refused();
    a_reported_count_must_match_and_never_stands_for_the_keys_of_a_merge();
    a_column_that_allowed_null_still_does_after_a_replace();
    a_chunked_replace_appears_only_at_the_end();
    a_replace_may_have_more_chunks_than_receipts_are_kept();
    a_chunk_lost_from_a_replace_is_noticed();
    an_empty_load_still_counts();
    a_group_commits_together();
}

/// Loads into the tables `t`, `u` and so on, as a runner would.
struct Scenario {
    switches: Switches,
    loads: Vec<StreamLoad>,
    rows: Vec<Vec<Value>>,
    chunks: u32,
    /// The tables that are there before, with two rows.
    old: Vec<&'static str>,
}

const NAMES: [&str; 3] = ["t", "u", "v"];

impl Scenario {
    fn names(&self) -> &'static [&'static str] {
        &NAMES[..self.loads.len()]
    }

    fn before(&self) -> Db {
        let db = Db::with(Switches { separate: true, ..self.switches.clone() });
        for name in &self.old {
            let i = NAMES.iter().position(|n| n == name).unwrap();
            let load = StreamLoad { changes: self.loads[i].changes, ..simple(Append) };
            let load = StreamLoad { changes: load.changes && self.loads[i].mode == Append, ..load };
            let target = db.open(&[name], "r0");
            prepare(&target, std::slice::from_ref(&load)).unwrap();
            let row = |id: i64| match load.changes {
                true => json!([id, "old", false, id]),
                false => json!([id, "old"]),
            };
            let n = write(&target, slot(0, 0, 0), &load, &[row(1), row(2)]).unwrap();
            commit(&target, 0, true, &[n]).unwrap();
        }
        db
    }

    /// Goes on after the newest receipt of this run. Returns how many chunks were committed for
    /// certain, and how it ended.
    fn run(&self, db: &Db, run: &str) -> (u32, Result<()>) {
        let mut done = 0;
        let result = self.try_run(db, run, &mut done);
        (done, result)
    }

    fn try_run(&self, db: &Db, run: &str, done: &mut u32) -> Result<()> {
        let target = db.try_open(self.names(), run)?;
        let status = target.status()?;
        let newest = status[0].last_commit.as_ref().filter(|r| r.run_id == run);
        *done = newest.map_or(0, |r| r.chunk + 1);
        if newest.is_some_and(|r| r.last) {
            return Ok(());
        }
        let mut loads = self.loads.clone();
        for (load, status) in loads.iter_mut().zip(status) {
            if let Some(now) = status.schema {
                load.alter = load.schema.changes_for(&now)?;
            }
        }
        prepare(&target, &loads)?;
        for chunk in *done..self.chunks {
            let mut counts = vec![];
            for (i, load) in loads.iter().enumerate() {
                counts.push(match &self.rows[i][..] {
                    [] => 0,
                    rows => write(&target, slot(i as u32, 0, chunk), load, rows)?,
                });
            }
            let last = chunk + 1 == self.chunks;
            commit(&target, chunk, last, &counts).or_else(|e| {
                // One that promises that nothing changed can be tried again.
                let refused = db.switches.lock().unwrap().fault == Fault::Refused
                    && e.class != ErrorClass::CommitUnknown;
                if refused {
                    commit(&target, chunk, last, &counts)
                } else {
                    Err(e)
                }
            })?;
            *done += 1;
        }
        Ok(())
    }

    /// What readers see. Tables without rows and columns with nulls may come before their time.
    fn seen(&self, db: &Db) -> Vec<Vec<String>> {
        let rows = |name: &&str| {
            let found = format!("SELECT name FROM sqlite_schema WHERE name = '{name}'");
            let rows = if db.rows(&found).is_empty() { vec![] } else { db.table(name) };
            rows.iter().map(|r| r.trim_end_matches(" -").to_string()).collect()
        };
        self.names().iter().map(rows).collect()
    }

    fn receipts(&self, db: &Db) -> Vec<String> {
        db.rows(
            "SELECT pipeline, target, run_id, chunk, last, \"rows\", state FROM _etl_commits \
             WHERE run_id <> 'other'",
        )
    }

    /// The contents after each chunk, and the receipts at the end.
    fn expected(&self) -> (Vec<Vec<Vec<String>>>, Vec<String>) {
        let db = self.before();
        let mut seen = vec![self.seen(&db)];
        for chunks in 1..=self.chunks {
            let target = db.open(self.names(), "r1");
            let mut loads = self.loads.clone();
            for (load, status) in loads.iter_mut().zip(target.status().unwrap()) {
                if let Some(now) = status.schema {
                    load.alter = load.schema.changes_for(&now).unwrap();
                }
            }
            prepare(&target, &loads).unwrap();
            let write = |(i, load): (usize, &StreamLoad)| match &self.rows[i][..] {
                [] => 0,
                rows => write(&target, slot(i as u32, 0, chunks - 1), load, rows).unwrap(),
            };
            let counts: Vec<_> = loads.iter().enumerate().map(write).collect();
            commit(&target, chunks - 1, chunks == self.chunks, &counts).unwrap();
            seen.push(self.seen(&db));
        }
        self.nothing_left(&db);
        (seen, self.receipts(&db))
    }

    fn nothing_left(&self, db: &Db) {
        assert!(db.staging().is_empty(), "{:?}", db.staging());
        assert!(db.table("_etl_pending").is_empty());
    }

    /// Lets every statement fail in turn, also those of the run that then puts things right, and
    /// looks at what is there each time. Returns how many there were.
    fn survives(&self, faults: &[Fault]) -> u32 {
        let (seen, receipts) = self.expected();
        assert_ne!(seen[0], seen[self.chunks as usize]);
        let mut steps = 0;
        for fault in faults {
            for step in 0.. {
                let at = format!("{fault:?} at {step}");
                let db = self.before();
                db.set(|s| (s.fail_after, s.fault) = (Some(step), *fault));
                let (done, result) = self.run(&db, "r1");
                let hit = db.switches.lock().unwrap().fail_after.is_none_or(|n| n == 0);
                db.set(|s| s.fail_after = None);
                let now = self.seen(&db);
                match &result {
                    Ok(()) => assert_eq!(now, seen[self.chunks as usize], "{at}"),
                    // Either all of the next chunk is there or nothing of it.
                    Err(e) if e.class == ErrorClass::CommitUnknown => {
                        let next = [&seen[done as usize], &seen[done as usize + 1]];
                        assert!(next.contains(&&now), "{at}: {now:?}");
                    }
                    Err(e) => {
                        assert_eq!(e.class, ErrorClass::Transient, "{at}: {e}");
                        assert_eq!(now, seen[done as usize], "{at}");
                    }
                }
                self.recover(&db, &seen, &receipts, step, &at);
                if !hit {
                    assert!(result.is_ok());
                    steps = steps.max(step);
                    break;
                }
            }
        }
        steps
    }

    fn recover(
        &self,
        db: &Db,
        seen: &[Vec<Vec<String>>],
        receipts: &[String],
        step: u32,
        at: &str,
    ) {
        let now = self.seen(db);
        // Two more runs die while they take the lock, each time at another statement.
        for step in [step % 19, step * 7 % 19] {
            db.set(|s| (s.fail_after, s.fault) = (Some(step), Fault::Lost));
            let _ = db.try_open(self.names(), "r1").map(drop);
            db.set(|s| s.fail_after = None);
            assert_eq!(self.seen(db), now, "{at}, then {step}");
        }
        assert_eq!(now, seen[self.committed(db, at)], "{at}");
        let (_, result) = self.run(db, "r1");
        result.unwrap_or_else(|e| panic!("{at}, then {e}"));
        assert_eq!(self.seen(db), seen[self.chunks as usize], "{at}");
        assert_eq!(self.receipts(db), receipts, "{at}");
        self.nothing_left(db);
    }

    /// How many chunks have receipts, which must be the case for all tables or for none.
    fn committed(&self, db: &Db, at: &str) -> usize {
        let target = db.open(self.names(), "r1");
        let has_receipts = |chunk: &u32| {
            let found = target.lookup("r1", *chunk).unwrap();
            let all = found.iter().all(Option::is_some);
            assert!(all || found.iter().all(Option::is_none), "{at}: {found:?}");
            all
        };
        (0..self.chunks).take_while(has_receipts).count()
    }
}

fn scenario(loads: &[StreamLoad], old: &[&'static str]) -> Scenario {
    let row = |load: &StreamLoad, id: i64, text: &str, n: i64| {
        let mut row = vec![json!(id), json!(text)];
        row.extend((load.schema.fields.len() == 3).then(|| json!(text)));
        row.extend(load.changes.then(|| json!(text == "gone")));
        row.extend(load.changes.then(|| json!(n)));
        Value::Array(row)
    };
    let rows = |l: &StreamLoad| {
        vec![row(l, 2, "new", 1), row(l, 3, "new", 2), row(l, 1, "gone", 3), row(l, 3, "newer", 4)]
    };
    Scenario {
        switches: Switches::default(),
        rows: loads.iter().map(rows).collect(),
        loads: loads.to_vec(),
        chunks: 1,
        old: old.to_vec(),
    }
}

/// Another type, a new column, and nulls where there were none.
fn wider(mode: WriteMode) -> StreamLoad {
    load(mode, &[("id", Int64, false), ("v", Text, true), ("more", Text, true)], &["id"])
}

const FAULTS: [Fault; 3] = [Fault::Dead, Fault::Lost, Fault::Refused];

#[test]
fn separate_ddl_survives_a_failure_anywhere_for_one_table() {
    for old in [&["t"][..], &[]] {
        for l in [simple(Append), simple(Merge), changes(Merge), changes(Append)] {
            let steps = scenario(&[l], old).survives(&FAULTS);
            assert!(steps > 20, "only {steps} steps");
        }
        for l in [wider(Append), wider(Merge), wider(Replace), simple(Replace)] {
            scenario(&[l], old).survives(&FAULTS);
        }
    }
}

#[test]
fn separate_ddl_survives_a_failure_anywhere_in_a_swap() {
    let swap = Switches { swap: true, ..Switches::default() };
    let old = [&["t"][..], &["t", "u"], &[], &["u"]];
    for (old, with) in old.into_iter().zip([Replace, Replace, Replace, Append]) {
        let two = scenario(&[simple(Replace), simple(with)], old);
        let steps = Scenario { switches: swap.clone(), ..two }.survives(&FAULTS);
        assert!(steps > 40, "only {steps} steps");
    }
    Scenario { switches: swap, ..scenario(&[simple(Replace)], &["t"]) }.survives(&FAULTS);
}

#[test]
fn separate_ddl_survives_a_failure_anywhere_in_chunks() {
    // Rows written directly are gone after a failure, so nothing can be tried again.
    let direct = Switches { direct: true, ..Switches::default() };
    let straight = scenario(&[simple(Append)], &["t"]);
    Scenario { switches: direct, chunks: 2, ..straight }.survives(&FAULTS[..2]);
    for swap in [false, true] {
        for (l, old) in [
            (simple(Replace), &["t"][..]),
            (simple(Replace), &[]),
            (wider(Replace), &["t"]),
            (simple(Append), &[]),
            (simple(Merge), &["t"]),
        ] {
            let switches = Switches { swap, ..Switches::default() };
            Scenario { switches, chunks: 3, ..scenario(&[l], old) }.survives(&FAULTS);
        }
    }
}

#[test]
fn separate_ddl_survives_a_failure_anywhere_with_rejected_rows() {
    let errors = StreamLoad { errors: true, ..simple(Append) };
    for (mode, direct) in [(Replace, false), (Append, false), (Append, true)] {
        for old in [&["t"][..], &["t", "u"], &[]] {
            for (chunks, rejected) in [(1, false), (1, true), (2, false)] {
                let mut s = scenario(&[simple(mode), errors.clone()], old);
                s.switches = Switches { direct, swap: true, ..Switches::default() };
                s.chunks = chunks;
                if !rejected {
                    s.rows[1] = vec![];
                }
                s.survives(&FAULTS[..1]);
            }
        }
    }
}

#[test]
fn another_pipeline_settles_what_a_dead_one_left() {
    let swap = Switches { swap: true, ..Switches::default() };
    let two = scenario(&[simple(Replace), simple(Append)], &["t"]);
    let chunks = Scenario { chunks: 2, ..scenario(&[simple(Replace)], &["t"]) };
    for s in [two, chunks] {
        let s = Scenario { switches: swap.clone(), ..s };
        let (seen, _) = s.expected();
        let mut committed = 0;
        for step in 0.. {
            let db = s.before();
            db.set(|s| (s.fail_after, s.fault) = (Some(step), Fault::Lost));
            let (_, result) = s.run(&db, "r1");
            db.set(|s| s.fail_after = None);
            if result.is_ok() {
                break;
            }
            // It only takes one of the tables.
            let other = db.open_as("other", &["t"], "r9").unwrap();
            assert!(other.status().unwrap()[0].last_commit.is_none());
            drop(other);
            assert_eq!(db.rows("SELECT * FROM _etl_pending WHERE owner = 't'"), [""; 0]);
            let done = s.committed(&db, &step.to_string());
            assert_eq!(s.seen(&db), seen[done], "at {step}");
            committed += u32::from(done == s.chunks as usize);
            // What was collected is gone, so an unfinished replace has to start again.
            let (_, again) = s.run(&db, "r1");
            if let Err(e) = again {
                assert!(s.chunks > 1 && done == 1 && e.message.contains("start it again"), "{e}");
                s.run(&db, "r2").1.unwrap();
            }
            assert_eq!(s.seen(&db), seen[s.chunks as usize]);
            s.nothing_left(&db);
        }
        assert!(committed > 5, "the rename was hardly ever done before");
    }
}

/// A replace of `t` and `u` where the answer to the rename did not come.
fn cut_off(applied: bool) -> Db {
    let s = scenario(&[simple(Replace), simple(Replace)], &["t", "u"]);
    let switches = Switches { swap: true, ..Switches::default() };
    let s = Scenario { switches, ..s };
    let db = s.before();
    db.set(|s| s.publish = Some(applied));
    let target = db.open(&["t", "u"], "r1");
    prepare(&target, &s.loads).unwrap();
    for i in 0..2 {
        write(&target, slot(i, 0, 0), &s.loads[0], &[json!([5, "new"])]).unwrap();
    }
    let e = commit(&target, 0, true, &[1, 1]).unwrap_err();
    assert_eq!(e.class, ErrorClass::CommitUnknown);
    // This connection has no receipt, but cannot say that there is none.
    assert_eq!(target.lookup("r1", 0).unwrap_err().class, ErrorClass::Transient);
    assert_eq!(target.status().unwrap_err().class, ErrorClass::Transient);
    db
}

#[test]
fn an_unknown_rename_is_reported_and_can_be_looked_up() {
    for applied in [false, true] {
        let db = cut_off(applied);
        let target = db.open(&["t", "u"], "r1");
        let found = target.lookup("r1", 0).unwrap();
        assert!(found.iter().all(|r| r.is_some() == applied));
        for name in ["t", "u"] {
            assert_eq!(db.table(name) == ["5 new"], applied);
        }
        assert!(db.staging().is_empty() && db.table("_etl_pending").is_empty());
    }
}

#[test]
fn a_table_changed_before_its_commit_was_recorded_is_reported() {
    let db = cut_off(true);
    db.sql("DROP TABLE u");
    for _ in 0..2 {
        let e = db.try_open(&["t", "u"], "r1").err().unwrap();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(e.message.contains("table u was loaded together with t"), "{e}");
    }
    // As the message says.
    db.sql("DROP TABLE t");
    let target = db.open(&["t", "u"], "r1");
    assert_eq!(target.lookup("r1", 0).unwrap(), [None, None]);
}

#[test]
fn a_chunk_is_never_renamed_into_place_twice() {
    let db = Db::with(Switches { separate: true, swap: true, ..Switches::default() });
    db.load("r1", &simple(Replace), &[json!([1, "a"])]).unwrap();
    let before = db.everything();
    let e = db.load("r1", &simple(Replace), &[json!([1, "b"])]).unwrap_err();
    assert!(e.class == ErrorClass::BadData && e.message.contains("already committed"), "{e}");
    assert_eq!(db.everything(), before);
}

#[test]
fn a_new_table_has_its_key_before_its_rows() {
    let db = Db::with(Switches { separate: true, ..Switches::default() });
    db.load("r1", &simple(Merge), &[json!([1, "a"]), json!([1, "b"])]).unwrap();
    assert_eq!(db.table("t"), ["1 b"]);
    assert_eq!(db.rows("SELECT name FROM pragma_table_info('t') WHERE pk > 0"), ["id"]);
}

#[test]
fn a_direct_append_never_commits_without_its_receipt() {
    let db = Db::with(Switches { separate: true, direct: true, ..Switches::default() });
    db.load("r1", &simple(Append), &[json!([1, "a"])]).unwrap();
    let loads = [simple(Append), StreamLoad { errors: true, ..simple(Append) }];
    let target = db.open(&["t", "u"], "r2");
    prepare(&target, &loads).unwrap();
    let mut lane = target.writer(slot(0, 0, 0), &Cancel::default()).unwrap();
    lane.write(batch(&convert::to_arrow(&loads[0].schema), &[json!([2, "b"])])).unwrap();
    lane.finish().unwrap();
    // To make it again would commit the rows that are in the other one by now.
    db.set(|s| s.gone = Some("u".into()));
    let e = commit(&target, 0, true, &[1, 0]).unwrap_err();
    assert!(e.class == ErrorClass::Transient && e.message.contains("table u"), "{e}");
    assert_eq!(db.table("t"), ["1 a"]);
}

#[test]
fn a_replace_does_not_guess_where_its_first_chunk_is() {
    let db = Db::new();
    let (l, target) = (simple(Replace), db.open(&["t"], "r1"));
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    let n = write(&target, slot(0, 0, 0), &l, &[json!([1, "a"])]).unwrap();
    commit(&target, 0, false, &[n]).unwrap();
    drop(target);
    let table = db.staging().remove(0);
    db.sql(&format!("CREATE TABLE {} AS SELECT * FROM {table}", quote(&format!("{table}x"))));
    let target = db.open(&["t"], "r1");
    assert!(db.staging().is_empty());
    prepare(&target, std::slice::from_ref(&l)).unwrap();
    assert!(commit(&target, 1, true, &[0]).unwrap_err().message.contains("start it again"));
}

#[test]
fn a_last_chunk_that_changed_since_it_was_collected_is_not_used() {
    let switches = Switches { swap: true, separate: true, ..Switches::default() };
    for same in [true, false] {
        let db = Db::with(switches.clone());
        let l = simple(Replace);
        let write = |target: &SqlTarget<Sqlite>, chunk, rows: Rows| {
            prepare(target, std::slice::from_ref(&l)).unwrap();
            write(target, slot(0, 0, chunk), &l, rows).unwrap()
        };
        let target = db.open(&["t"], "r1");
        let n = write(&target, 0, &[json!([1, "a"])]);
        commit(&target, 0, false, &[n]).unwrap();
        let n = write(&target, 1, &[json!([2, "b"])]);
        // The rows are with those of the first chunk, but the table does not take its place.
        for step in 0.. {
            db.set(|s| (s.fail_after, s.fault) = (Some(step), Fault::Refused));
            commit(&target, 1, true, &[n]).unwrap_err();
            if !db.table("_etl_pending").is_empty() {
                break;
            }
        }
        drop(target);
        db.set(|s| s.fail_after = None);
        let target = db.open(&["t"], "r1");
        if same {
            // Read again, and other values meanwhile, but the same rows by what the state says.
            let n = write(&target, 1, &[json!([2, "c"])]);
            commit(&target, 1, true, &[n]).unwrap();
            assert_eq!(db.table("t"), ["1 a", "2 b"]);
        } else {
            let n = write(&target, 1, &[json!([2, "b"]), json!([3, "c"])]);
            let e = commit(&target, 1, true, &[n]).unwrap_err();
            assert!(e.message.contains("start it again"), "{e}");
            assert!(db.rows("SELECT name FROM sqlite_schema WHERE name = 't'").is_empty());
        }
    }
}

/// Only what every dialect must say. The rest is what a new connector starts with.
#[derive(Default)]
struct Plain {
    statements: Vec<String>,
    broken: bool,
}

impl Dialect for Plain {
    fn execute(&mut self, sql: &str, _: &[&str]) -> Result<()> {
        self.statements.push(sql.into());
        match self.broken {
            true => Err(Error::new(ErrorClass::Transient, "connection lost")),
            false => Ok(()),
        }
    }
    fn query(&mut self, _: &str, _: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        Ok(vec![])
    }
    fn lock(&mut self, _: &[Table]) -> Result<()> {
        Ok(())
    }
    fn type_name(&self, ty: &ColumnType) -> String {
        format!("{ty:?}").to_uppercase()
    }
    fn describe(&mut self, _: &Table) -> Result<Option<Schema>> {
        Ok(None)
    }
    fn tables(&mut self, _: &Table) -> Result<Vec<Table>> {
        Ok(vec![])
    }
    fn writer(&mut self, _: &Stage, _: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        Err(Error::fatal("nothing is written here"))
    }
}

#[test]
fn a_dialect_that_adds_nothing_speaks_standard_sql() {
    let mut plain = Plain::default();
    let table = Table { namespace: Some("s".into()), name: "a \"b\"".into() };
    let schema = Schema { fields: vec![] };
    let changes = [
        SchemaChange::AddColumn { field: Field::new("new", Text, true) },
        SchemaChange::Widen { column: "n".into(), to: Int64 },
        SchemaChange::AllowNull { column: "v".into() },
    ];
    plain.begin().unwrap();
    plain.alter(&table, &schema, &schema, &changes).unwrap();
    plain.commit().unwrap();
    plain.rollback().unwrap();
    let expected = [
        "BEGIN",
        "ALTER TABLE \"s\".\"a \"\"b\"\"\" ADD COLUMN \"new\" TEXT",
        "ALTER TABLE \"s\".\"a \"\"b\"\"\" ALTER COLUMN \"n\" TYPE INT64",
        "ALTER TABLE \"s\".\"a \"\"b\"\"\" ALTER COLUMN \"v\" DROP NOT NULL",
        "COMMIT",
        "ROLLBACK",
    ];
    assert_eq!(plain.statements, expected);
    // Without proof that it can, it takes the slower and safer way.
    assert!(!plain.can_swap(&table, &table).unwrap());
    assert!(!plain.direct(&simple(WriteMode::Append)));
    plain.finish_direct(&table).unwrap_err();
    // Whether a commit without an answer happened is not for the dialect to guess.
    plain.broken = true;
    assert_eq!(plain.commit().unwrap_err().class, ErrorClass::CommitUnknown);
}
