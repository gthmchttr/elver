//! What the conformance suite cannot know about: SQLite's own types, objects, locks and habits.

use elver_sdk::protocol::{client::Client, ColumnType as T, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, spec, stream, Lanes};
use elver_testkit::errors::{kept, Outside};
use elver_testkit::lock;
use rusqlite::Connection;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;
use tempfile::TempDir;

const LIMIT: Duration = Duration::from_secs(30);

fn connector_with(role: Role, config: Value) -> Client {
    driver::start(env!("CARGO_BIN_EXE_elver-connector-sqlite"), role, &config, &[]).unwrap()
}

fn connector(role: Role, path: &Path) -> Client {
    connector_with(role, json!({ "path": path }))
}

struct Files {
    dir: TempDir,
    lanes: Lanes,
}

impl Files {
    fn new() -> Self {
        let dir = tempfile::Builder::new().prefix("elv").tempdir().unwrap();
        Self { dir, lanes: Lanes::new() }
    }
    fn db(&self, name: &str, sql: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        run(&path, sql);
        path
    }
}

fn run(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap();
}

/// Each row's values as SQLite writes them, sorted.
fn query(path: &Path, sql: &str) -> Vec<String> {
    let connection = Connection::open(path).unwrap();
    let mut statement = connection.prepare(sql).unwrap();
    let columns = statement.column_count();
    let row = |r: &rusqlite::Row| {
        let values = (0..columns).map(|i| {
            Ok(match r.get_ref(i)? {
                rusqlite::types::ValueRef::Null => "-".into(),
                rusqlite::types::ValueRef::Integer(v) => v.to_string(),
                rusqlite::types::ValueRef::Real(v) => format!("{v:?}"),
                rusqlite::types::ValueRef::Text(v) => String::from_utf8_lossy(v).into_owned(),
                rusqlite::types::ValueRef::Blob(v) => format!("{v:?}"),
            })
        });
        Ok(values.collect::<rusqlite::Result<Vec<String>>>()?.join(" | "))
    };
    let mut rows: Vec<String> =
        statement.query_map([], row).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    rows.sort();
    rows
}

fn open(source: &Client, name: &str, cursor: Option<&str>) -> Result<Vec<Option<CursorBounds>>> {
    driver::open(source, &[stream(name)], cursor, ReadMode::Table)
}

fn plan(source: &Client, spec: ReadSpec) -> Result<StreamPlan> {
    driver::plan(source, 0, spec)
}

/// Every row of a planned stream, sorted, and how many were rejected.
fn read(source: &Client, plan: &StreamPlan) -> Result<(Vec<Row>, u64)> {
    let (mut rows, rejected) = driver::read(source, 0, plan)?;
    rows.sort();
    Ok((rows, rejected.count))
}

/// Loads tables from one file into another, as the runner would.
fn copy(from: &Path, to: &Path, names: &[&str], mode: WriteMode, run_id: &str) -> Result<()> {
    let (source, sink) = (connector(Role::Source, from), connector(Role::Sink, to));
    driver::copy(&source, &sink, names, mode, run_id, 1)
}

/// One load of rows straight into the sink.
fn put(files: &Files, path: &Path, table: &TableDef, mode: WriteMode, rows: &[Row]) -> Result<()> {
    let sink = connector(Role::Sink, path);
    // Every load is a run of its own.
    let run = files.lanes.next().token;
    driver::load(sink, &run, mode, table, rows)
}

fn table(name: &str, columns: &[(&str, T)], key: &[&str]) -> TableDef {
    TableDef::new(name, columns, key)
}

fn types_of(plan: &StreamPlan) -> Vec<T> {
    plan.schema.fields.iter().map(|f| f.ty.clone()).collect()
}

/// Rows in a source, read with four partitions while `write` changes them between two of those.
fn read_while_writing(mode: &str, write: impl Fn(&Path)) -> (Vec<Row>, usize) {
    let files = Files::new();
    let sql = format!(
        "PRAGMA journal_mode = {mode}; CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000)
         INSERT INTO t SELECT i, 1 FROM n"
    );
    let path = files.db("s.db", &sql);
    let source = connector(Role::Source, &path);
    open(&source, "t", None).unwrap();
    let plan = plan(&source, spec(4)).unwrap();
    assert_eq!(plan.partitions.len(), 4);
    let schema = plan.lane_schema().unwrap();
    let mut rows = vec![];
    for (i, partition) in plan.partitions.clone().into_iter().enumerate() {
        rows.extend(driver::read_partition(&source, 0, partition, &schema).unwrap().0);
        if i == 0 {
            write(&path);
        }
    }
    let changed = query(&path, "SELECT sum(v) FROM t")[0].parse().unwrap();
    assert_eq!(query(&path, "PRAGMA journal_mode"), [mode.to_lowercase()]);
    (rows, changed)
}

const CHANGE: &str = "DELETE FROM t WHERE id > 15000; UPDATE t SET v = 100";

fn all_original(rows: &[Row]) {
    assert_eq!(rows.len(), 20_000);
    assert!(rows.iter().all(|r| r[1] == Cell::Int(1)));
}

#[test]
fn a_write_during_a_parallel_read_is_not_seen_with_a_write_ahead_log() {
    let (rows, now) = read_while_writing("WAL", |path| run(path, CHANGE));
    all_original(&rows);
    assert_eq!(now, 1_500_000, "the write itself went through");
}

#[test]
fn without_a_log_nothing_commits_until_the_read_is_over() {
    let (rows, now) = read_while_writing("DELETE", |path| {
        let writer = Connection::open(path).unwrap();
        writer.busy_timeout(Duration::from_millis(200)).unwrap();
        let refused = writer.execute_batch(CHANGE).unwrap_err();
        assert_eq!(refused.sqlite_error_code(), Some(rusqlite::ErrorCode::DatabaseBusy));
    });
    all_original(&rows);
    assert_eq!(now, 20_000);
}

#[test]
fn a_finished_read_lets_writers_go_on() {
    let files = Files::new();
    let path = files.db("s.db", "CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1)");
    let source = connector(Role::Source, &path);
    open(&source, "t", None).unwrap();
    let plan = plan(&source, spec(1)).unwrap();
    read(&source, &plan).unwrap();
    source.call(Request::FinishRead).unwrap();
    run(&path, "INSERT INTO t VALUES (2)");
}

/// Commits land between the connections of one read while they are being opened. Every time, all
/// partitions must still be of one version: the writer moves amounts between the ends of the table,
/// so any mix of versions changes the total.
#[test]
fn every_partition_starts_from_the_same_version_while_another_program_commits() {
    let files = Files::new();
    let sql = "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;
               CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);
               WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400)
               INSERT INTO t SELECT i, 1000 FROM n";
    let path = files.db("s.db", sql);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let writer = Connection::open(&path).unwrap();
            writer.busy_timeout(Duration::from_secs(5)).unwrap();
            writer.execute_batch("PRAGMA synchronous = OFF").unwrap();
            let mut i = 0;
            while !stop.load(SeqCst) {
                i = i % 100 + 1;
                let (low, high) = (i, 401 - i);
                writer
                    .execute_batch(&format!(
                        "BEGIN IMMEDIATE; UPDATE t SET v = v - 1 WHERE id = {low};
                         UPDATE t SET v = v + 1 WHERE id = {high}; COMMIT"
                    ))
                    .unwrap();
                // Rows move too, so a mix of versions cannot balance out by chance.
                std::thread::sleep(Duration::from_micros(300));
            }
        });
        let source = connector(Role::Source, &path);
        let mut wrong = vec![];
        for _ in 0..150 {
            open(&source, "t", None).unwrap();
            let plan = plan(&source, spec(4)).unwrap();
            let (rows, _) = read(&source, &plan).unwrap();
            let total: i64 = rows.iter().map(|r| if let Cell::Int(v) = r[1] { v } else { 0 }).sum();
            if total != 400_000 || rows.len() != 400 {
                wrong.push(total);
            }
            source.call(Request::FinishRead).unwrap();
        }
        stop.store(true, SeqCst);
        assert!(wrong.is_empty(), "{} reads mixed versions: {wrong:?}", wrong.len());
    });
}

#[test]
fn large_and_odd_tables_are_read_completely() {
    let files = Files::new();
    let sql = "CREATE TABLE big (id INTEGER PRIMARY KEY);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50000)
        INSERT INTO big SELECT i FROM n;
        DELETE FROM big WHERE id % 1000 = 0 OR id < 10000;
        INSERT INTO big VALUES (-9223372036854775808), (9223372036854775807);
        CREATE TABLE named (rowid INTEGER, _rowid_ INTEGER);
        INSERT INTO named SELECT id % 3, id FROM big;
        CREATE TABLE every (rowid INTEGER, _rowid_ INTEGER, oid INTEGER);
        INSERT INTO every SELECT 1, id, 1 FROM big;
        CREATE TABLE bare (k TEXT PRIMARY KEY, id INTEGER) WITHOUT ROWID;
        INSERT INTO bare SELECT 'k' || id, id FROM big;
        CREATE VIEW seen AS SELECT * FROM big;
        CREATE TABLE made (id INTEGER, double INTEGER AS (id % 7 * 2),
            kept TEXT AS (id % 5 || '') STORED);
        INSERT INTO made (id) SELECT id % 100 FROM big";
    let path = files.db("big.db", sql);
    let rows = 39_962;
    for (name, partitions) in
        [("big", 8), ("named", 8), ("every", 1), ("bare", 1), ("seen", 1), ("made", 8)]
    {
        let source = connector(Role::Source, &path);
        open(&source, name, None).unwrap();
        let plan = plan(&source, spec(8)).unwrap();
        assert!(plan.partitions.len() <= partitions && !plan.partitions.is_empty(), "{name}");
        if partitions > 1 && name != "big" {
            assert_eq!(plan.partitions.len(), partitions, "{name}");
        }
        let (got, _) = read(&source, &plan).unwrap();
        assert_eq!(got.len(), rows, "{name}");
    }
    let source = connector(Role::Source, &path);
    open(&source, "made", None).unwrap();
    let made = plan(&source, spec(1)).unwrap();
    assert_eq!(types_of(&made), [T::Int64, T::Int64, T::Text]);
}

#[test]
fn columns_without_a_clear_declaration_take_the_type_of_their_values() {
    let files = Files::new();
    let sql = "CREATE TABLE t (i, r, mixed, s STRING, b, empty, exact, strict_any ANY);
        INSERT INTO t VALUES (1, 1.5, 1, 'x', x'00', NULL, 9007199254740993, 'a');
        INSERT INTO t VALUES (2, 2.5, 2.5, 'y', x'01', NULL, 0.5, 'b');
        CREATE TABLE s (a INTEGER, b REAL, c TEXT, d BLOB, e ANY) STRICT;
        INSERT INTO s VALUES (1, 2, '3', x'04', 5);
        CREATE VIEW v AS SELECT i + 1 AS n, count(*) AS c FROM t GROUP BY 1";
    let path = files.db("u.db", sql);
    let source = connector(Role::Source, &path);
    let expect = |name: &str, types: &[T]| {
        open(&source, name, None).unwrap();
        let plan = plan(&source, spec(1)).unwrap();
        assert_eq!(types_of(&plan), types, "{name}");
        assert_eq!(read(&source, &plan).unwrap().1, 0);
    };
    use T::{Binary, Float64, Int64, NumericText, Text};
    expect("t", &[Int64, Float64, Float64, Text, Binary, Text, NumericText, Text]);
    expect("s", &[Int64, Float64, Text, Binary, Int64]);
    expect("v", &[Int64, Int64]);
    let Response::Streams { streams } = source.call(Request::Discover).unwrap() else { panic!() };
    assert_eq!(streams.iter().map(|s| &*s.id.name).collect::<Vec<_>>(), ["s", "t", "v"]);
}

#[test]
fn a_value_that_is_not_of_its_columns_type_is_a_bad_row_never_a_changed_one() {
    let files = Files::new();
    let bad = [
        ("INTEGER", "'abc'"),
        ("INTEGER", "1.5"),
        ("INTEGER", "x'31'"),
        ("SMALLINT", "40000"),
        ("BOOLEAN", "2"),
        ("BOOLEAN", "'true'"),
        ("TEXT", "x'41'"),
        ("TEXT", "CAST(x'ff' AS TEXT)"),
        ("BLOB", "'text'"),
        ("REAL", "'n/a'"),
        ("FLOAT4", "0.1"),
        ("DECIMAL(10,2)", "1.005"),
        ("DECIMAL(10,2)", "0.1 + 0.2"),
        ("DECIMAL(4,2)", "100"),
        ("NUMERIC", "'12abc'"),
        ("DATE", "'2001-02-30'"),
        ("DATE", "'2001-02-03 00:00:00'"),
        ("DATE", "2451944"),
        ("DATETIME", "981173106"),
        ("DATETIME", "'2001-02-03 04:05:06+02:00'"),
        ("TIMESTAMPTZ", "'2001-02-03 04:05:06.1234567'"),
        ("TIME", "'25:00'"),
        ("UUID", "'not-a-uuid'"),
        ("JSON", "'{'"),
    ];
    for (i, (ty, value)) in bad.into_iter().enumerate() {
        let sql = format!("CREATE TABLE t (v {ty}); INSERT INTO t VALUES ({value}), (NULL)");
        let source = connector(Role::Source, &files.db(&format!("{i}.db"), &sql));
        open(&source, "t", None).unwrap();
        let failed = read(&source, &plan(&source, spec(1)).unwrap()).unwrap_err();
        assert_eq!(failed.class, ErrorClass::BadRows, "{ty} {value}: {failed}");
        open(&source, "t", None).unwrap();
        let allowed = ReadSpec { max_rejected: 1, ..spec(1) };
        let (rows, rejected) = read(&source, &plan(&source, allowed).unwrap()).unwrap();
        assert_eq!((rows, rejected), (vec![vec![Cell::Null]], 1), "{ty} {value}");
    }
}

#[test]
fn values_that_fit_are_read_exactly_in_every_form_sqlite_users_write_them() {
    let files = Files::new();
    let sql = "CREATE TABLE t (d DECIMAL(10,2), n NUMERIC, ts DATETIME, z TIMESTAMPTZ, t TIME,
            r REAL, u UUID, j JSON);
        INSERT INTO t VALUES (0.1, 12345678901234567890.5, '2001-02-03T04:05', 
            '2001-02-03 04:05:06+02:00', '04:05', 5,
            x'00112233445566778899aabbccddeeff', jsonb('{\"a\":1}'))";
    let source = connector(Role::Source, &files.db("t.db", sql));
    open(&source, "t", None).unwrap();
    let (rows, _) = read(&source, &plan(&source, spec(1)).unwrap()).unwrap();
    let bytes = (0..16).map(|i| i * 0x11).collect();
    let expected = vec![
        Cell::decimal(10),
        // SQLite itself kept only a floating point number.
        Cell::text("12345678901234567000"),
        Cell::Int(981_173_100_000_000),
        Cell::Int(981_165_906_000_000),
        Cell::Int(14_700_000_000),
        Cell::float(5.0),
        Cell::Bytes(bytes),
        Cell::text(r#"{"a":1}"#),
    ];
    assert_eq!(rows, [expected]);
}

#[test]
fn types_can_be_given_for_columns_that_store_something_else() {
    let files = Files::new();
    let sql = "CREATE TABLE t (s INTEGER, ms INTEGER, us INTEGER, j REAL, f INTEGER, x TEXT, big INTEGER);
        INSERT INTO t VALUES (981173106, 981173106789, 981173106789012, 2451944.5, 1, '1.50', 5000000000)";
    let path = files.db("t.db", sql);
    let types = json!({ "t.s": "unix_seconds", "t.ms": "unix_millis", "t.us": "unix_micros",
        "T.J": "julian_day", "t.f": "bool", "t.x": "decimal(5,2)", "t.big": "bigint" });
    let source = connector_with(Role::Source, json!({ "path": path, "types": types }));
    open(&source, "t", None).unwrap();
    let plan = plan(&source, spec(1)).unwrap();
    let utc = T::Timestamp { utc: true };
    let decimal = T::Decimal { precision: 5, scale: 2 };
    assert_eq!(
        types_of(&plan),
        [utc.clone(), utc.clone(), utc.clone(), utc, T::Bool, decimal, T::Int64]
    );
    let (rows, _) = read(&source, &plan).unwrap();
    let expected = vec![
        Cell::Int(981_173_106_000_000),
        Cell::Int(981_173_106_789_000),
        Cell::Int(981_173_106_789_012),
        Cell::Int(981_244_800_000_000),
        Cell::Bool(true),
        Cell::decimal(150),
        Cell::Int(5_000_000_000),
    ];
    assert_eq!(rows, [expected]);
    for wrong in [json!({ "t.nothing": "bool" }), json!({ "gone.s": "bool" })] {
        let source = connector_with(Role::Source, json!({ "path": path, "types": wrong }));
        let e = source.call(Request::Discover).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
    }
}

/// A name alone is that column wherever it is, and a stream may say something else.
#[test]
fn types_of_all_tables_and_of_one() {
    let files = Files::new();
    let sql = "CREATE TABLE a (at INTEGER, n TEXT); CREATE TABLE b (At INTEGER, n TEXT);
        INSERT INTO a VALUES (1, '1'); INSERT INTO b VALUES (1, '1')";
    let path = files.db("t.db", sql);
    let found = |all: Value, own: Value| -> Result<Vec<Vec<T>>> {
        let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-sqlite"));
        let client = Client::spawn(command, LIMIT)?;
        let config = json!({ "path": path, "types": all });
        let stream = StreamId { namespace: None, name: "b".into() };
        let streams = vec![StreamSettings { stream, settings: json!({ "types": own }) }];
        client.call(Request::Configure { role: Role::Source, config, streams })?;
        let Response::Streams { streams } = client.call(Request::Discover)? else { panic!() };
        let types = |s: StreamInfo| s.schema.fields.into_iter().map(|f| f.ty).collect();
        Ok(streams.into_iter().map(types).collect())
    };
    let utc = T::Timestamp { utc: true };
    let all = found(json!({ "at": "unix_seconds" }), json!({ "n": "int16" })).unwrap();
    assert_eq!(all, [[utc.clone(), T::Text], [T::Int64, T::Int16]]);
    let one = found(json!({ "at": "unix_seconds", "a.n": "int32" }), Value::Null).unwrap();
    assert_eq!(one, [[T::Timestamp { utc: true }, T::Int32], [T::Int64, T::Text]]);
    let e = found(Value::Null, json!({ "nope": "int16" })).unwrap_err();
    assert!(e.message.contains("there is no column \"nope\""), "{e}");
}

fn window(cursor: &str, lower: CursorValue) -> ReadSpec {
    let window = Window {
        cursor: cursor.into(),
        lower: Some(Bound { value: lower, inclusive: false }),
        upper: None,
        include_nulls: false,
    };
    ReadSpec { columns: Some(vec!["id".into()]), window: Some(window), ..spec(2) }
}

#[test]
fn cursors_order_as_the_values_mean_and_claim_uniqueness_only_when_true() {
    let files = Files::new();
    let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, dec DECIMAL_TEXT(10,2) UNIQUE,
            num DECIMAL(10,2) UNIQUE, r REAL, at DATETIME UNIQUE, d DATE UNIQUE,
            name TEXT COLLATE NOCASE UNIQUE, loose TEXT COLLATE NOCASE, mixed INTEGER,
            part INTEGER);
        CREATE UNIQUE INDEX by_loose ON t (loose COLLATE BINARY);
        CREATE UNIQUE INDEX by_part ON t (part) WHERE part > 0;
        INSERT INTO t VALUES
          (1, '9.00', 9, 0.5, '2001-01-01T10:00', '2001-01-01', 'B', 'B', 1, 1),
          (2, '10.00', 10, 1.5, '2001-01-01 09:00:00', '2002-01-01', 'a', 'a', 'x', 2)";
    let path = files.db("c.db", sql);
    let source = connector(Role::Source, &path);
    let decimal = |v: &str| CursorValue::Decimal(v.into());
    let time = CursorValue::TimestampMicros { micros: 978_343_200_000_000, utc: false };
    // Name, newest value, unique, rows after `after`.
    let cases = [
        ("id", CursorValue::Int(2), true, CursorValue::Int(1), 1),
        ("dec", decimal("10.00"), false, decimal("9.5"), 1),
        ("num", decimal("10"), true, decimal("9.5"), 1),
        (
            "at",
            time.clone(),
            false,
            CursorValue::TimestampMicros { micros: 978_339_600_000_000, utc: false },
            1,
        ),
        ("d", CursorValue::Date(11_688), true, CursorValue::Date(11_323), 1),
        ("name", CursorValue::Text("B".into()), true, CursorValue::Text("A".into()), 1),
        ("loose", CursorValue::Text("B".into()), false, CursorValue::Text("A".into()), 1),
        ("part", CursorValue::Int(2), false, CursorValue::Int(1), 1),
    ];
    for (cursor, max, unique, after, rows) in cases {
        let bounds = open(&source, "t", Some(cursor)).unwrap().remove(0).unwrap();
        assert_eq!(bounds.max, Some(max), "{cursor}");
        assert_eq!(bounds.unique, unique, "{cursor}");
        let plan = plan(&source, window(cursor, after)).unwrap();
        assert_eq!(read(&source, &plan).unwrap().0.len(), rows, "{cursor}");
    }
    assert_eq!(open(&source, "t", Some("mixed")).unwrap_err().class, ErrorClass::BadData);
    assert_eq!(open(&source, "t", Some("r")).unwrap_err().class, ErrorClass::Config);
}

/// Everything a user may have declared on a target, and a view of it.
const KEPT: &str = "
    CREATE TABLE t (id INTEGER, v TEXT, stamp TEXT DEFAULT 'mine', CHECK (id > 0));
    CREATE INDEX by_v ON t (v);
    CREATE TABLE log (what TEXT, id INTEGER);
    CREATE TRIGGER added AFTER INSERT ON t BEGIN INSERT INTO log VALUES ('added', new.id); END;
    CREATE TRIGGER gone AFTER DELETE ON t BEGIN INSERT INTO log VALUES ('gone', old.id); END;
    CREATE VIEW seen AS SELECT v FROM t;
    INSERT INTO t VALUES (1, 'old', 'x');
    DELETE FROM log";

fn schema_of(path: &Path) -> Vec<String> {
    query(
        path,
        "SELECT type, name, sql FROM sqlite_schema WHERE tbl_name NOT LIKE '\\_%' ESCAPE '\\'",
    )
}

#[test]
fn a_replace_keeps_indexes_triggers_defaults_checks_and_views() {
    let files = Files::new();
    let to = files.db("to.db", KEPT);
    let before = schema_of(&to);
    let pairs = table("t", &[("id", T::Int64), ("v", T::Text)], &[]);
    let row = |id, v| vec![Cell::Int(id), Cell::text(v)];
    put(&files, &to, &pairs, WriteMode::Replace, &[row(2, "new")]).unwrap();
    assert_eq!(schema_of(&to), before);
    assert_eq!(query(&to, "SELECT * FROM t"), ["2 | new | mine"]);
    assert_eq!(query(&to, "SELECT * FROM seen"), ["new"]);
    // Triggers fire as for any delete and insert.
    assert_eq!(query(&to, "SELECT * FROM log"), ["added | 2", "gone | 1"]);
    let refused = put(&files, &to, &pairs, WriteMode::Append, &[row(-1, "bad")]).unwrap_err();
    assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
    assert_eq!(query(&to, "SELECT * FROM t"), ["2 | new | mine"]);
}

#[test]
fn a_replaced_plain_table_keeps_its_views_and_foreign_keys() {
    let files = Files::new();
    let to = files.dir.path().join("to.db");
    let columns = [("id", T::Int64), ("v", T::Text)];
    let parent = table("parent", &columns, &[]);
    let row = |id, v| vec![Cell::Int(id), Cell::text(v)];
    put(&files, &to, &parent, WriteMode::Replace, &[row(1, "old")]).unwrap();
    run(
        &to,
        "CREATE VIEW seen AS SELECT v FROM parent;
         CREATE TABLE child (p INTEGER REFERENCES parent (id) ON DELETE CASCADE);
         CREATE UNIQUE INDEX parent_id ON parent (id);
         INSERT INTO child VALUES (1)",
    );
    put(&files, &to, &parent, WriteMode::Replace, &[row(1, "new"), row(2, "more")]).unwrap();
    assert_eq!(query(&to, "SELECT * FROM seen"), ["more", "new"]);
    assert_eq!(query(&to, "SELECT * FROM child"), ["1"], "no row was cascaded away");

    // A replace that leaves the child without its parent is refused, whatever the key says.
    let refused = put(&files, &to, &parent, WriteMode::Replace, &[row(2, "only")]).unwrap_err();
    assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
    assert!(refused.message.contains("child"), "{refused}");
    assert_eq!(query(&to, "SELECT * FROM seen"), ["more", "new"]);
}

#[test]
fn a_database_that_already_has_broken_references_can_still_be_loaded() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "PRAGMA foreign_keys = OFF;
         CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (p INTEGER REFERENCES p);
         INSERT INTO c VALUES (7)",
    );
    let p = table("p", &[("id", T::Int64)], &["id"]);
    put(&files, &to, &p, WriteMode::Append, &[vec![Cell::Int(1)]]).unwrap();
}

#[test]
fn nothing_on_the_target_may_skip_or_replace_rows_unnoticed() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TABLE ignored (id INTEGER UNIQUE ON CONFLICT IGNORE);
         CREATE TABLE replaced (id INTEGER PRIMARY KEY ON CONFLICT REPLACE, v TEXT);
         INSERT INTO replaced VALUES (1, 'mine');
         CREATE TABLE skipping (id INTEGER);
         CREATE TRIGGER skip BEFORE INSERT ON skipping BEGIN SELECT RAISE(IGNORE); END",
    );
    let ids = |name| table(name, &[("id", T::Int64)], &[]);
    let one = vec![Cell::Int(1)];
    let cases = [
        (ids("ignored"), vec![one.clone(), one.clone()]),
        (
            table("replaced", &[("id", T::Int64), ("v", T::Text)], &[]),
            vec![vec![Cell::Int(1), Cell::text("theirs")]],
        ),
        (ids("skipping"), vec![one]),
    ];
    for (target, rows) in cases {
        let refused = put(&files, &to, &target, WriteMode::Append, &rows);
        assert!(refused.is_err(), "{}", target.name);
    }
    // A replace of such a table stages its rows first and moves them over at the commit.
    for name in ["ignored", "skipping"] {
        let rows = [vec![Cell::Int(1)], vec![Cell::Int(1)]];
        let refused = put(&files, &to, &ids(name), WriteMode::Replace, &rows);
        assert_eq!(refused.unwrap_err().class, ErrorClass::BadData, "{name}");
    }
    assert_eq!(query(&to, "SELECT * FROM replaced"), ["1 | mine"]);
    assert_eq!(query(&to, "SELECT count(*) FROM ignored"), ["0"]);
}

#[test]
fn a_column_that_would_change_values_refuses_them() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TABLE d (v DECIMAL(30,10)); CREATE TABLE s (v STRING);
         CREATE TABLE r (id INTEGER PRIMARY KEY, v TEXT)",
    );
    let decimal = |v: i128| vec![Cell::decimal(v)];
    let d = table("d", &[("v", T::Decimal { precision: 30, scale: 10 })], &[]);
    let s = table("s", &[("v", T::Text)], &[]);
    let long = 12_345_678_901_234_567_890_123_456_789;
    for mode in [WriteMode::Append, WriteMode::Replace] {
        let refused = put(&files, &to, &d, mode, &[decimal(long)]).unwrap_err();
        assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
        let refused = put(&files, &to, &s, mode, &[vec![Cell::text("0123")]]).unwrap_err();
        assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
    }
    let null_id = vec![Cell::Null, Cell::text("x")];
    let mut r = table("r", &[("id", T::Int64), ("v", T::Text)], &[]);
    r.schema.fields[0].nullable = true;
    let refused = put(&files, &to, &r, WriteMode::Append, &[null_id]).unwrap_err();
    assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
    for name in ["d", "s", "r"] {
        assert_eq!(query(&to, &format!("SELECT count(*) FROM {name}")), ["0"], "{name}");
    }
    // What the column keeps goes in.
    put(&files, &to, &d, WriteMode::Append, &[decimal(15_000_000_000)]).unwrap();
    put(&files, &to, &s, WriteMode::Append, &[vec![Cell::text("12a")]]).unwrap();
    assert_eq!(query(&to, "SELECT v FROM d"), ["1.5"]);
    assert_eq!(query(&to, "SELECT v FROM s"), ["12a"]);
}

#[test]
fn a_merge_does_not_duplicate_keys_another_program_wrote_differently() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TABLE t (at DATETIME, v TEXT); INSERT INTO t VALUES ('2001-01-01T00:00', 'mine');
         CREATE TABLE n (k TEXT COLLATE NOCASE, v TEXT); INSERT INTO n VALUES ('A', 'mine')",
    );
    let at = table("t", &[("at", T::Timestamp { utc: false }), ("v", T::Text)], &["at"]);
    let row = vec![Cell::Int(978_307_200_000_000), Cell::text("theirs")];
    let refused = put(&files, &to, &at, WriteMode::Merge, &[row]).unwrap_err();
    assert_eq!(refused.class, ErrorClass::Schema, "{refused}");
    assert_eq!(query(&to, "SELECT v FROM t"), ["mine"]);

    let n = table("n", &[("k", T::Text), ("v", T::Text)], &["k"]);
    let row = |k, v| vec![Cell::text(k), Cell::text(v)];
    let refused = put(&files, &to, &n, WriteMode::Merge, &[row("b", "1"), row("B", "2")]);
    assert_eq!(refused.unwrap_err().class, ErrorClass::BadData);
    put(&files, &to, &n, WriteMode::Merge, &[row("a", "theirs")]).unwrap();
    assert_eq!(query(&to, "SELECT * FROM n"), ["A | theirs"]);
}

#[test]
fn widening_a_column_keeps_rows_ids_indexes_triggers_and_values() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TABLE t (id INT4 NOT NULL, v DECIMAL_TEXT(6,2) DEFAULT '0.00');
         CREATE INDEX by_v ON t (v);
         CREATE TABLE log (id INTEGER);
         CREATE TRIGGER added AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.id); END;
         CREATE VIEW seen AS SELECT id FROM t;
         INSERT INTO t (rowid, id, v) VALUES (41, 1, '-1.50'), (99, 2, NULL), (100, 3, '7.00');
         DELETE FROM log",
    );
    let decimal = T::Decimal { precision: 20, scale: 4 };
    let mut wide = table("t", &[("id", T::Int64), ("v", decimal)], &[]);
    wide.schema.fields[0].nullable = false;
    let row = vec![Cell::Int(i64::MAX), Cell::decimal(5)];
    put(&files, &to, &wide, WriteMode::Append, &[row]).unwrap();
    let all = query(&to, "SELECT rowid, id, v FROM t");
    let big = format!("101 | {} | 0.0005", i64::MAX);
    assert_eq!(all, ["100 | 3 | 7.0000", &big, "41 | 1 | -1.5000", "99 | 2 | -"]);
    assert_eq!(query(&to, "SELECT count(*) FROM log"), ["1"]);
    assert_eq!(query(&to, "SELECT count(*) FROM seen"), ["4"]);
    let sql = query(&to, "SELECT sql FROM sqlite_schema WHERE name = 't'").remove(0);
    assert!(
        sql.contains("INTEGER NOT NULL") && sql.contains("DECIMAL_TEXT(20,4) DEFAULT"),
        "{sql}"
    );
    assert_eq!(query(&to, "SELECT name FROM pragma_index_list('t')"), ["by_v"]);
}

#[test]
fn a_database_held_by_another_program_is_worth_retrying() {
    let files = Files::new();
    for mode in ["DELETE", "WAL"] {
        let path = files.db(
            &format!("{mode}.db"),
            &format!("PRAGMA journal_mode = {mode}; CREATE TABLE t (id INTEGER)"),
        );
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN EXCLUSIVE; INSERT INTO t VALUES (1)").unwrap();
        let sink = connector_with(Role::Sink, json!({ "path": path, "busy_timeout": 0 }));
        let mut errors = vec![
            lock(&sink, &[stream("t")], "r").unwrap_err(),
            sink.call(Request::Check).unwrap_err(),
        ];
        // A log lets readers carry on past a writer.
        if mode == "DELETE" {
            let source = connector_with(Role::Source, json!({ "path": path, "busy_timeout": 0 }));
            errors.push(open(&source, "t", None).unwrap_err());
        }
        for e in errors {
            assert_eq!(e.class, ErrorClass::Transient, "{e}");
            assert!(e.message.contains("another program is using the database"), "{e}");
        }
        drop(holder);
        lock(&sink, &[stream("t")], "r").unwrap();
        assert_eq!(query(&path, "PRAGMA journal_mode"), [mode.to_lowercase()]);
    }
}

#[test]
fn a_file_can_be_both_source_and_destination() {
    let files = Files::new();
    for mode in ["DELETE", "WAL"] {
        let sql = format!(
            "PRAGMA journal_mode = {mode}; CREATE TABLE a (id INTEGER, v TEXT);
             CREATE TABLE b (id INTEGER, v TEXT);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300000)
             INSERT INTO a SELECT i, printf('%.400c', 'x') FROM n"
        );
        let path = files.db(&format!("{mode}.db"), &sql);
        // `a` is read while `b`, in the same file, is written: more than the writer keeps in
        // memory, which without a log it cannot move to the file while `a` is being read.
        let (source, sink) = (connector(Role::Source, &path), connector(Role::Sink, &path));
        let target = [stream("b")];
        lock(&sink, &target, "r").unwrap();
        open(&source, "a", None).unwrap();
        let plan = plan(&source, spec(1)).unwrap();
        let load = StreamLoad {
            schema: plan.schema.clone(),
            mode: WriteMode::Append,
            key: vec![],
            changes: false,
            alter: vec![],
            dedup_cursor: None,
            errors: false,
            chunks: false,
        };
        sink.call(Request::Prepare { streams: vec![load] }).unwrap();
        let lane = files.lanes.next();
        sink.call(Request::BindLane { lane: lane.clone() }).unwrap();
        let slot = Slot { stream: 0, partition: 0, chunk: 0 };
        let write = sink.send(Request::WriteLane { lane: lane.clone(), slot }).unwrap();
        let partition = plan.partitions[0].clone();
        source.call(Request::ReadPartition { stream: 0, partition, lane }).unwrap();
        write.wait().unwrap();
        source.call(Request::FinishRead).unwrap();
        let commit = StreamCommit { staged_rows: 300_000, state: json!({}) };
        let spec = CommitSpec { chunk: 0, last: true, streams: vec![commit] };
        sink.call(Request::Commit(spec)).unwrap();
        assert_eq!(query(&path, "SELECT count(*) FROM b"), ["300000"], "{mode}");
    }
}

#[test]
fn a_copy_between_files_keeps_every_value_and_type() {
    let files = Files::new();
    let sql = "CREATE TABLE t (i INTEGER PRIMARY KEY, s SMALLINT, f FLOAT4, d DOUBLE,
            dec DECIMAL(10,2), big DECIMAL_TEXT(38,10), n NUMERIC, b BLOB, day DATE, at DATETIME,
            z TIMESTAMPTZ, u UUID, j JSON);
        INSERT INTO t VALUES (1, -5, 1.5, -2.5, 12.5, '-1234567890123456789012345678.0123456789',
            '1e3', x'00ff', '0001-01-01', '9999-12-31 23:59:59.999999',
            '2001-02-03 04:05:06+02:00', 'AABBCCDD-EEFF-0011-2233-445566778899', '[1]');
        INSERT INTO t (i) VALUES (2)";
    let from = files.db("from.db", sql);
    let to = files.dir.path().join("to.db");
    copy(&from, &to, &["t"], WriteMode::Replace, "r").unwrap();
    let rows = query(&to, "SELECT * FROM t");
    assert_eq!(
        rows[0],
        "1 | -5 | 1.5 | -2.5 | 12.50 | -1234567890123456789012345678.0123456789 | 1000 | [0, 255] | \
         0001-01-01 | 9999-12-31 23:59:59.999999 | 2001-02-03 02:05:06+00:00 | \
         aabbccdd-eeff-0011-2233-445566778899 | [1]"
    );
    let onward = files.dir.path().join("onward.db");
    copy(&to, &onward, &["t"], WriteMode::Append, "r").unwrap();
    assert_eq!(query(&onward, "SELECT * FROM t"), rows);
}

#[test]
fn settings_and_missing_files_are_named() {
    let files = Files::new();
    let new = files.dir.path().join("new.db");
    connector(Role::Sink, &new).call(Request::Check).unwrap();
    assert!(!new.exists(), "check creates nothing");
    let missing = connector(Role::Source, &new).call(Request::Check).unwrap_err();
    assert_eq!(missing.class, ErrorClass::Config);
    let text = files.dir.path().join("text.db");
    std::fs::write(&text, "not a database, just text that is long enough to be read").unwrap();
    for role in [Role::Source, Role::Sink] {
        let e = connector(role, &text).call(Request::Check).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
    }
}

#[test]
fn rejected_rows_are_kept_as_they_are_in_the_file() {
    let files = Files::new();
    let path = files.db(
        "s.db",
        "CREATE TABLE t (id INTEGER, n INTEGER, r REAL, b BLOB, s TEXT, v INTEGER);
         INSERT INTO t VALUES (1, 'a \"b\"', 0.5, x'ff00', CAST(x'61ff' AS TEXT), 1),
                              (2, NULL, NULL, NULL, NULL, NULL), (3, 3, 3.0, x'', 's', 3)",
    );
    let source = connector(Role::Source, &path);
    open(&source, "t", None).unwrap();
    let spec =
        ReadSpec { max_rejected: 9, required: vec!["v".into()], keep_rejected: true, ..spec(1) };
    let plan = plan(&source, spec).unwrap();
    let (rows, rejected) = read(&source, &plan).unwrap();
    assert_eq!((rows.len(), rejected), (1, 2));
    let kept = kept(&source, files.dir.path()).unwrap();
    let raw: Vec<_> = kept.iter().map(|k| k.raw.as_deref().unwrap()).collect();
    let first =
        r#"{"id":1,"n":"a \"b\"","r":"0.5","b":"x'ff00'","s":"CAST(x'61ff' AS TEXT)","v":1}"#;
    let second = r#"{"id":2,"n":null,"r":null,"b":null,"s":null,"v":null}"#;
    assert_eq!(raw, [first, second]);
    let columns: Vec<_> = kept.iter().map(|k| k.column.as_deref().unwrap()).collect();
    assert_eq!(columns, ["n", "v"]);
    assert!(kept.iter().all(|k| k.source.as_deref() == Some("t")), "{kept:?}");
    assert!(!kept[0].reason.contains("a \"b"), "{kept:?}");
}

fn outside(check: impl Fn(&Outside)) {
    let files = Files::new();
    let path = files.db("to.db", "");
    check(&Outside {
        sink: &|| connector(Role::Sink, &path),
        run: &|sql| Connection::open(&path).unwrap().execute_batch(sql).is_ok(),
        number: &|sql| query(&path, sql)[0].parse().unwrap(),
        lanes: files.dir.path(),
    });
}

#[test]
fn bad_rows_commit_with_the_data() {
    outside(|db| db.check_errors_commit_with_the_data());
}

#[test]
fn constraints_of_the_user_stay() {
    outside(|db| db.check_constraints_stay());
}

#[test]
fn a_refused_row_is_not_shown() {
    let files = Files::new();
    let path = files.db(
        "to.db",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT CHECK (v <> 'secret'));
         INSERT INTO t VALUES (70707, 'old')",
    );
    let t = table("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    for (id, v, says) in [(70707, "v", "t.id"), (1, "secret", "CHECK")] {
        let row = vec![Cell::Int(id), Cell::text(v)];
        let e = put(&files, &path, &t, WriteMode::Append, &[row]).unwrap_err();
        assert!(e.message.contains(says) && !e.message.contains("707"), "{e}");
    }
}

#[test]
fn every_type_that_can_be_set_is_taken() {
    let files = Files::new();
    let day = 11_356 * 86_400_000_000i64;
    let uuid = "0A1B2C3D-0000-4000-8000-0123456789AB";
    let bytes = vec![10, 27, 44, 61, 0, 0, 64, 0, 128, 0, 1, 35, 69, 103, 137, 171];
    let cases: Vec<(&str, &str, T, Cell)> = vec![
        ("bool", "0", T::Bool, Cell::Bool(false)),
        ("int16", "-5", T::Int16, Cell::Int(-5)),
        ("int32", "70000", T::Int32, Cell::Int(70_000)),
        ("int64", "5000000000", T::Int64, Cell::Int(5_000_000_000)),
        ("float32", "0.5", T::Float32, Cell::float(0.5)),
        ("float64", "0.1", T::Float64, Cell::float(0.1)),
        (
            "numeric",
            "'12345678901234567890.5'",
            T::NumericText,
            Cell::text("12345678901234567890.5"),
        ),
        ("DECIMAL(4,1)", "'1.5'", T::Decimal { precision: 4, scale: 1 }, Cell::decimal(15)),
        ("text", "'0123'", T::Text, Cell::text("0123")),
        ("binary", "x'00ff'", T::Binary, Cell::Bytes(vec![0, 255])),
        ("date", "'2001-02-03'", T::Date, Cell::Int(11_356)),
        ("time", "'04:05:06.5'", T::Time, Cell::Int(14_706_500_000)),
        (
            "timestamp",
            "'2001-02-03 00:00:01'",
            T::Timestamp { utc: false },
            Cell::Int(day + 1_000_000),
        ),
        ("timestamptz", "'2001-02-03T01:00:00+01:00'", T::Timestamp { utc: true }, Cell::Int(day)),
        ("uuid", &*format!("'{uuid}'").leak(), T::Uuid, Cell::Bytes(bytes)),
        ("json", "'[1, 2]'", T::Json, Cell::text("[1, 2]")),
    ];
    // Declared as nothing, so the setting alone decides.
    let names: Vec<_> = (0..cases.len()).map(|i| format!("c{i}")).collect();
    let values: Vec<_> = cases.iter().map(|c| c.1).collect();
    let sql = format!(
        "CREATE TABLE t ({}); INSERT INTO t VALUES ({})",
        names.join(", "),
        values.join(", ")
    );
    let path = files.db("t.db", &sql);
    let types: serde_json::Map<_, _> =
        names.iter().zip(&cases).map(|(n, c)| (format!("t.{n}"), json!(c.0))).collect();
    let source = connector_with(Role::Source, json!({ "path": path, "types": types }));
    open(&source, "t", None).unwrap();
    let plan = plan(&source, spec(1)).unwrap();
    let (rows, rejected) = read(&source, &plan).unwrap();
    assert_eq!(rejected, 0);
    for ((name, _, ty, cell), (field, got)) in
        cases.iter().zip(plan.schema.fields.iter().zip(&rows[0]))
    {
        assert_eq!((&field.ty, got), (ty, cell), "{name}");
    }
}

#[test]
fn wrong_settings_and_names_are_explained() {
    let files = Files::new();
    let path = files.db("t.db", "CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, b BLOB)");
    let refused = |more: Value| {
        let mut config = json!({ "path": path });
        config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-sqlite"));
        let client = Client::spawn(command, LIMIT).unwrap();
        client.call(Request::Configure { role: Role::Source, config, streams: vec![] }).unwrap_err()
    };
    for (more, words) in [
        (json!({ "path": "" }), "path must name a database file"),
        (json!({ "busy_timeout": -1 }), "\"busy_timeout\" must be a whole number, 0 or more"),
        (json!({ "types": { "t.d": "datum" } }), "\"t.d\" has an unknown type; the types are"),
        (json!({ "types": { "t.d": "decimal(4)x" } }), "\"t.d\" has an unknown type"),
        (json!({ "types": { "t.d": 5 } }), "\"t.d\" has an unknown type"),
    ] {
        let e = refused(more);
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words), "{e}");
    }

    let source = connector(Role::Source, &path);
    let e = open(&source, "nope", None).unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("no table or view"), "{e}");
    let e = open(&source, "t", Some("b")).unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("cannot be a cursor"), "{e}");
    let e = open(&source, "t", Some("nope")).unwrap_err();
    assert!(e.message.contains("\"t\" has no column \"nope\""), "{e}");
    let other = StreamId { namespace: Some("sales".into()), name: "t".into() };
    let open_as = |stream: &StreamId, mode| {
        let streams = vec![StreamOpen { stream: stream.clone(), cursor: None, repeats: false }];
        source.call(Request::OpenRead(OpenSpec { streams, mode }))
    };
    let e = open_as(&other, ReadMode::Table).unwrap_err();
    assert!(e.message.contains("no schema \"sales\"; name the table only"), "{e}");
    // The one that every file has may be named.
    let main = StreamId { namespace: Some("MAIN".into()), name: "t".into() };
    open_as(&main, ReadMode::Table).unwrap();
    let e = open_as(&main, ReadMode::Resume { position: None, max_rows: None }).unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("no change log"), "{e}");

    let nowhere = files.dir.path().join("missing/new.db");
    let e = connector(Role::Sink, &nowhere).call(Request::Check).unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("there is no directory"), "{e}");
    let e = lock(&connector(Role::Sink, &path), &[other], "r").unwrap_err();
    assert!(e.message.contains("give the stream a target name without one"), "{e}");
}

#[test]
fn a_view_cannot_be_loaded_into() {
    let files = Files::new();
    let to = files.db("to.db", "CREATE TABLE t (id INTEGER); CREATE VIEW v AS SELECT * FROM t");
    let e = put(&files, &to, &table("v", &[("id", T::Int64)], &[]), WriteMode::Append, &[])
        .unwrap_err();
    assert_eq!(e.class, ErrorClass::Schema, "{e}");
    assert!(e.message.contains("\"v\" is a view"), "{e}");
}

/// One view over a table that has gone does not hide the others.
#[test]
fn a_broken_view_is_not_listed() {
    let files = Files::new();
    let sql = "CREATE TABLE gone (id); CREATE VIEW broken AS SELECT * FROM gone;
        CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (7); DROP TABLE gone";
    let source = connector(Role::Source, &files.db("t.db", sql));
    let Response::Streams { streams } = source.call(Request::Discover).unwrap() else { panic!() };
    let names: Vec<_> = streams.iter().map(|s| &*s.id.name).collect();
    assert_eq!((names, streams[0].est_rows), (vec!["t"], Some(7)));
}

/// Ids that were given out once are not given out again.
#[test]
fn widening_keeps_the_sequence_and_odd_names() {
    let files = Files::new();
    for (name, left) in [("some.db", "id < 3"), ("none.db", "0")] {
        let sql = format!(
            "CREATE TABLE `o``dd` (id INTEGER PRIMARY KEY AUTOINCREMENT, 'it''s' INT4, `n` INT4);
             WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 50)
             INSERT INTO `o``dd` (`it's`) SELECT i FROM i;
             DELETE FROM `o``dd` WHERE NOT ({left})"
        );
        let to = files.db(name, &sql);
        let wide = table("o`dd", &[("it's", T::Int64), ("n", T::NumericText)], &[]);
        let row = vec![Cell::Int(1 << 40), Cell::text("7")];
        put(&files, &to, &wide, WriteMode::Append, &[row]).unwrap();
        let added = query(&to, "SELECT id, \"it's\", typeof(n) FROM \"o`dd\" WHERE n = '7'");
        assert_eq!(added, [format!("51 | {} | text", 1i64 << 40)], "{name}");
    }
}

/// SQLite lets a column of whole numbers hold others.
#[test]
fn widening_to_text_keeps_every_digit() {
    let files = Files::new();
    let sql = "CREATE TABLE t (n INT4); INSERT INTO t VALUES (0.1 + 0.2), (5)";
    let to = files.db("to.db", sql);
    let wide = table("t", &[("n", T::NumericText)], &[]);
    put(&files, &to, &wide, WriteMode::Append, &[]).unwrap();
    assert_eq!(query(&to, "SELECT n FROM t"), ["0.30000000000000004", "5"]);
}

#[test]
fn values_that_sqlite_cannot_hold_are_refused() {
    let files = Files::new();
    let year_10000 = 2_932_897;
    let day = 86_400_000_000i64;
    for (ty, value) in [
        (T::Float64, Cell::float(f64::NAN)),
        (T::Date, Cell::Int(year_10000)),
        (T::Date, Cell::Int(-800_000)),
        (T::Time, Cell::Int(day + 1)),
        (T::Timestamp { utc: true }, Cell::Int(year_10000 * day)),
    ] {
        let to = files.db("to.db", "");
        let target = table("t", &[("v", ty.clone())], &[]);
        let e = put(&files, &to, &target, WriteMode::Append, &[vec![value]]).unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData, "{ty:?}: {e}");
        assert!(query(&to, "SELECT name FROM sqlite_schema WHERE name = 't'").is_empty());
    }
}

#[test]
fn a_damaged_database_is_named_as_such() {
    let files = Files::new();
    let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
        WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 9999)
        INSERT INTO t SELECT i, 'some text' FROM i";
    let path = files.db("t.db", sql);
    let mut bytes = std::fs::read(&path).unwrap();
    // Everything behind the first two pages: the schema and the root of the table are still fine.
    bytes[8192..].fill(0xa5);
    std::fs::write(&path, bytes).unwrap();
    let source = connector(Role::Source, &path);
    let done = open(&source, "t", None)
        .and_then(|_| plan(&source, spec(1)))
        .and_then(|p| read(&source, &p));
    let e = done.unwrap_err();
    assert!(e.class == ErrorClass::Fatal && e.message.contains("damaged"), "{e}");
}

#[test]
fn a_filter_with_a_wrong_name_or_a_parameter_is_refused() {
    let files = Files::new();
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, \"a b\" TEXT, at DATE, active INT); \
                 INSERT INTO t VALUES (1, 'x', '2024-01-01', 1), (2, 'y', 'never', 0), \
                 (3, NULL, '2024-01-02', NULL)";
    let path = files.db("a.db", table);
    let filtered =
        |filter: &str| connector_with(Role::Source, json!({ "path": path, "where": filter }));
    // In double quotes SQLite takes any other name for a text.
    for (wrong, says) in [("\"ab\" = 'x'", "ab"), ("id = ?", "parameters"), ("id = :id", "param")] {
        let e = open(&filtered(wrong), "t", None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{wrong}: {e}");
        assert!(e.message.contains(says) && e.message.contains("\"t\""), "{wrong}: {e}");
    }
    for (filter, expected) in [("\"a b\" = 'x'", 1), ("active", 1), ("NOT active", 1)] {
        let source = filtered(filter);
        open(&source, "t", None).unwrap();
        let plan = plan(&source, spec(2)).unwrap();
        // A value of the wrong type in a row that is left out does no harm.
        let rows = read(&source, &plan);
        match filter {
            "NOT active" => assert_eq!(rows.unwrap_err().class, ErrorClass::BadRows),
            _ => assert_eq!(rows.unwrap().0.len(), expected, "{filter}"),
        }
    }
    let bounds = open(&filtered("at <> 'never'"), "t", Some("at")).unwrap().remove(0).unwrap();
    assert_eq!(bounds.max, Some(CursorValue::Date(19_724)));
    open(&filtered("id > 0"), "t", Some("at")).unwrap_err();
}

#[test]
fn a_merge_does_not_duplicate_exact_decimal_text_keys() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TABLE t (k NUMERIC_TEXT, v TEXT); INSERT INTO t VALUES ('1.50', 'mine');
         CREATE TABLE empty (k NUMERIC_TEXT, v TEXT)",
    );
    let t = table("t", &[("k", T::NumericText), ("v", T::Text)], &["k"]);
    let row = |k, v| vec![Cell::text(k), Cell::text(v)];
    let refused = put(&files, &to, &t, WriteMode::Merge, &[row("1.5", "theirs")]).unwrap_err();
    assert_eq!(refused.class, ErrorClass::Schema, "{refused}");
    assert_eq!(query(&to, "SELECT * FROM t"), ["1.50 | mine"]);
    // The same value written two ways in one load is refused too.
    let empty = table("empty", &[("k", T::NumericText), ("v", T::Text)], &["k"]);
    let rows = [row("1.50", "a"), row("1.5", "b")];
    let refused = put(&files, &to, &empty, WriteMode::Merge, &rows).unwrap_err();
    assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
    assert_eq!(query(&to, "SELECT count(*) FROM empty"), ["0"]);
}

#[test]
fn a_replace_fails_if_a_trigger_keeps_rows_it_must_delete() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TABLE t (id INTEGER, v TEXT); INSERT INTO t VALUES (1, 'old'), (2, 'old2');
         CREATE TRIGGER keep_one BEFORE DELETE ON t WHEN old.id = 1
         BEGIN SELECT RAISE(IGNORE); END",
    );
    let t = table("t", &[("id", T::Int64), ("v", T::Text)], &[]);
    let rows = [vec![Cell::Int(3), Cell::text("new")]];
    let refused = put(&files, &to, &t, WriteMode::Replace, &rows).unwrap_err();
    assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
    assert_eq!(query(&to, "SELECT * FROM t"), ["1 | old", "2 | old2"]);
}

#[test]
fn sniffing_an_undeclared_column_only_looks_at_rows_a_filter_leaves() {
    let files = Files::new();
    let path = files.db(
        "a.db",
        "CREATE TABLE t (id INTEGER, v, keep INTEGER); INSERT INTO t VALUES (1, 10, 1), (2, 'x', 0)",
    );
    let source = connector_with(Role::Source, json!({ "path": path, "where": "keep = 1" }));
    open(&source, "t", None).unwrap();
    let plan = plan(&source, spec(1)).unwrap();
    assert_eq!(types_of(&plan), [T::Int64, T::Int64, T::Int64]);
    let (rows, rejected) = read(&source, &plan).unwrap();
    assert_eq!((rows.len(), rejected), (1, 0));
}

#[test]
fn a_generated_column_cannot_be_loaded() {
    let files = Files::new();
    let to = files.db("to.db", "CREATE TABLE t (id INTEGER, g INTEGER AS (id + 1) STORED)");
    let t = table("t", &[("id", T::Int64), ("g", T::Int64)], &[]);
    let rows = [vec![Cell::Int(1), Cell::Int(2)]];
    for mode in [WriteMode::Append, WriteMode::Replace] {
        let refused = put(&files, &to, &t, mode, &rows).unwrap_err();
        assert_eq!(refused.class, ErrorClass::Schema, "{mode:?}: {refused}");
        assert!(refused.message.contains("generated"), "{refused}");
    }
    assert_eq!(query(&to, "SELECT count(*) FROM t"), ["0"]);
    // Leaving it out works, and the table computes it.
    let plain = table("t", &[("id", T::Int64)], &[]);
    put(&files, &to, &plain, WriteMode::Append, &[vec![Cell::Int(1)]]).unwrap();
    assert_eq!(query(&to, "SELECT * FROM t"), ["1 | 2"]);
}

#[test]
fn an_empty_undeclared_column_has_no_type_to_guess() {
    let files = Files::new();
    let path = files.db("a.db", "CREATE TABLE t (v)");
    let source = connector(Role::Source, &path);
    let refused = open(&source, "t", None).unwrap_err();
    assert_eq!(refused.class, ErrorClass::Schema, "{refused}");
    assert!(refused.message.contains("types"), "{refused}");
    // Saying the type makes it readable, empty or not.
    let typed = connector_with(Role::Source, json!({ "path": path, "types": { "v": "text" } }));
    open(&typed, "t", None).unwrap();
    let plan = plan(&typed, spec(1)).unwrap();
    assert_eq!(types_of(&plan), [T::Text]);
}
