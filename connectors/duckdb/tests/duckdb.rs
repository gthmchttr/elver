//! What the conformance suite cannot know about: DuckDB's own types, objects and habits.

mod support;

use duckdb::types::Value;
use duckdb::Connection;
use elver_sdk::protocol::{client::Client, ColumnType as T, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::errors::{kept, Outside};
use elver_testkit::peer::{Capture, Feed};
use elver_testkit::{lock, Load};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;
use tempfile::TempDir;

const LIMIT: Duration = Duration::from_secs(30);

/// Lane sockets need names nothing used before.
fn lane(files: &Files) -> Result<LaneSpec> {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    Ok(LaneSpec::new(files.dir.path(), &NEXT.fetch_add(1, Relaxed).to_string())?)
}

fn connector(role: Role, path: &Path) -> Client {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-duckdb"));
    let client = Client::spawn(command, LIMIT).unwrap();
    let config = json!({ "path": path });
    client.call(Request::Configure { role, config, streams: vec![] }).unwrap();
    client
}

struct Files {
    dir: TempDir,
}

impl Files {
    fn new() -> Self {
        Self { dir: tempfile::Builder::new().prefix("elv").tempdir().unwrap() }
    }
    fn db(&self, name: &str, sql: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        support::write(&path, |c| c.execute_batch(sql)).unwrap();
        path
    }
}

/// Each row's values as text, sorted.
fn query(path: &Path, sql: &str) -> Vec<String> {
    let text = |v: Value| match v {
        Value::Null => "-".into(),
        Value::Text(t) => t,
        other => panic!("cast {other:?} to VARCHAR"),
    };
    let mut rows: Vec<String> = support::read(path, |c| support::rows(c, sql))
        .unwrap()
        .into_iter()
        .map(|r| r.into_iter().map(text).collect::<Vec<_>>().join(" | "))
        .collect();
    rows.sort();
    rows
}

fn stream(name: &str) -> StreamId {
    StreamId { namespace: None, name: name.into() }
}

fn open(source: &Client, name: &str, cursor: Option<&str>) -> Result<Vec<Option<CursorBounds>>> {
    let streams = vec![StreamOpen { stream: stream(name), cursor: cursor.map(Into::into) }];
    let spec = OpenSpec { streams, mode: ReadMode::Table };
    match source.call(Request::OpenRead(spec))? {
        Response::ReadOpened(opened) => Ok(opened.cursors),
        other => panic!("{other:?}"),
    }
}

fn spec(partitions: u32) -> ReadSpec {
    ReadSpec {
        columns: None,
        window: None,
        target_partitions: partitions,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    }
}

fn plan(source: &Client, spec: ReadSpec) -> Result<StreamPlan> {
    match source.call(Request::PlanRead { stream: 0, spec })? {
        Response::ReadPlan(plan) => Ok(plan),
        other => panic!("{other:?}"),
    }
}

/// Reads every partition of a planned stream, one after the other.
fn read(files: &Files, source: &Client, plan: &StreamPlan) -> Result<(Vec<Row>, u64)> {
    let schema = plan.lane_schema()?;
    let (mut rows, mut rejected) = (vec![], 0);
    for partition in plan.partitions.clone() {
        let lane = lane(files)?;
        let capture = Capture::bind(&lane)?;
        let waiting = source.send(Request::ReadPartition { stream: 0, partition, lane })?;
        let mut early = None;
        let got = capture
            .accept(|| {
                early = waiting.wait_timeout(Duration::ZERO);
                early.as_ref().and_then(|r| r.as_ref().err().cloned())
            })
            .and_then(|s| capture.read(s, &schema));
        let reply = match early {
            Some(reply) => reply,
            None => waiting.wait(),
        };
        match reply? {
            Response::Read { rejected: r, .. } => rejected += r.count,
            other => panic!("{other:?}"),
        }
        rows.extend(got?);
    }
    rows.sort();
    Ok((rows, rejected))
}

/// Loads tables from one file into another, as the runner would.
fn copy(from: &Path, to: &Path, names: &[&str], mode: WriteMode, run_id: &str) -> Result<()> {
    let (source, sink) = (connector(Role::Source, from), connector(Role::Sink, to));
    let streams: Vec<_> = names.iter().map(|n| stream(n)).collect();
    let lanes = tempfile::Builder::new().prefix("elv").tempdir()?;
    let load = Load {
        source: &source,
        sink: &sink,
        streams: &streams,
        run_id,
        mode,
        resume: None,
        partitions: 4,
        max_rejected: 0,
        lanes: lanes.path(),
    };
    load.run().map(drop)
}

/// One load of rows straight into the sink.
fn put(
    files: &Files,
    path: &Path,
    table: &TableDef,
    mode: WriteMode,
    dedup: Option<&str>,
    rows: &[Row],
) -> Result<()> {
    let sink = connector(Role::Sink, path);
    // Every load is a run of its own.
    let run = lane(files)?.token;
    let status = lock(&sink, &[stream(&table.name)], &run)?;
    let alter = match &status[0].schema {
        Some(existing) => table.schema.changes_for(existing)?,
        None => vec![],
    };
    let load = StreamLoad {
        schema: table.schema.clone(),
        mode,
        key: table.key.clone(),
        changes: false,
        alter,
        dedup_cursor: dedup.map(Into::into),
        errors: false,
    };
    sink.call(Request::Prepare { streams: vec![load] })?;
    let lane = lane(files)?;
    sink.call(Request::BindLane { lane: lane.clone() })?;
    let slot = Slot { stream: 0, partition: 0, chunk: 0 };
    let waiting = sink.send(Request::WriteLane { lane: lane.clone(), slot })?;
    let mut feed = Feed::connect(&lane, &table.schema)?;
    feed.send(rows)?;
    let sent = feed.finish()?;
    waiting.wait()?;
    let commit = StreamCommit { staged_rows: sent, state: json!({}) };
    sink.call(Request::Commit(CommitSpec { chunk: 0, last: true, streams: vec![commit] }))?;
    Ok(())
}

fn text_row(values: &[&str]) -> Row {
    values.iter().map(|v| Cell::text(*v)).collect()
}

const ODD: &str = "
    CREATE TYPE mood AS ENUM ('ok', 'sad');
    CREATE TABLE odd (
        id INTEGER PRIMARY KEY, a TINYINT, b UTINYINT, c USMALLINT, d UINTEGER, e UBIGINT,
        f HUGEINT, g UHUGEINT, h BIGNUM, i mood, j INTERVAL, k TIMESTAMP_S, l TIMESTAMP_MS,
        m TIMESTAMP_NS, n TIMETZ, o BIT, p STRUCT(x HUGEINT, y DECIMAL(38, 10), z BLOB), q INTEGER[],
        r MAP(VARCHAR, DOUBLE), s INTEGER[2], t UNION(num INTEGER, str VARCHAR), u UUID,
        v TIMESTAMPTZ, w TIME
    );
    INSERT INTO odd VALUES (1, -128, 255, 65535, 4294967295, 18446744073709551615,
        -170141183460469231731687303715884105728, 340282366920938463463374607431768211455,
        '123456789012345678901234567890123456789012345'::BIGNUM, 'sad',
        INTERVAL '14 months 3 days 4 microseconds', '2001-02-03 04:05:06', '2001-02-03 04:05:06.789',
        '2001-02-03 04:05:06.123456789', '04:05:06.000007+05:30', '10110'::BIT,
        {'x': 170141183460469231731687303715884105727,
         'y': 1234567890123456789012345678.0123456789, 'z': '\\x00A'::BLOB},
        [1, NULL, 3], MAP {'k': 1.5}, [7, 8], union_value(str := 'u'),
        '00112233-4455-6677-8899-aabbccddeeff', '2001-02-03 04:05:06+02', '23:59:59.999999');
    INSERT INTO odd (id) VALUES (2);
";

#[test]
fn duckdbs_own_types_are_read_exactly() {
    let files = Files::new();
    let path = files.db("odd.db", ODD);
    let source = connector(Role::Source, &path);
    open(&source, "odd", None).unwrap();
    let plan = plan(&source, spec(1)).unwrap();

    let types: Vec<_> = plan.schema.fields.iter().map(|f| f.ty.clone()).collect();
    use T::{Int16, Int32, Int64, Json, NumericText, Text};
    let wide = T::Decimal { precision: 20, scale: 0 };
    let (local, zoned) = (T::Timestamp { utc: false }, T::Timestamp { utc: true });
    let mut expected = vec![Int32, Int16, Int16, Int32, Int64, wide, NumericText, NumericText];
    expected.extend([NumericText, Text, Text, local.clone(), local, Text, Text, Text]);
    expected.extend([Json, Json, Json, Json, Json, T::Uuid, zoned, T::Time]);
    assert_eq!(types, expected);

    let (rows, _) = read(&files, &source, &plan).unwrap();
    let text = Cell::text;
    let uuid: Vec<u8> = (0..16).map(|i| i * 0x11).collect();
    let values = [
        Cell::Int(1),
        Cell::Int(-128),
        Cell::Int(255),
        Cell::Int(65535),
        Cell::Int(4_294_967_295),
        Cell::decimal(18_446_744_073_709_551_615),
        text("-170141183460469231731687303715884105728"),
        text("340282366920938463463374607431768211455"),
        text("123456789012345678901234567890123456789012345"),
        text("sad"),
        text("1 year 2 months 3 days 00:00:00.000004"),
        Cell::Int(981_173_106_000_000),
        Cell::Int(981_173_106_789_000),
        text("2001-02-03 04:05:06.123456789"),
        text("04:05:06.000007+05:30"),
        text("10110"),
        text(concat!(
            r#"{"x":170141183460469231731687303715884105727,"#,
            r#""y":1234567890123456789012345678.0123456789,"z":"\\x00A"}"#
        )),
        text("[1,null,3]"),
        text(r#"{"k":1.5}"#),
        text("[7,8]"),
        text(r#"{"str":"u"}"#),
        Cell::Bytes(uuid),
        Cell::Int(981_165_906_000_000),
        Cell::Int(86_399_999_999),
    ];
    assert_eq!(rows[0], values);
    assert!(rows[1][1..].iter().all(|c| *c == Cell::Null), "{:?}", rows[1]);
}

#[test]
fn a_column_elver_cannot_carry_is_refused_by_name_not_dropped() {
    let files = Files::new();
    let sql = "CREATE TABLE t (id INTEGER, shape GEOMETRY)";
    let source = connector(Role::Source, &files.db("g.db", sql));
    let Response::Streams { streams } = source.call(Request::Discover).unwrap() else { panic!() };
    assert_eq!(streams[0].schema.fields.len(), 2);
    open(&source, "t", None).unwrap();
    let refused = plan(&source, spec(1)).unwrap_err();
    assert_eq!(refused.class, ErrorClass::Schema);
    assert!(refused.message.contains("shape"), "{refused}");
    let without = ReadSpec { columns: Some(vec!["id".into()]), ..spec(1) };
    assert_eq!(plan(&source, without).unwrap().schema.fields.len(), 1);
}

#[test]
fn values_only_duckdb_has_are_bad_rows() {
    let files = Files::new();
    let bad = [
        ("DATE", "'infinity'"),
        ("DATE", "'-infinity'"),
        ("TIMESTAMP", "'infinity'"),
        ("TIMESTAMP_S", "'-infinity'"),
        ("TIMESTAMPTZ", "'infinity'"),
        ("DOUBLE[]", "['nan'::DOUBLE]"),
        ("STRUCT(x DOUBLE)", "{'x': '-infinity'::DOUBLE}"),
    ];
    for (i, (ty, value)) in bad.into_iter().enumerate() {
        let sql = format!("CREATE TABLE t (v {ty}); INSERT INTO t VALUES ({value}), (NULL)");
        let source = connector(Role::Source, &files.db(&format!("{i}.db"), &sql));
        open(&source, "t", None).unwrap();
        let failed = read(&files, &source, &plan(&source, spec(1)).unwrap()).unwrap_err();
        assert_eq!(failed.class, ErrorClass::BadRows, "{ty} {value}: {failed}");
        open(&source, "t", None).unwrap();
        let allowed = ReadSpec { max_rejected: 1, ..spec(1) };
        let (rows, rejected) = read(&files, &source, &plan(&source, allowed).unwrap()).unwrap();
        assert_eq!((rows, rejected), (vec![vec![Cell::Null]], 1), "{ty} {value}");
    }
    // Words that only look like it stay.
    let sql = "CREATE TABLE t (v VARCHAR[]); INSERT INTO t VALUES (['nan', 'Infinity'])";
    let source = connector(Role::Source, &files.db("words.db", sql));
    open(&source, "t", None).unwrap();
    let (rows, _) = read(&files, &source, &plan(&source, spec(1)).unwrap()).unwrap();
    assert_eq!(rows, [[Cell::text(r#"["nan","Infinity"]"#)]]);
}

#[test]
fn large_tables_views_and_a_column_called_rowid_are_read_completely() {
    let files = Files::new();
    let sql = "CREATE TABLE big AS SELECT range AS id FROM range(300000);
               DELETE FROM big WHERE id < 50000 OR id % 1000 = 0;
               CREATE TABLE named AS SELECT range % 3 AS rowid FROM range(10000);
               CREATE VIEW seen AS SELECT * FROM big";
    let path = files.db("big.db", sql);
    for (name, partitions, rows) in
        [("big", 8, 249_750), ("named", 1, 10_000), ("seen", 1, 249_750)]
    {
        let source = connector(Role::Source, &path);
        open(&source, name, None).unwrap();
        let plan = plan(&source, spec(8)).unwrap();
        assert_eq!(plan.partitions.len(), partitions, "{name}");
        let (mut got, _) = read(&files, &source, &plan).unwrap();
        assert_eq!(got.len(), rows, "{name}");
        if name != "named" {
            got.dedup();
            assert_eq!(got.len(), rows, "{name} has repeats");
        }
    }
}

#[test]
fn a_window_in_a_small_part_of_a_table_is_shared_by_all_lanes() {
    let files = Files::new();
    let sql = "CREATE TABLE big AS SELECT range AS id FROM range(1000000)";
    let source = connector(Role::Source, &files.db("big.db", sql));
    open(&source, "big", Some("id")).unwrap();
    let bound = |v, inclusive| Some(Bound { value: CursorValue::Int(v), inclusive });
    let window = Window {
        cursor: "id".into(),
        lower: bound(500_000, true),
        upper: bound(600_000, false),
        include_nulls: false,
    };
    let plan = plan(&source, ReadSpec { window: Some(window), ..spec(4) }).unwrap();
    assert_eq!(plan.partitions.len(), 4);
    for partition in &plan.partitions {
        let one = StreamPlan { partitions: vec![partition.clone()], ..plan.clone() };
        assert!(read(&files, &source, &one).unwrap().0.len() > 20_000, "{partition:?}");
    }
    let (rows, _) = read(&files, &source, &plan).unwrap();
    let expected: Vec<Row> = (500_000..600_000).map(|v| vec![Cell::Int(v)]).collect();
    assert_eq!(rows, expected);
}

#[test]
fn cursors_work_on_duckdbs_number_and_timestamp_types() {
    let files = Files::new();
    let sql = "CREATE TABLE t (u UBIGINT, h HUGEINT, s TIMESTAMP_S, f DOUBLE, d DATE);
               INSERT INTO t VALUES (1, 1, '2001-01-01', 1, '2001-01-01'),
                 (18446744073709551615, 170141183460469231731687303715884105727, '2002-01-01', 2,
                  'infinity')";
    let path = files.db("c.db", sql);
    let cases = [
        ("u", CursorValue::Decimal("18446744073709551615".into())),
        ("h", CursorValue::Decimal("170141183460469231731687303715884105727".into())),
        ("s", CursorValue::TimestampMicros { micros: 1_009_843_200_000_000, utc: false }),
    ];
    let source = connector(Role::Source, &path);
    for (cursor, max) in cases {
        let bounds = open(&source, "t", Some(cursor)).unwrap().remove(0).unwrap();
        assert_eq!(bounds.max.as_ref(), Some(&max), "{cursor}");
        let window = Window {
            cursor: cursor.into(),
            lower: Some(Bound { value: max, inclusive: true }),
            upper: None,
            include_nulls: false,
        };
        let only = ReadSpec { columns: Some(vec!["f".into()]), window: Some(window), ..spec(1) };
        let (rows, _) = read(&files, &source, &plan(&source, only).unwrap()).unwrap();
        assert_eq!(rows, [[Cell::float(2.0)]], "{cursor}");
    }
    assert_eq!(open(&source, "t", Some("f")).unwrap_err().class, ErrorClass::Config);
    assert_eq!(open(&source, "t", Some("d")).unwrap_err().class, ErrorClass::BadData);
}

#[test]
fn a_copy_between_files_keeps_every_value() {
    let files = Files::new();
    let from = files.db("from.db", ODD);
    let to = files.dir.path().join("to.db");
    for run in ["first", "again"] {
        copy(&from, &to, &["odd"], WriteMode::Replace, run).unwrap();
    }
    // Types Elver has no name for arrive as text or JSON, with the same content.
    let columns = "CAST(COLUMNS(* EXCLUDE (p, q, r, s, t)) AS VARCHAR)";
    let sql = format!("SELECT {columns} FROM odd");
    let same = |path: &Path| query(path, &sql);
    assert_eq!(same(&to), same(&from));
    let json = "SELECT CAST(COLUMNS('^[pqrst]$') AS VARCHAR) FROM odd WHERE id = 1";
    assert!(query(&to, json)[0].contains("170141183460469231731687303715884105727"));
    // Numbers of any size stay marked as numbers, so a second copy does not see a new type.
    let onward = files.dir.path().join("onward.db");
    copy(&to, &onward, &["odd"], WriteMode::Append, "onward").unwrap();
    let source = connector(Role::Source, &onward);
    open(&source, "odd", None).unwrap();
    let h = plan(&source, spec(1)).unwrap().schema.fields.remove(8);
    assert_eq!((h.name.as_str(), h.ty), ("h", T::NumericText));
}

#[test]
fn views_keys_and_foreign_keys_survive_a_replace() {
    let files = Files::new();
    let from = files.db(
        "from.db",
        "CREATE TABLE plain (id BIGINT, v VARCHAR); INSERT INTO plain VALUES (9, 'new');
         CREATE TABLE child (id BIGINT, parent BIGINT); INSERT INTO child VALUES (5, 1);
         CREATE TABLE parent (id BIGINT, v VARCHAR); INSERT INTO parent VALUES (1, 'new');
         CREATE TABLE keyed (id BIGINT, v VARCHAR); INSERT INTO keyed VALUES (1, 'new')",
    );
    let to = files.db(
        "to.db",
        "CREATE TABLE plain (id BIGINT, v VARCHAR); INSERT INTO plain VALUES (1, 'old');
         CREATE VIEW seen AS SELECT v FROM plain;
         CREATE TABLE parent (id BIGINT PRIMARY KEY, v VARCHAR); INSERT INTO parent VALUES (1, 'old');
         CREATE TABLE child (id BIGINT PRIMARY KEY, parent BIGINT REFERENCES parent (id));
         INSERT INTO child VALUES (4, 1);
         CREATE TABLE keyed (id BIGINT PRIMARY KEY, v VARCHAR DEFAULT 'd');
         CREATE INDEX by_v ON keyed (v);
         INSERT INTO keyed VALUES (1, 'old')",
    );
    copy(&from, &to, &["plain", "child", "keyed"], WriteMode::Replace, "r").unwrap();
    let text = "SELECT CAST(COLUMNS(*) AS VARCHAR) FROM";
    assert_eq!(query(&to, &format!("{text} seen")), ["new"]);
    assert_eq!(query(&to, &format!("{text} child")), ["5 | 1"]);
    let constraints = "SELECT table_name || ' ' || constraint_type FROM duckdb_constraints() \
                       WHERE constraint_type <> 'NOT NULL' AND table_name <> '_etl_commits'";
    let kept =
        ["child FOREIGN KEY", "child PRIMARY KEY", "keyed PRIMARY KEY", "parent PRIMARY KEY"];
    assert_eq!(query(&to, constraints), kept);
    let kept = "SELECT index_name FROM duckdb_indexes() WHERE table_name = 'keyed'";
    assert_eq!(query(&to, kept), ["by_v"]);

    // DuckDB cannot delete rows a foreign key points to, even to insert them again.
    let refused = copy(&from, &to, &["parent"], WriteMode::Replace, "p").unwrap_err();
    assert_eq!(refused.class, ErrorClass::Schema);
    assert!(refused.message.contains("use merge"), "{refused}");
    assert_eq!(query(&to, &format!("{text} parent")), ["1 | old"]);
    // Which works, because it updates rows where they are.
    let parent = TableDef::new("parent", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let row = vec![Cell::Int(1), Cell::text("merged")];
    put(&files, &to, &parent, WriteMode::Merge, None, &[row]).unwrap();
    assert_eq!(query(&to, &format!("{text} parent")), ["1 | merged"]);
}

/// The first append may put the staged table in the place of an empty target.
#[test]
fn an_append_to_an_empty_table_keeps_what_the_user_made() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TABLE plain (id BIGINT, v VARCHAR); CREATE VIEW seen AS SELECT v FROM plain;
         CREATE TABLE keyed (id BIGINT PRIMARY KEY, v VARCHAR DEFAULT 'd');
         CREATE TABLE turned (v VARCHAR, id BIGINT);
         CREATE TABLE wider (id BIGINT, v VARCHAR, note INTEGER)",
    );
    let row = |id, v| vec![Cell::Int(id), Cell::text(v)];
    let columns = [("id", T::Int64), ("v", T::Text)];
    let kinds = |name: &str| {
        query(&to, &format!(
            "SELECT concat_ws(' ', column_index, column_name, data_type, is_nullable, column_default) \
             FROM duckdb_columns() WHERE table_name = '{name}'"
        ))
    };
    for name in ["plain", "keyed", "turned", "wider"] {
        let before = kinds(name);
        // The key is never null in the load, but the user's column allows it.
        let table = TableDef::new(name, &columns, &["id"]);
        put(&files, &to, &table, WriteMode::Append, None, &[row(1, "a"), row(2, "b")]).unwrap();
        assert_eq!(kinds(name), before);
        put(&files, &to, &table, WriteMode::Append, None, &[row(3, "c")]).unwrap();
        let all = format!("SELECT CAST(id AS VARCHAR), v FROM {name}");
        assert_eq!(query(&to, &all), ["1 | a", "2 | b", "3 | c"], "{name}");
    }
    assert_eq!(query(&to, "SELECT v FROM seen"), ["a", "b", "c"]);
    let left = "SELECT table_name FROM duckdb_tables() WHERE starts_with(table_name, '_elver')";
    assert!(query(&to, left).is_empty());
    let twice = TableDef::new("keyed", &columns, &["id"]);
    let refused = put(&files, &to, &twice, WriteMode::Append, None, &[row(3, "again")]);
    assert_eq!(refused.unwrap_err().class, ErrorClass::BadData);
}

/// Two new tables, loaded together in two commits. The sink is killed at any moment of a commit;
/// then the receipts must tell the truth about both tables, and the same run can go on.
#[test]
fn a_first_append_survives_a_kill_in_any_commit() {
    let names = ["a", "b"];
    let table = |name| TableDef::new(name, &[("id", T::Int64), ("v", T::Text)], &[]);
    let rows = |chunk: u32| -> Vec<Row> {
        let ids = i64::from(chunk) * 3000..(i64::from(chunk) + 1) * 3000;
        ids.map(|id| vec![Cell::Int(id), Cell::text(format!("value {id}"))]).collect()
    };
    let ids = |path: &Path, name: &str| {
        let exists = format!(
            "SELECT CAST(count(*) AS VARCHAR) FROM duckdb_tables() WHERE table_name = '{name}'"
        );
        match query(path, &exists)[0].as_str() {
            "0" => "nothing".into(),
            _ => query(
                path,
                &format!(
                    "SELECT concat_ws(' ', count(*), count(DISTINCT id), max(id)) FROM {name}"
                ),
            )
            .remove(0),
        }
    };
    let expected = ["nothing", "3000 3000 2999", "6000 6000 5999"];
    let (mut before, mut after) = (0, 0);
    for round in 0..30u32 {
        let files = Files::new();
        let path = files.dir.path().join("to.db");
        let killed_in = round % 2;
        let mut kill = Some(Duration::from_micros(u64::from(round / 2) * 2500));
        let mut chunk = 0;
        while chunk < 2 {
            let sink = connector(Role::Sink, &path);
            lock(&sink, &names.map(stream), "run").unwrap();
            let load = |name| StreamLoad {
                schema: table(name).schema,
                mode: WriteMode::Append,
                key: vec![],
                changes: false,
                alter: vec![],
                dedup_cursor: None,
                errors: false,
            };
            sink.call(Request::Prepare { streams: names.map(load).to_vec() }).unwrap();
            let mut died = false;
            while chunk < 2 && !died {
                for (i, name) in (0..).zip(names) {
                    let lane = lane(&files).unwrap();
                    sink.call(Request::BindLane { lane: lane.clone() }).unwrap();
                    let slot = Slot { stream: i, partition: 0, chunk };
                    let write = Request::WriteLane { lane: lane.clone(), slot };
                    let waiting = sink.send(write).unwrap();
                    let mut feed = Feed::connect(&lane, &table(name).schema).unwrap();
                    feed.send(&rows(chunk)).unwrap();
                    feed.finish().unwrap();
                    waiting.wait().unwrap();
                }
                let one = StreamCommit { staged_rows: 3000, state: json!({ "chunk": chunk }) };
                let spec = CommitSpec { chunk, last: chunk == 1, streams: vec![one.clone(), one] };
                let commit = sink.send(Request::Commit(spec)).unwrap();
                if let Some(wait) = kill.filter(|_| chunk == killed_in) {
                    kill = None;
                    std::thread::sleep(wait);
                    sink.kill();
                    died = true;
                } else {
                    commit.wait().unwrap();
                    chunk += 1;
                }
            }
            drop(sink);
            if died {
                let sink = connector(Role::Sink, &path);
                lock(&sink, &names.map(stream), "run").unwrap();
                let find = Request::LookupCommit { run_id: "run".into(), chunk };
                // An error here would mean that only one of the tables has a receipt.
                let Response::Lookup { receipts } = sink.call(find).unwrap() else { panic!() };
                *(if receipts.is_none() { &mut before } else { &mut after }) += 1;
                chunk += u32::from(receipts.is_some());
            }
            for name in names {
                assert_eq!(ids(&path, name), expected[chunk as usize], "round {round}, {name}");
            }
        }
    }
    println!("killed {before} times before the commit took effect, {after} times after");
    assert!(before > 0, "no kill came in time");
}

#[test]
fn a_users_own_column_and_types_survive() {
    let files = Files::new();
    let to = files.db(
        "to.db",
        "CREATE TYPE mood AS ENUM ('ok', 'sad');
         CREATE TABLE t (id BIGINT, v mood, note STRUCT(x INTEGER));
         INSERT INTO t VALUES (1, 'ok', {'x': 7})",
    );
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let row = |id, v| vec![Cell::Int(id), Cell::text(v)];
    let all = "SELECT CAST(COLUMNS(*) AS VARCHAR) FROM t";
    put(&files, &to, &table, WriteMode::Merge, None, &[row(1, "sad"), row(2, "ok")]).unwrap();
    assert_eq!(query(&to, all), ["1 | sad | {'x': 7}", "2 | ok | -"]);
    put(&files, &to, &table, WriteMode::Replace, None, &[row(3, "ok")]).unwrap();
    assert_eq!(query(&to, all), ["3 | ok | -"]);
    let kinds = "SELECT data_type FROM duckdb_columns() WHERE table_name = 't' \
                 AND column_name = 'v'";
    assert_eq!(query(&to, kinds), ["ENUM('ok', 'sad')"]);
    let refused = put(&files, &to, &table, WriteMode::Append, None, &[row(4, "glad")]);
    assert_eq!(refused.unwrap_err().class, ErrorClass::BadData);
    assert_eq!(query(&to, all), ["3 | ok | -"]);
}

#[test]
fn a_column_that_would_cut_values_short_is_refused() {
    let files = Files::new();
    let to = files.db("to.db", "CREATE TABLE t (seen TIMESTAMP_S)");
    let table = TableDef::new("t", &[("seen", T::Timestamp { utc: false })], &[]);
    let row = vec![Cell::Int(1_500_000)];
    let refused = put(&files, &to, &table, WriteMode::Append, None, &[row]).unwrap_err();
    assert_eq!(refused.class, ErrorClass::Schema);
    assert_eq!(query(&to, "SELECT CAST(count(*) AS VARCHAR) FROM t"), ["0"]);
}

#[test]
fn decimal_text_ranks_duplicates_by_value() {
    let files = Files::new();
    let to = files.dir.path().join("to.db");
    let columns = [("id", T::Text), ("at", T::NumericText), ("v", T::Text)];
    let table = TableDef::new("t", &columns, &["id"]);
    // In each pair the first is the higher number.
    let pairs = [
        ("a", "10", "9"),
        ("b", "1.5", "1.05"),
        ("c", "1.51", "1.5"),
        ("d", "-1.5", "-1.51"),
        ("e", "-9", "-10"),
        ("f", "-0.5", "-1"),
        ("g", "0.1", "-0.2"),
        ("h", "-1", "-1.000000000000000000000000000000000000000001"),
        (
            "i",
            "100000000000000000000000000000000000000000",
            "99999999999999999999999999999999999999999.9",
        ),
    ];
    let mut rows = vec![];
    for (id, high, low) in pairs {
        rows.push(text_row(&[id, high, "high"]));
        rows.push(text_row(&[id, low, "low"]));
    }
    put(&files, &to, &table, WriteMode::Merge, Some("at"), &rows).unwrap();
    let kept = query(&to, "SELECT id || ' ' || v FROM t");
    let expected: Vec<_> = pairs.iter().map(|(id, ..)| format!("{id} high")).collect();
    assert_eq!(kept, expected);
}

#[test]
fn a_file_held_by_another_process_is_worth_retrying() {
    let files = Files::new();
    let path = files.db("held.db", "CREATE TABLE t (id INTEGER)");
    let holder = Connection::open(&path).unwrap();
    let source = connector(Role::Source, &path).call(Request::Check).unwrap_err();
    let sink = connector(Role::Sink, &path);
    let locked = lock(&sink, &[stream("t")], "r").unwrap_err();
    for e in [source, sink.call(Request::Check).unwrap_err(), locked] {
        assert_eq!(e.class, ErrorClass::Transient, "{e}");
        assert!(e.message.contains("another process has the database open"), "{e}");
    }
    drop(holder);
    lock(&sink, &[stream("t")], "r").unwrap();
}

#[test]
fn a_schema_may_be_named_like_the_file() {
    let files = Files::new();
    let sql = "CREATE TABLE sales (id INTEGER); INSERT INTO sales VALUES (1)";
    let from = files.db("from.db", sql);
    let to = files.dir.path().join("main.db");
    for run in ["a", "b"] {
        copy(&from, &to, &["sales"], WriteMode::Append, run).unwrap();
    }
    let source = connector(Role::Source, &to);
    open(&source, "sales", None).unwrap();
    assert_eq!(read(&files, &source, &plan(&source, spec(2)).unwrap()).unwrap().0.len(), 2);

    let named = files.dir.path().join("lake.db");
    let table = TableDef::new("t", &[("id", T::Int64)], &[]);
    let lake = StreamId { namespace: Some("lake".into()), name: "t".into() };
    let sink = connector(Role::Sink, &named);
    lock(&sink, &[lake], "r").unwrap();
    drop(sink);
    put(&files, &named, &table, WriteMode::Append, None, &[vec![Cell::Int(1)]]).unwrap();
}

#[test]
fn settings_reach_duckdb_and_bad_ones_are_named() {
    let files = Files::new();
    let path = files.db("s.db", "CREATE TABLE t (id INTEGER)");
    let check = |settings: serde_json::Value| {
        let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-duckdb"));
        let client = Client::spawn(command, LIMIT).unwrap();
        client.call(Request::Configure {
            role: Role::Source,
            config: settings,
            streams: vec![],
        })?;
        client.call(Request::Check)
    };
    check(json!({ "path": path, "memory_limit": "256MB", "threads": 1 })).unwrap();
    for bad in [json!({ "memory_limit": "lots" }), json!({ "threads": 0 }), json!({ "path": "" })] {
        let mut settings = json!({ "path": path });
        for (name, value) in bad.as_object().unwrap() {
            settings[name] = value.clone();
        }
        let e = check(settings).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{bad}: {e}");
    }
}

#[test]
fn check_creates_nothing() {
    let files = Files::new();
    let path = files.dir.path().join("new.db");
    connector(Role::Sink, &path).call(Request::Check).unwrap();
    assert!(!path.exists());
    let missing = connector(Role::Source, &path).call(Request::Check).unwrap_err();
    assert_eq!(missing.class, ErrorClass::Config);
}

#[test]
fn a_rejected_row_is_kept_once_and_as_it_is_in_the_file() {
    let files = Files::new();
    let path = files.db(
        "s.db",
        "CREATE TABLE t (id INTEGER, d DATE, ts TIMESTAMP, j DOUBLE[], x DOUBLE, v VARCHAR);
         INSERT INTO t VALUES (1, 'infinity', '-infinity', ['nan'::DOUBLE], 0.5, NULL),
                              (2, NULL, '2001-02-03 04:05:06', NULL, NULL, NULL),
                              (3, '2001-02-03', NULL, [1], 1, 'v')",
    );
    let source = connector(Role::Source, &path);
    open(&source, "t", None).unwrap();
    let spec =
        ReadSpec { max_rejected: 9, required: vec!["v".into()], keep_rejected: true, ..spec(1) };
    let (rows, rejected) = read(&files, &source, &plan(&source, spec).unwrap()).unwrap();
    assert_eq!((rows.len(), rejected), (1, 2));
    let kept = kept(&source, files.dir.path()).unwrap();
    let raw: Vec<_> = kept.iter().map(|k| k.raw.as_deref().unwrap()).collect();
    let first = r#"{"id":1,"d":"infinity","ts":"-infinity","j":"[NaN]","x":"0.5","v":null}"#;
    let second = r#"{"id":2,"d":null,"ts":"2001-02-03T04:05:06","j":null,"x":null,"v":null}"#;
    assert_eq!(raw, [first, second]);
    let columns: Vec<_> = kept.iter().map(|k| k.column.as_deref().unwrap()).collect();
    assert_eq!(columns, ["d", "v"]);
    assert!(kept.iter().all(|k| k.source.as_deref() == Some("t")), "{kept:?}");
}

fn outside(check: impl Fn(&Outside)) {
    let files = Files::new();
    let path = files.db("to.db", "");
    check(&Outside {
        sink: &|| connector(Role::Sink, &path),
        run: &|sql| support::write(&path, |c| c.execute_batch(sql)).is_ok(),
        number: &|sql| {
            let text = sql.replace("count(*)", "CAST(count(*) AS VARCHAR)");
            query(&path, &text)[0].parse().unwrap()
        },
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

fn filtered(path: &Path, filter: &str) -> Client {
    let client = Client::spawn(Command::new(env!("CARGO_BIN_EXE_elver-connector-duckdb")), LIMIT);
    let config = json!({ "path": path, "where": filter });
    let configure = Request::Configure { role: Role::Source, config, streams: vec![] };
    let client = client.unwrap();
    client.call(configure).unwrap();
    client
}

#[test]
fn a_filter_is_one_condition_and_runs_nothing_else() {
    let files = Files::new();
    let table = "CREATE TABLE t AS SELECT i AS id, i % 2 = 0 AS even FROM range(9) r(i); \
                 CREATE VIEW v AS SELECT id + 1 AS id FROM t";
    let path = files.db("a.db", table);
    let written = files.dir.path().join("written.csv");
    let copy = format!("1 = 1); COPY t TO '{}'; SELECT (1", written.display());
    for (wrong, says) in [
        (copy.as_str(), "more than one"),
        ("id", "gives BIGINT"),
        ("'x' || id", "gives VARCHAR"),
        ("id = ?", "parameters"),
        ("id = $1", "parameters"),
        ("even AND", "syntax error"),
        ("evn", "evn"),
    ] {
        let e = open(&filtered(&path, wrong), "t", None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{wrong}: {e}");
        assert!(e.message.contains(says) && e.message.contains("\"t\""), "{wrong}: {e}");
    }
    assert!(!written.exists());

    for (name, filter, expected) in [("t", "even -- only", 5), ("v", "id > 5", 4)] {
        let source = filtered(&path, filter);
        let Response::Streams { streams } = source.call(Request::Discover).unwrap() else {
            panic!("no streams")
        };
        let info = streams.into_iter().find(|s| s.id.name == name).unwrap();
        assert_eq!((info.est_rows, info.filter.unwrap().refused), (None, None));
        open(&source, name, None).unwrap();
        let plan = plan(&source, spec(4)).unwrap();
        assert_eq!(read(&files, &source, &plan).unwrap().0.len(), expected, "{name}");
    }
}
