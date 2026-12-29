//! What the conformance suite cannot know: ClickHouse's own types and objects.

mod support;

use elver_sdk::protocol::client::Client;
use elver_sdk::protocol::*;
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, discover, read_table, start, Loader};
use serde_json::json;
use support::{Database, PROGRAM};
use ColumnType as T;

fn source(db: &Database) -> client::Client {
    start(PROGRAM, Role::Source, &db.settings(), &[]).unwrap()
}

/// The type of a column and the values read from it.
fn column(db: &Database, ty: &str, values: &[&str]) -> (T, Vec<Cell>) {
    db.run("DROP TABLE IF EXISTS v");
    db.run(&format!("CREATE TABLE v (n Int64, v {ty}) ENGINE = MergeTree ORDER BY n"));
    for (i, value) in values.iter().enumerate() {
        db.run(&format!("INSERT INTO v VALUES ({i}, {value})"));
    }
    let got = read_table(&source(db), "v", 1, 0).unwrap();
    let ty = got.schema.fields[1].ty.clone();
    let mut rows = got.rows;
    rows.sort_by_key(|row| match row[0] {
        Cell::Int(n) => n,
        _ => 0,
    });
    (ty, rows.into_iter().map(|row| row.into_iter().nth(1).unwrap()).collect())
}

#[test]
fn clickhouse_types_are_carried_exactly() {
    let db = Database::new();
    let text = |v: &[&str]| v.iter().map(|v| Cell::text(*v)).collect::<Vec<_>>();
    let int = |v: &[i64]| v.iter().map(|v| Cell::Int(*v)).collect::<Vec<_>>();
    let cases: Vec<(&str, T, Vec<&str>, Vec<Cell>)> = vec![
        ("UInt8", T::Int16, vec!["255"], int(&[255])),
        ("UInt16", T::Int32, vec!["65535"], int(&[65535])),
        ("UInt32", T::Int64, vec!["4294967295"], int(&[4294967295])),
        (
            "UInt64",
            T::Decimal { precision: 20, scale: 0 },
            vec!["18446744073709551615"],
            vec![Cell::Decimal("18446744073709551615".into())],
        ),
        (
            "Int128",
            T::NumericText,
            vec!["-170141183460469231731687303715884105728"],
            text(&["-170141183460469231731687303715884105728"]),
        ),
        (
            "Decimal(50, 10)",
            T::NumericText,
            vec!["1234567890123456789012345678901234567890.0000000001"],
            text(&["1234567890123456789012345678901234567890.0000000001"]),
        ),
        ("Enum8('paid' = 1, 'due' = 2)", T::Text, vec!["'paid'", "'due'"], text(&["paid", "due"])),
        ("IPv4", T::Text, vec!["'192.168.0.1'"], text(&["192.168.0.1"])),
        ("IPv6", T::Text, vec!["'2001:db8::1'"], text(&["2001:db8::1"])),
        (
            "LowCardinality(Nullable(String))",
            T::Text,
            vec!["'x'", "NULL"],
            vec![Cell::text("x"), Cell::Null],
        ),
        ("Array(Int32)", T::Json, vec!["[1, 2, 3]", "[]"], text(&["[1,2,3]", "[]"])),
        ("Map(String, Int32)", T::Json, vec!["map('a', 1)"], text(&[r#"{"a":1}"#])),
        ("Tuple(a Int32, b String)", T::Json, vec!["(1, 'x')"], text(&[r#"{"a":1,"b":"x"}"#])),
        ("FixedString(4)", T::Binary, vec!["'ab'"], vec![Cell::Bytes(b"ab\0\0".to_vec())]),
        (
            "DateTime64(6, 'Europe/London')",
            T::Timestamp { utc: true },
            vec!["'2026-06-01 12:00:00.000000'"],
            // London is an hour ahead in June, so noon there is 11:00 UTC.
            int(&[1_780_311_600_000_000]),
        ),
    ];
    for (ty, expected, values, cells) in cases {
        let (got, rows) = column(&db, ty, &values);
        assert_eq!(got, expected, "{ty}");
        assert_eq!(rows, cells, "{ty}");
    }
}

#[test]
fn aggregate_states_are_refused_with_a_way_out() {
    let db = Database::new();
    db.run(
        "CREATE TABLE states (id Int64, total AggregateFunction(sum, Int64)) \
         ENGINE = AggregatingMergeTree ORDER BY id",
    );
    let source = source(&db);
    let error = discover(&source).unwrap_err();
    assert!(error.message.contains("finalizeAggregation"), "{error}");
}

#[test]
fn views_and_other_databases_are_read() {
    let db = Database::new();
    db.run("CREATE TABLE t (id Int64, v String) ENGINE = MergeTree ORDER BY id");
    db.run("INSERT INTO t VALUES (1, 'a'), (2, 'b')");
    db.run("CREATE VIEW doubled AS SELECT id, v FROM t");
    let got = read_table(&source(&db), "doubled", 1, 0).unwrap();
    assert_eq!(got.rows.len(), 2);
    // Without a database in the settings, a stream names its own as a namespace.
    let all = start(PROGRAM, Role::Source, &json!({ "url": support::server() }), &[]).unwrap();
    let id = StreamId { namespace: Some(db.name.clone()), name: "t".into() };
    driver::open(&all, &[id], None, ReadMode::Table).unwrap();
    let plan = driver::plan(&all, 0, driver::spec(1)).unwrap();
    let got = driver::read_to_end(&all, plan).unwrap();
    assert_eq!(got.rows.len(), 2);
}

#[test]
fn a_partitioned_target_appends_and_merges() {
    let db = Database::new();
    db.run(
        "CREATE TABLE events (id Int64, at Date32, v String) ENGINE = MergeTree \
         PARTITION BY toYYYYMM(at) ORDER BY id",
    );
    db.run("INSERT INTO events VALUES (1, '2026-01-15', 'old')");
    let table =
        TableDef::new("events", &[("id", T::Int64), ("at", T::Date), ("v", T::Text)], &["id"]);
    let row = |id: i64, days: i64, v: &str| -> Row {
        vec![Cell::Int(id), Cell::Int(days), Cell::text(v)]
    };
    // 2026-01-15 and 2026-02-15 as days since 1970.
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    driver::load(
        sink,
        "append",
        WriteMode::Append,
        &table,
        &[row(2, 20_468, "jan"), row(3, 20_499, "feb")],
    )
    .unwrap();
    assert_eq!(db.value("SELECT count() FROM events").unwrap(), "3");
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    driver::load(
        sink,
        "merge",
        WriteMode::Merge,
        &table,
        &[row(1, 20_468, "new"), row(4, 20_499, "feb")],
    )
    .unwrap();
    assert_eq!(db.value("SELECT count() FROM events").unwrap(), "4");
    assert_eq!(db.value("SELECT v FROM events WHERE id = 1").unwrap(), "new");
    // The partitioning survives both.
    let partition = db
        .value("SELECT partition_key FROM system.tables WHERE database = currentDatabase() AND name = 'events'")
        .unwrap();
    assert!(partition.contains("toYYYYMM"), "{partition}");
}

#[test]
fn a_wrong_password_is_refused_without_showing_it() {
    let db = Database::new();
    let config = json!({
        "url": format!("{}/{}", support::server(), db.name),
        "password": "hunter2-wrong",
    });
    let sink = start(PROGRAM, Role::Sink, &config, &[]).unwrap();
    let error = sink.call(Request::Check).unwrap_err();
    assert!(!error.message.contains("hunter2"), "{error}");
}

#[test]
fn more_clickhouse_types() {
    let db = Database::new();
    let text = |v: &[&str]| v.iter().map(|v| Cell::text(*v)).collect::<Vec<_>>();
    let int = |v: &[i64]| v.iter().map(|v| Cell::Int(*v)).collect::<Vec<_>>();
    let cases: Vec<(&str, T, Vec<&str>, Vec<Cell>)> = vec![
        ("Date", T::Date, vec!["'2026-01-15'"], int(&[20_468])),
        (
            "DateTime",
            T::Timestamp { utc: false },
            vec!["'2026-01-15 12:00:00'"],
            int(&[1_768_478_400_000_000]),
        ),
        (
            "DateTime('Europe/London')",
            T::Timestamp { utc: true },
            vec!["'2026-06-01 12:00:00'"],
            int(&[1_780_311_600_000_000]),
        ),
        ("Time", T::Time, vec!["'12:34:56'"], int(&[45_296_000_000])),
        ("Time64(9)", T::Time, vec!["'12:34:56.123456000'"], int(&[45_296_123_456])),
        (
            "DateTime64(9, 'UTC')",
            T::Timestamp { utc: true },
            vec!["'2026-01-15 12:00:00.123456000'"],
            int(&[1_768_478_400_123_456]),
        ),
        (
            "Decimal32(2)",
            T::Decimal { precision: 9, scale: 2 },
            vec!["12.34"],
            vec![Cell::Decimal("1234".into())],
        ),
        ("Enum16('a' = 1000)", T::Text, vec!["'a'"], text(&["a"])),
        (
            "Array(Tuple(a Int32, b String))",
            T::Json,
            vec!["[(1, 'x'), (2, 'y')]"],
            text(&[r#"[{"a":1,"b":"x"},{"a":2,"b":"y"}]"#]),
        ),
        ("Point", T::Json, vec!["(1.5, 2.5)"], text(&["[1.5,2.5]"])),
    ];
    for (ty, expected, values, cells) in cases {
        let (got, rows) = column(&db, ty, &values);
        assert_eq!(got, expected, "{ty}");
        assert_eq!(rows, cells, "{ty}");
    }
    // Finer than a microsecond is a bad row, not a rounded one.
    db.run("DROP TABLE IF EXISTS v");
    db.run("CREATE TABLE v (n Int64, v Time64(9)) ENGINE = MergeTree ORDER BY n");
    db.run("INSERT INTO v VALUES (0, '12:34:56.123456789'), (1, '01:00:00')");
    let got = read_table(&source(&db), "v", 1, 10).unwrap();
    assert_eq!(got.rows.len(), 1);
    assert_eq!(got.rejected.count, 1);
}

#[test]
fn the_sink_refuses_what_clickhouse_cannot_hold() {
    let db = Database::new();
    let table = TableDef::new("t", &[("id", T::Int64), ("d", T::Date)], &["id"]);
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    // Year 9999 is outside Date32.
    let error = driver::load(
        sink,
        "bad-date",
        WriteMode::Append,
        &table,
        &[vec![Cell::Int(1), Cell::Int(2_932_896)]],
    )
    .unwrap_err();
    assert!(error.message.contains("1900"), "{error}");
    let table = TableDef::new("j", &[("id", T::Int64), ("v", T::Json)], &["id"]);
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    let error = driver::load(
        sink,
        "bad-json",
        WriteMode::Append,
        &table,
        &[vec![Cell::Int(1), Cell::text("not json")]],
    )
    .unwrap_err();
    assert!(error.message.contains("not JSON"), "{error}");
    // A merge key may not be null.
    let mut table = TableDef::new("m", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    table.schema.fields[0].nullable = true;
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    let error = driver::load(
        sink,
        "null-key",
        WriteMode::Merge,
        &table,
        &[vec![Cell::Null, Cell::text("x")]],
    )
    .unwrap_err();
    assert!(error.message.contains("null"), "{error}");
    // A view is not a target.
    db.run("CREATE TABLE base (id Int64) ENGINE = MergeTree ORDER BY id");
    db.run("CREATE VIEW vbase AS SELECT id FROM base");
    let table = TableDef::new("vbase", &[("id", T::Int64)], &["id"]);
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    let error =
        driver::load(sink, "view", WriteMode::Append, &table, &[vec![Cell::Int(1)]]).unwrap_err();
    assert!(error.message.contains("view"), "{error}");
}

#[test]
fn engine_and_order_by_settings_shape_new_tables() {
    let db = Database::new();
    let mut config = db.settings();
    config["engine"] = json!("ReplacingMergeTree");
    config["order_by"] = json!(["v", "id"]);
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let sink = start(PROGRAM, Role::Sink, &config, &[]).unwrap();
    driver::load(sink, "shape", WriteMode::Replace, &table, &[vec![Cell::Int(1), Cell::text("a")]])
        .unwrap();
    let engine = db
        .value("SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't'")
        .unwrap();
    assert_eq!(engine, "ReplacingMergeTree");
    let sorting = db
        .value("SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't'")
        .unwrap();
    assert!(sorting.contains('v'), "{sorting}");
}

#[test]
fn a_second_run_waits_for_the_lock() {
    let db = Database::new();
    db.run("CREATE TABLE t (id Int64) ENGINE = MergeTree ORDER BY id");
    let first = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    let (_loader, _status) = driver::Loader::lock(first, "t", "one").unwrap();
    let mut config = db.settings();
    config["lock_timeout"] = json!(1);
    let second = start(PROGRAM, Role::Sink, &config, &[]).unwrap();
    let error = driver::Loader::lock(second, "t", "two").err().unwrap();
    assert!(error.message.contains("locked"), "{error}");
}

#[test]
fn a_where_setting_narrows_the_read() {
    let db = Database::new();
    db.run("CREATE TABLE t (id Int64, status String) ENGINE = MergeTree ORDER BY id");
    db.run("INSERT INTO t VALUES (1, 'paid'), (2, 'due'), (3, 'paid')");
    let source = start(
        PROGRAM,
        Role::Source,
        &db.settings(),
        &[("t", json!({ "where": "status = 'paid'" }))],
    )
    .unwrap();
    let got = read_table(&source, "t", 1, 0).unwrap();
    assert_eq!(got.rows.len(), 2);
    // A condition that cannot be used is told at discover time.
    let source =
        start(PROGRAM, Role::Source, &db.settings(), &[("t", json!({ "where": "nosuch = 1" }))])
            .unwrap();
    let streams = discover(&source).unwrap();
    let filter = streams.iter().find(|s| s.id.name == "t").unwrap().filter.clone().unwrap();
    assert!(filter.refused.is_some(), "{filter:?}");
}

#[test]
fn targets_that_are_not_plain_merge_tree_are_refused() {
    let db = Database::new();
    // A Log table has no parts to move or exchange.
    db.run("CREATE TABLE loggy (id Int64) ENGINE = Log");
    let table = TableDef::new("loggy", &[("id", T::Int64)], &["id"]);
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    let error =
        driver::load(sink, "log", WriteMode::Append, &table, &[vec![Cell::Int(1)]]).unwrap_err();
    assert!(error.message.contains("MergeTree"), "{error}");
    // Reading a table that is not there says so, naming it.
    let error = read_table(&source(&db), "nosuch", 1, 0).unwrap_err();
    assert!(error.message.contains("nosuch"), "{error}");
}

#[test]
fn values_that_cannot_be_carried_exactly_are_bad_rows() {
    let db = Database::new();
    // Invalid UTF-8 in a String column.
    db.run("CREATE TABLE t (n Int64, v String) ENGINE = MergeTree ORDER BY n");
    db.run("INSERT INTO t VALUES (0, 'ok'), (1, unhex('fffe'))");
    let got = read_table(&source(&db), "t", 1, 10).unwrap();
    assert_eq!(got.rows.len(), 1);
    assert_eq!(got.rejected.count, 1);
    // A timestamp finer than a microsecond.
    db.run("DROP TABLE t");
    db.run("CREATE TABLE t (n Int64, v DateTime64(9)) ENGINE = MergeTree ORDER BY n");
    db.run("INSERT INTO t VALUES (0, '2026-01-15 12:00:00.123456789'), (1, '2026-01-15 12:00:00')");
    let got = read_table(&source(&db), "t", 1, 10).unwrap();
    assert_eq!(got.rows.len(), 1);
    assert_eq!(got.rejected.count, 1);
    // A sink timestamp outside 1900..2299, and a time beyond Time64's reach.
    let table =
        TableDef::new("ts", &[("id", T::Int64), ("at", T::Timestamp { utc: false })], &["id"]);
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    let error = driver::load(
        sink,
        "far-future",
        WriteMode::Append,
        &table,
        &[vec![Cell::Int(1), Cell::Int(253_402_300_800_000_000)]],
    )
    .unwrap_err();
    assert!(error.message.contains("1900"), "{error}");
    let table = TableDef::new("tm", &[("id", T::Int64), ("at", T::Time)], &["id"]);
    let sink = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
    let error = driver::load(
        sink,
        "long-time",
        WriteMode::Append,
        &table,
        &[vec![Cell::Int(1), Cell::Int(2_000 * 3600 * 1_000_000)]],
    )
    .unwrap_err();
    assert!(error.message.contains("cannot hold"), "{error}");
}

// Tables that Elver did not make, and what is left after a crash.

fn sink(db: &Database) -> Client {
    // The testkit kills connectors, and their leases take five seconds to end.
    db.run("TRUNCATE TABLE IF EXISTS _elver_locks");
    start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap()
}

fn load(db: &Database, run: &str, mode: WriteMode, table: &TableDef, rows: &[Row]) -> Result<()> {
    driver::load(sink(db), run, mode, table, rows)
}

/// The rows of a query as text, one line each.
fn shown(db: &Database, sql: &str) -> Vec<String> {
    let cell = |c: Option<String>| c.unwrap_or("NULL".into());
    let line = |row: Vec<Option<String>>| row.into_iter().map(cell).collect::<Vec<_>>().join("|");
    db.rows(sql).into_iter().map(line).collect()
}

fn definition_of(db: &Database, name: &str) -> String {
    let of = "SELECT create_table_query FROM system.tables WHERE database = currentDatabase()";
    db.value(&format!("{of} AND name = {}", support::literal(name))).unwrap()
}

/// What no load may leave behind, once the next one has the lock.
fn leftovers(db: &Database) -> Vec<String> {
    let of = "SELECT name FROM system.tables WHERE database = currentDatabase()";
    shown(db, &format!("{of} AND startsWith(name, '_elver_stage_')"))
}

fn pairs(name: &str) -> TableDef {
    TableDef::new(name, &[("id", T::Int64), ("v", T::Text)], &["id"])
}

fn pair(id: i64, v: &str) -> Row {
    vec![Cell::Int(id), Cell::text(v)]
}

/// Everything that ClickHouse lets a user choose about a table.
const FEATURES: &str = "CREATE TABLE t (
    `id` UInt32 COMMENT 'it''s, `v` String',
    `v` LowCardinality(Nullable(String)) DEFAULT 'a, `id` UInt32',
    `at` DateTime CODEC(Delta, ZSTD),
    `ip` IPv4,
    `kind` Enum8('a' = 1, 'b' = 2),
    `price` Decimal(9, 2) TTL at + INTERVAL 90 YEAR,
    `tags` Array(String) DEFAULT ['none'],
    `fine` DateTime64(9) DEFAULT '2026-01-01 00:00:00.123456789',
    `made` DateTime64(6) MATERIALIZED now64(6),
    `twice` UInt64 ALIAS id * 2,
    INDEX i v TYPE bloom_filter GRANULARITY 1,
    CONSTRAINT positive CHECK id > 0,
    PROJECTION p (SELECT id ORDER BY at)
) ENGINE = MergeTree PARTITION BY (toYYYYMM(at), kind) PRIMARY KEY id ORDER BY (id, at)
TTL at + INTERVAL 80 YEAR SETTINGS index_granularity = 1024 COMMENT 'by hand'";

fn features() -> (TableDef, impl Fn(i64, &str, i64, &str) -> Row) {
    let columns = [
        ("id", T::Int64),
        ("v", T::Text),
        ("at", T::Timestamp { utc: false }),
        ("ip", T::Text),
        ("kind", T::Text),
        ("price", T::Decimal { precision: 9, scale: 2 }),
    ];
    let mut table = TableDef::new("t", &columns, &["id"]);
    table.schema.fields.iter_mut().for_each(|f| f.nullable = f.name == "v");
    let row = |id, v: &str, day: i64, kind: &str| {
        let at = Cell::Int(day * 86_400_000_000);
        let ip = Cell::text("10.0.0.1");
        vec![Cell::Int(id), Cell::text(v), at, ip, Cell::text(kind), Cell::decimal(150)]
    };
    (table, row)
}

#[test]
fn a_table_of_the_user_stays_as_it_is_in_every_mode() {
    let db = Database::new();
    db.run(FEATURES);
    db.run(
        "INSERT INTO t (id, v, at, ip, kind, price, tags) VALUES \
         (1, 'old', '2026-01-15 00:00:00', '1.1.1.1', 'a', 1, ['x']), \
         (1, 'again', '2026-01-16 00:00:00', '1.1.1.1', 'a', 1, ['x']), \
         (2, 'kept', '2026-01-15 00:00:00', '1.1.1.1', 'b', 1, ['y'])",
    );
    let (before, made) = (definition_of(&db, "t"), db.value("SELECT made FROM t WHERE id = 2"));
    let (table, row) = features();
    let look = "SELECT id, v, at, ip, kind, price, tags, fine FROM t ORDER BY id, v";

    load(&db, "append", WriteMode::Append, &table, &[row(3, "new", 20_499, "b")]).unwrap();
    let new = "2026-02-15 00:00:00|10.0.0.1|b|1.5|['none']|2026-01-01 00:00:00.123456789";
    assert_eq!(shown(&db, look)[3], format!("3|new|{new}"));

    // Two rows had the key, and one is right. What the load does not know keeps its value.
    let rows = [row(1, "merged", 20_499, "b"), row(4, "new", 20_499, "b")];
    load(&db, "merge", WriteMode::Merge, &table, &rows).unwrap();
    let merged = new.replace("none", "x");
    assert_eq!(
        shown(&db, look),
        [
            format!("1|merged|{merged}"),
            "2|kept|2026-01-15 00:00:00|1.1.1.1|b|1|['y']|2026-01-01 00:00:00.123456789".into(),
            format!("3|new|{new}"),
            format!("4|new|{new}"),
        ]
    );
    assert_eq!(db.value("SELECT made FROM t WHERE id = 2"), made);
    assert_eq!(definition_of(&db, "t"), before);

    load(&db, "replace", WriteMode::Replace, &table, &[row(9, "all", 20_499, "b")]).unwrap();
    assert_eq!(shown(&db, look), [format!("9|all|{new}")]);
    assert_eq!(definition_of(&db, "t"), before);
    assert_eq!(leftovers(&db), [""; 0]);
}

#[test]
fn values_that_do_not_fit_are_refused_and_never_cut() {
    let db = Database::new();
    db.run(FEATURES);
    let (table, row) = features();
    let with = |column: usize, cell: Cell| {
        let mut row = row(1, "x", 20_499, "a");
        row[column] = cell;
        row
    };
    for (column, cell) in [
        (0, Cell::Int(-1)),
        (0, Cell::Int(1 << 33)),
        (2, Cell::Int(1_500_000)),
        (2, Cell::Int(-86_400_000_000)),
        (3, Cell::text("nowhere")),
        (4, Cell::text("c")),
    ] {
        for mode in [WriteMode::Append, WriteMode::Merge] {
            let rows = [with(column, cell.clone())];
            let e = load(&db, "bad", mode, &table, &rows).unwrap_err();
            assert_eq!(e.class, ErrorClass::BadData, "{cell:?}: {e}");
        }
    }
    // Types that can only be read, and columns that ClickHouse computes.
    for (name, ty, why) in [("tags", T::Json, "only read"), ("made", T::Text, "computes")] {
        let table = TableDef::new("t", &[("id", T::Int64), (name, ty)], &["id"]);
        let rows = [vec![Cell::Int(1), Cell::text("[]")]];
        let status = TargetStatus { schema: None, last_commit: None, at_most_once: false };
        let (loader, _) = Loader::lock(sink(&db), "t", "computed").unwrap();
        let e = loader.prepare(&table, WriteMode::Append, &status).unwrap_err();
        assert!(e.message.contains(why), "{rows:?}: {e}");
    }
    assert_eq!(db.value("SELECT count() FROM t").unwrap(), "0");
}

#[test]
fn columns_of_a_key_can_widen_and_the_rest_stays() {
    let db = Database::new();
    let create = |id: &str, more: &str| {
        format!(
            "CREATE TABLE t (`id` {id}, `v` String CODEC(ZSTD(3)), `n` Int32{more}, INDEX i v TYPE \
             minmax GRANULARITY 2) ENGINE = MergeTree PARTITION BY intDiv(id, 10) ORDER BY (id, v) \
             TTL toDate('2100-01-01') + n SETTINGS index_granularity = 512 COMMENT 'by hand'"
        )
    };
    for mode in [WriteMode::Append, WriteMode::Merge, WriteMode::Replace] {
        db.run("DROP TABLE IF EXISTS t");
        db.run(&create("Int32", ""));
        db.run("INSERT INTO t VALUES (1, 'old', 7), (12, 'old', 7)");
        let columns = [("id", T::Int64), ("v", T::Text), ("n", T::Int32), ("extra", T::Json)];
        let mut table = TableDef::new("t", &columns, &["id"]);
        table.schema.fields[1].nullable = false;
        table.schema.fields[2].nullable = false;
        let new = vec![Cell::Int(1 << 40), Cell::text("new"), Cell::Int(8), Cell::text("{}")];
        load(&db, "widen", mode, &table, &[new]).unwrap();
        let mut expected = vec!["1|old|7|NULL", "12|old|7|NULL", "1099511627776|new|8|{}"];
        if mode == WriteMode::Replace {
            expected.drain(..2);
        }
        assert_eq!(shown(&db, "SELECT * FROM t ORDER BY id"), expected, "{mode:?}");
        let after = definition_of(&db, "t");
        db.run("DROP TABLE t");
        db.run(&create("Int64", ", `extra` Nullable(String) COMMENT 'elver:json'"));
        assert_eq!(after, definition_of(&db, "t"), "{mode:?}");
    }
}

#[test]
fn an_abort_keeps_the_committed_chunks_of_a_replace() {
    let db = Database::new();
    let table = pairs("t");
    load(&db, "before", WriteMode::Replace, &table, &[pair(1, "old")]).unwrap();
    let chunk = |loader: &Loader, chunk: u32, last: bool| {
        loader.write(&table, chunk, &[pair(10 + i64::from(chunk), "new")])?;
        loader.commit(chunk, last, 1)
    };
    let connector = sink(&db);
    let (loader, status) = Loader::lock(connector, "t", "run").unwrap();
    loader.prepare(&table, WriteMode::Replace, &status).unwrap();
    chunk(&loader, 0, false).unwrap();
    chunk(&loader, 1, false).unwrap();
    // The source fails in the next chunk, and the runner starts again after the last commit.
    loader.write(&table, 2, &[pair(99, "lost")]).unwrap();
    loader.client.call(Request::Abort).unwrap();
    let (loader, status) = Loader::lock(sink(&db), "t", "run").unwrap();
    assert_eq!(status.last_commit.as_ref().unwrap().chunk, 1);
    loader.prepare(&table, WriteMode::Replace, &status).unwrap();
    assert_eq!(shown(&db, "SELECT v FROM t"), ["old"]);
    chunk(&loader, 2, true).unwrap();
    assert_eq!(shown(&db, "SELECT id FROM t ORDER BY id"), ["10", "11", "12"]);
    drop(loader);

    // Another run clears what it finds, and then the first one cannot go on as if nothing was.
    let (loader, status) = Loader::lock(sink(&db), "t", "two").unwrap();
    loader.prepare(&table, WriteMode::Replace, &status).unwrap();
    chunk(&loader, 0, false).unwrap();
    drop(loader);
    load(&db, "between", WriteMode::Append, &table, &[pair(13, "new")]).unwrap();
    let (loader, status) = Loader::lock(sink(&db), "t", "two").unwrap();
    loader.prepare(&table, WriteMode::Replace, &status).unwrap();
    let e = chunk(&loader, 1, true).unwrap_err();
    assert!(e.message.contains("start it again"), "{e}");
    assert_eq!(db.value("SELECT count() FROM t").unwrap(), "4");
}

fn lock_as(db: &Database, pipeline: &str) -> Result<(Client, TargetStatus)> {
    let client = sink(db);
    let locked = client.call(Request::LockTarget {
        pipeline: pipeline.into(),
        streams: vec![driver::stream("t")],
        run_id: format!("{pipeline}-run"),
        at_most_once: true,
    })?;
    let Response::Locked { mut streams } = locked else { panic!("{locked:?}") };
    Ok((client, streams.remove(0)))
}

/// Whether the commit that `Crash` left counts, for the pipeline that made it.
fn committed(db: &Database) -> bool {
    let (_, status) = lock_as(db, "dead").unwrap();
    let last = status.last_commit;
    assert!(last.is_none() || last.as_ref().unwrap().state == json!("reached"), "{last:?}");
    last.is_some()
}

#[test]
fn a_commit_is_finished_by_whoever_comes_next_wherever_it_stopped() {
    // What a commit leaves on the server if the connector dies at each of its steps. The other
    // pipeline comes first, and must neither lose nor repeat rows of the dead one.
    let stage = |db: &Database| {
        let label = elver_sdk::sql::hash(&format!("{}.t", db.name));
        format!("_elver_stage_{label:016x}_0123456789abcdef")
    };
    let rows = "SELECT number + 10, 'new' FROM numbers(6)";
    let prepare = |steps: &dyn Fn(&str) -> Vec<String>, moves: bool, twice: bool| {
        let db = Database::new();
        db.run(
            "CREATE TABLE t (id Int64, v Nullable(String)) ENGINE = MergeTree \
             PARTITION BY id % 3 ORDER BY id COMMENT 'mine'",
        );
        db.run("INSERT INTO t VALUES (1, 'old')");
        if twice {
            db.run(&format!("INSERT INTO t {rows}"));
        }
        // Makes Elver's own tables.
        drop(lock_as(&db, "other").unwrap());
        let stage = stage(&db);
        db.run(&format!("CREATE TABLE {stage} AS t"));
        db.run(&format!("INSERT INTO {stage} {rows}"));
        let newest = "SELECT max(max_block_number) FROM system.parts \
                      WHERE database = currentDatabase() AND table = 't'";
        let newest: u64 = shown(&db, newest)[0].parse().unwrap();
        let plan = match moves {
            true => {
                json!({ "token": "k", "moves": [&stage, "t", ["0", "1", "2"], newest], "swap": null })
            }
            false => json!({ "token": "k", "moves": null, "swap": [&stage, true] }),
        };
        db.run(&format!("ALTER TABLE {stage} MODIFY COMMENT 'mine[elver:k]'"));
        db.run(&format!(
            "INSERT INTO _etl_commits (pipeline, target, run_id, chunk, last, rows, state, seq, \
             status, plan) SELECT 'dead', '{}.t', 'dead-run', 0, true, 6, '\"reached\"', 1, \
             'prepared', {}",
            db.name,
            support::literal(&plan.to_string())
        ));
        steps(&stage).iter().for_each(|sql| db.run(sql));
        db
    };
    let crash = |steps: &dyn Fn(&str) -> Vec<String>, moves| prepare(steps, moves, false);
    let all = ["1", "10", "11", "12", "13", "14", "15"];
    let ids = "SELECT id FROM t ORDER BY id";
    let done = |db: &Database, expected: &[&str]| {
        drop(lock_as(db, "other").unwrap());
        assert_eq!(shown(db, ids), expected);
        assert!(committed(db));
        assert_eq!(shown(db, ids), expected);
        assert!(definition_of(db, "t").ends_with("COMMENT 'mine'"));
        assert_eq!(leftovers(db), [""; 0]);
    };

    let step = |id: usize, how: &'static str| {
        move |stage: &str| {
            let one = |id| match how {
                "MOVE" => format!("ALTER TABLE {stage} MOVE PARTITION ID '{id}' TO TABLE t"),
                // What a server that dies while it moves a partition can leave.
                _ => format!("ALTER TABLE t ATTACH PARTITION ID '{id}' FROM {stage}"),
            };
            (0..id).map(one).collect::<Vec<_>>()
        }
    };
    for moved in 0..=3 {
        done(&crash(&step(moved, "MOVE"), true), &all);
        done(&crash(&step(moved, "ATTACH"), true), &all);
        // An earlier load had exactly the same rows, and both count.
        let both = prepare(&step(moved, "ATTACH"), true, true);
        let twice: Vec<_> = all[1..].iter().flat_map(|id| [*id, *id]).collect();
        done(&both, &[&all[..1], &twice].concat());
    }
    done(&crash(&|_| vec![], false), &all[1..]);
    done(&crash(&|stage| vec![format!("EXCHANGE TABLES t AND {stage}")], false), &all[1..]);
    let after =
        |stage: &str| vec![format!("EXCHANGE TABLES t AND {stage}"), format!("DROP TABLE {stage}")];
    done(&crash(&after, false), &all[1..]);

    // The server refuses the first step: nothing happened, and the load can run again.
    let db = crash(&|_| vec!["ALTER TABLE t ADD COLUMN w Int8".into()], true);
    assert!(!committed(&db));
    assert_eq!(shown(&db, ids), ["1"]);
    // Nobody can tell, so nobody says that it was loaded.
    let db = crash(&|stage| vec![format!("DROP TABLE {stage}")], true);
    let e = lock_as(&db, "other").err().unwrap();
    assert!(e.message.contains("nobody can tell"), "{e}");
}

#[test]
fn a_lost_lease_is_noticed_before_anything_is_published() {
    let db = Database::new();
    let table = pairs("t");
    let (loader, status) = Loader::lock(sink(&db), "t", "slow").unwrap();
    loader.prepare(&table, WriteMode::Append, &status).unwrap();
    loader.write(&table, 0, &[pair(1, "slow")]).unwrap();
    // As if another had taken over while this one was silent, and still had it.
    let locks = "INSERT INTO _elver_locks SELECT target, 'other', now64(6) + 60, true \
                 FROM _elver_locks LIMIT 1";
    db.run(locks);
    let e = loader.commit(0, true, 1).unwrap_err();
    assert!(e.message.contains("lost to another run"), "{e}");
    assert_eq!(db.value("EXISTS TABLE t").unwrap(), "0");
}

#[test]
fn names_and_partitions_cannot_break_out_of_a_statement() {
    let db = Database::new();
    for (i, name) in
        ["\\", "a\\\"b", "\\\" Int8) ENGINE = Log --", "it's `x`", "n.a\n"].into_iter().enumerate()
    {
        let table = TableDef::new(name, &[("id", T::Int64), (name, T::Text)], &["id"]);
        for mode in [WriteMode::Append, WriteMode::Append, WriteMode::Merge, WriteMode::Replace] {
            load(&db, "names", mode, &table, &[pair(i as i64, name)]).unwrap();
        }
        let got = read_table(&source(&db), name, 1, 0).unwrap();
        assert_eq!((got.schema, got.rows), (table.schema, vec![pair(i as i64, name)]));
    }
    db.run("CREATE TABLE t (id Int64, v String) ENGINE = MergeTree PARTITION BY v ORDER BY id");
    let mut table = pairs("t");
    table.schema.fields[1].nullable = false;
    let values = ["", " ", "it's", "\\", "x') --", "\"", "2026-01-01"];
    let rows: Vec<Row> = values.iter().zip(0..).map(|(v, i)| pair(i, v)).collect();
    load(&db, "partitions", WriteMode::Append, &table, &rows).unwrap();
    assert_eq!(shown(&db, "SELECT v FROM t ORDER BY id"), values);
}

#[test]
fn engines_that_combine_rows_get_every_row_and_are_read_as_they_count() {
    let db = Database::new();
    let numbers = TableDef::new("t", &[("id", T::Int64), ("n", T::Int64)], &["id"]);
    let row = |id, n| vec![Cell::Int(id), Cell::Int(n)];
    let (rows, more) = ([row(1, 1), row(1, 2), row(2, 5)], [row(1, 4)]);
    for (engine, expected, key) in [
        ("ReplacingMergeTree(n)", [row(1, 4), row(2, 5)], vec!["id".to_string()]),
        ("SummingMergeTree", [row(1, 7), row(2, 5)], vec![]),
    ] {
        db.run("DROP TABLE IF EXISTS t");
        db.run(&format!(
            "CREATE TABLE t (id Int64, n Nullable(Int64), at DateTime DEFAULT now()) \
             ENGINE = {} ORDER BY id",
            engine.replace("(n)", "")
        ));
        load(&db, "one", WriteMode::Append, &numbers, &rows).unwrap();
        assert_eq!(db.value("SELECT count() FROM t").unwrap(), "3", "{engine}");
        load(&db, "two", WriteMode::Append, &numbers, &more).unwrap();
        let info = discover(&source(&db)).unwrap().remove(0);
        assert_eq!(info.primary_key, key, "{engine}");
        let got = read_table(&source(&db), "t", 4, 0).unwrap();
        let mut rows: Vec<Row> = got.rows.into_iter().map(|r| r[..2].to_vec()).collect();
        rows.sort_by(|a, b| a[0].order(&b[0]));
        assert_eq!(rows, expected, "{engine}");
        let merged = load(&db, "merge", WriteMode::Merge, &numbers, &[row(2, 6)]);
        assert_eq!(merged.is_ok(), engine.starts_with("Replacing"), "{merged:?}");
    }
    // Without an order, this engine would keep one row of all.
    let mut config = db.settings();
    config["engine"] = json!("ReplacingMergeTree");
    let table = TableDef { key: vec![], ..pairs("fresh") };
    let sink = start(PROGRAM, Role::Sink, &config, &[]).unwrap();
    let rows = [pair(1, "a")];
    let e = driver::load(sink, "one row", WriteMode::Append, &table, &rows).unwrap_err();
    assert!(e.message.contains("order_by"), "{e}");
}

#[test]
fn a_user_who_may_only_read_needs_readonly_two() {
    let db = Database::new();
    db.run("CREATE TABLE t (id Int64) ENGINE = MergeTree ORDER BY id");
    db.run("INSERT INTO t SELECT number FROM numbers(1000)");
    for level in [1, 2] {
        let user = format!("{}_{level}", db.name);
        db.run(&format!("CREATE USER {user} IDENTIFIED BY 'x' SETTINGS readonly = {level}"));
        db.run(&format!("GRANT SELECT ON {}.* TO {user}", db.name));
        // Which ClickHouse demands for some of its own tables.
        db.run(&format!("GRANT SELECT ON system.parts TO {user}"));
        let mut config = db.settings();
        config["user"] = json!(user);
        config["password"] = json!("x");
        let source = start(PROGRAM, Role::Source, &config, &[]).unwrap();
        let got = read_table(&source, "t", 2, 0);
        db.run(&format!("DROP USER {user}"));
        match level {
            1 => assert!(got.err().unwrap().message.contains("readonly = 2")),
            _ => assert_eq!(got.unwrap().rows.len(), 1000),
        }
    }
}

#[test]
fn the_newest_of_long_numbers_wins_a_merge() {
    let db = Database::new();
    let columns = [("id", T::Int64), ("n", T::NumericText)];
    let table = TableDef::new("t", &columns, &["id"]);
    // From the lowest to the highest, each with all that are lower in the load.
    let ranked = ["-10", "-9.51", "-9.5", "0", "9", "9.05", "10", "123456789012345678901234567890"];
    let mut rows = vec![];
    for id in 1..=ranked.len() {
        let mut some = ranked[..id].to_vec();
        some.reverse();
        rows.extend(some.into_iter().map(|n| vec![Cell::Int(id as i64), Cell::text(n)]));
        rows.push(vec![Cell::Int(id as i64), Cell::Null]);
    }
    let (loader, status) = Loader::lock(sink(&db), "t", "ranks").unwrap();
    let load = driver::stream_load(&table, WriteMode::Merge, &status).unwrap();
    let load = StreamLoad { dedup_cursor: Some("n".into()), ..load };
    loader.client.call(Request::Prepare { streams: vec![load] }).unwrap();
    loader.write(&table, 0, &rows).unwrap();
    loader.commit(0, true, rows.len()).unwrap();
    assert_eq!(shown(&db, "SELECT n FROM t ORDER BY id"), ranked);
}

#[test]
fn pipelines_that_load_one_table_at_once_take_turns() {
    let db = Database::new();
    let one = &|pipeline: i64| {
        for n in 0..3 {
            let client = start(PROGRAM, Role::Sink, &db.settings(), &[]).unwrap();
            let run = format!("{pipeline}-{n}");
            let (loader, status) = Loader::lock(client, "t", &run).unwrap();
            loader.prepare(&pairs("t"), WriteMode::Merge, &status).unwrap();
            loader.write(&pairs("t"), 0, &[pair(pipeline * 10 + n, "v")]).unwrap();
            loader.commit(0, true, 1).unwrap();
        }
    };
    std::thread::scope(|s| (0..3).for_each(|pipeline| drop(s.spawn(move || one(pipeline)))));
    let ids = shown(&db, "SELECT id FROM t ORDER BY id");
    assert_eq!(ids, ["0", "1", "2", "10", "11", "12", "20", "21", "22"]);
}

#[test]
fn a_user_with_the_documented_rights_can_write() {
    let db = Database::new();
    let user = format!("{}_writer", db.name);
    db.run(&format!("CREATE USER {user} IDENTIFIED BY 'x'"));
    let rights = "SELECT, INSERT, CREATE TABLE, DROP TABLE, ALTER TABLE";
    db.run(&format!("GRANT {rights} ON {}.* TO {user}", db.name));
    db.run(&format!("GRANT SELECT ON system.parts TO {user}"));
    db.run(&format!("GRANT SELECT ON system.processes TO {user}"));
    let mut config = db.settings();
    config["user"] = json!(user);
    config["password"] = json!("x");
    let table = pairs("t");
    let modes = [WriteMode::Replace, WriteMode::Append, WriteMode::Merge, WriteMode::Replace];
    for (run, mode) in modes.into_iter().enumerate() {
        let sink = start(PROGRAM, Role::Sink, &config, &[]).unwrap();
        driver::load(sink, &run.to_string(), mode, &table, &[pair(run as i64, "x")]).unwrap();
    }
    db.run(&format!("DROP USER {user}"));
    assert_eq!(shown(&db, "SELECT id FROM t"), ["3"]);
}
