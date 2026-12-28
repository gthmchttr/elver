//! What the conformance suite cannot know: ClickHouse's own types and objects.

mod support;

use elver_sdk::protocol::{ColumnType as T, Role, WriteMode};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, discover, read_table, start};
use serde_json::json;
use support::{Database, PROGRAM};

fn source(db: &Database) -> elver_sdk::protocol::client::Client {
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
    let id = elver_sdk::protocol::StreamId { namespace: Some(db.name.clone()), name: "t".into() };
    driver::open(&all, &[id], None, elver_sdk::protocol::ReadMode::Table).unwrap();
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
    let error = sink.call(elver_sdk::protocol::Request::Check).unwrap_err();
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
