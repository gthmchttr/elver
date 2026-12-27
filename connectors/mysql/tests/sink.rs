//! What the conformance suite cannot know about writing: what users add to a table must survive a
//! load, nothing may change on its way in, and a broken connection may not leave half a load.

mod support;

use elver_sdk::protocol::{client::Client, ColumnType as T, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, load, Loader};
use elver_testkit::errors::{Both, Outside};
use elver_testkit::{lock, lookup};
use mysql::prelude::Queryable;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::*;
use WriteMode::{Append, Merge, Replace};

fn sink(db: &Database, more: Value) -> Client {
    let mut config = db.settings();
    config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    connector(Role::Sink, &config)
}

/// One load of these rows into a table of the database.
fn put(db: &Database, table: &TableDef, rows: &[Row], mode: WriteMode, run: &str) -> Result<()> {
    load(sink(db, json!({})), run, mode, table, rows)
}

fn copy(from: &Database, to: &Database, names: &[&str], mode: WriteMode, run: &str) -> Result<()> {
    let source = connector(Role::Source, &from.settings());
    driver::copy(&source, &sink(to, json!({})), names, mode, run, 4)
}

fn numbers(name: &str, ids: std::ops::Range<i64>) -> (TableDef, Vec<Row>) {
    let table = TableDef::new(name, &[("id", T::Int64), ("v", T::Text)], &["id"]);
    (table, ids.map(|i| vec![Cell::Int(i), Cell::text(format!("v{i}"))]).collect())
}

fn count(db: &Database, table: &str) -> i64 {
    db.value(&format!("SELECT count(*) FROM {table}")).unwrap().parse().unwrap()
}

/// `SHOW CREATE TABLE`, without the mark of a load and the next number.
fn shape(db: &Database, table: &str) -> String {
    let shown = db.rows(&format!("SHOW CREATE TABLE {table}"))[0][1].clone().unwrap();
    let shown = shown.split(" COMMENT='Loaded by").next().unwrap().to_string();
    match shown.split_once(" AUTO_INCREMENT=") {
        Some((before, after)) => {
            format!("{before} {}", after.split_once(' ').map_or("", |(_, rest)| rest))
        }
        None => shown,
    }
}

/// Whether another table took the place of this one, which leaves a mark.
fn mark(db: &Database, table: &str) -> String {
    db.value(&format!(
        "SELECT table_comment FROM information_schema.tables \
         WHERE table_schema = database() AND table_name = '{table}'"
    ))
    .unwrap()
}

fn leftovers(db: &Database) -> Vec<Option<String>> {
    db.column(
        "SELECT table_name FROM information_schema.tables \
         WHERE table_schema = database() AND LEFT(table_name, 6) = '_elver'",
    )
}

#[test]
fn a_replace_swaps_tables_and_keeps_what_belongs_to_them() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id bigint NOT NULL AUTO_INCREMENT, v varchar(20) DEFAULT 'x' COMMENT 'mine', \
         PRIMARY KEY (id), KEY by_v (v)) COLLATE utf8mb4_general_ci;\n\
         INSERT INTO t VALUES (500, 'old')",
    );
    let before = shape(&db, "t");
    let (mut table, rows) = numbers("t", 0..100);
    table.key.clear();
    let mut marks = vec![mark(&db, "t")];
    for run in ["r1", "r2"] {
        put(&db, &table, &rows, Replace, run).unwrap();
        assert_eq!((shape(&db, "t"), count(&db, "t")), (before.clone(), 100));
        marks.push(mark(&db, "t"));
    }
    marks.dedup();
    assert_eq!(marks.len(), 3, "not swapped: {marks:?}");
    assert_eq!(leftovers(&db), []);
}

#[test]
fn one_thing_that_a_swap_would_lose_is_enough_to_keep_the_table() {
    for (what, prepare) in [
        ("comment", "ALTER TABLE t COMMENT 'mine'"),
        (
            "trigger",
            "CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET new.v = concat(new.v, '!')",
        ),
        ("reference from", "CREATE TABLE c (t bigint, FOREIGN KEY (t) REFERENCES t (id))"),
        (
            "reference to",
            "CREATE TABLE p (id bigint PRIMARY KEY);\nINSERT INTO p SELECT id FROM t;\n\
             ALTER TABLE t ADD FOREIGN KEY (id) REFERENCES p (id)",
        ),
        ("partitions", "ALTER TABLE t PARTITION BY HASH (id) PARTITIONS 3"),
        ("check", "ALTER TABLE t ADD CONSTRAINT positive CHECK (id >= 0)"),
    ] {
        let db = Database::new();
        db.run("CREATE TABLE t (id bigint PRIMARY KEY, v longtext CHARACTER SET utf8mb4)");
        let (mut table, rows) = numbers("t", 0..10);
        db.run("INSERT INTO t VALUES (1, 'old')");
        db.run(prepare);
        // What was there before cannot be referred to by the rows of the parent alone.
        if what == "reference to" {
            db.run("INSERT IGNORE INTO p VALUES (0), (2), (3), (4), (5), (6), (7), (8), (9)");
        }
        table.key.clear();
        let before = (shape(&db, "t"), mark(&db, "t"));
        put(&db, &table, &rows, Replace, "r").unwrap_or_else(|e| panic!("{what}: {e}"));
        // In MariaDB, the copy of a table has the same names for them.
        let stays = what != "check" || !is_maria();
        assert_eq!(shape(&db, "t"), before.0, "{what}");
        assert!(!stays || mark(&db, "t") == before.1, "{what}");
        assert_eq!(count(&db, "t"), 10, "{what}");
        let first = db.value("SELECT v FROM t WHERE id = 0").unwrap();
        assert_eq!(first, if what == "trigger" { "v0!" } else { "v0" });
    }
}

#[test]
fn foreign_keys_are_never_followed_into_other_tables() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id bigint PRIMARY KEY, v longtext);\nINSERT INTO t VALUES (1, 'old');\n\
         CREATE TABLE c (t bigint, FOREIGN KEY (t) REFERENCES t (id) ON DELETE CASCADE);\n\
         INSERT INTO c VALUES (1)",
    );
    let (table, rows) = numbers("t", 0..10);
    let e = put(&db, &table, &rows, Replace, "r").unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    assert!(e.message.contains(&format!("{}.c that refer to it", db.name)), "{e}");
    assert_eq!((count(&db, "c"), count(&db, "t")), (1, 1));
    // A merge updates the row that others refer to, and does not delete it.
    put(&db, &table, &rows, Merge, "r2").unwrap();
    assert_eq!((count(&db, "c"), count(&db, "t")), (1, 10));
    assert_eq!(db.value("SELECT v FROM t WHERE id = 1").unwrap(), "v1");
}

#[test]
fn values_that_do_not_fit_the_users_columns_exactly_are_refused() {
    let time = T::Timestamp { utc: false };
    let year = 1_704_067_200_000_000;
    let dec = |p, s| T::Decimal { precision: p, scale: s };
    let cases = vec![
        ("varchar(3)", T::Text, Cell::text("abc"), Cell::text("abcd")),
        ("varchar(3)", T::Text, Cell::text("ab "), Cell::text("abc ")),
        ("varchar(3)", T::Text, Cell::text("é𝄞é"), Cell::text("é𝄞éé")),
        ("varchar(9) CHARACTER SET latin1", T::Text, Cell::text("é€"), Cell::text("𝄞")),
        ("enum('a','b')", T::Text, Cell::text("b"), Cell::text("c")),
        ("set('a','b')", T::Text, Cell::text("a,b"), Cell::text("a,c")),
        ("varbinary(2)", T::Binary, Cell::Bytes(vec![0, 255]), Cell::Bytes(vec![1, 2, 3])),
        ("datetime", time.clone(), Cell::Int(year), Cell::Int(year + 1)),
        ("datetime(3)", time.clone(), Cell::Int(year + 1000), Cell::Int(year + 1001)),
        ("time(1)", T::Time, Cell::Int(100_000), Cell::Int(150_000)),
        (
            "timestamp NULL",
            T::Timestamp { utc: true },
            Cell::Int(year),
            Cell::Int(7_258_118_400_000_000),
        ),
        ("year", T::Int16, Cell::Int(1999), Cell::Int(24)),
        ("tinyint", T::Int16, Cell::Int(-128), Cell::Int(128)),
        ("smallint unsigned", T::Int32, Cell::Int(65_535), Cell::Int(-1)),
        ("bigint unsigned", dec(20, 0), Cell::decimal(u64::MAX.into()), Cell::decimal(-1)),
        ("double(7,2)", T::Float64, Cell::float(1.25), Cell::float(1.255)),
        ("json", T::Json, Cell::text("[1]"), Cell::text("[1")),
    ];
    for (column, ty, good, bad) in cases {
        for mode in [Append, Replace, Merge] {
            let db = Database::new();
            db.run(&format!("CREATE TABLE t (id bigint PRIMARY KEY, v {column})"));
            db.run("INSERT INTO t (id) VALUES (7)");
            let table = TableDef::new("t", &[("id", T::Int64), ("v", ty.clone())], &["id"]);
            let row = |v: &Cell| vec![vec![Cell::Int(1), v.clone()]];
            let what = format!("{column} {mode:?}");
            put(&db, &table, &row(&good), mode, "1").unwrap_or_else(|e| panic!("{what}: {e}"));
            let before = db.rows("SELECT * FROM t");
            db.run("DELETE FROM t WHERE id = 1");
            let e = put(&db, &table, &row(&bad), mode, "2").expect_err(&what);
            assert_eq!(e.class, ErrorClass::BadData, "{what}: {e}");
            assert!(e.message.contains('v'), "{what}: {e}");
            assert_eq!(count(&db, "t") as usize, before.len() - 1, "{what}");
        }
    }
}

#[test]
fn everything_read_from_the_server_can_be_written_back() {
    let (from, to) = (Database::new(), Database::new());
    let uuid = if is_maria() { "uuid" } else { "char(36) COMMENT 'UUID'" };
    let create = format!(
        "CREATE TABLE t (id int PRIMARY KEY, a tinyint(1), b tinyint unsigned, c mediumint, \
         d int unsigned, e bigint unsigned, f decimal(65,30), g decimal(10,2), h float, i double, \
         j char(5), k varchar(9) CHARACTER SET latin1, l enum('x','y'), m set('p','q'), \
         n varbinary(9), o blob, p bit(1), q bit(9), r date, s time(2), t datetime(3), \
         u timestamp NULL, v year, w json, x point, y {uuid}, z text)"
    );
    from.run(&create);
    from.run(
        "INSERT INTO t VALUES (1, 1, 255, -5, 4294967295, 18446744073709551615, 1.5, -0.05, 0.1, \
         1e300, 'ab', 'é', 'y', 'q,p', X'00FF', X'', b'1', b'100000001', '2024-02-29', '01:02:03.45', \
         '2024-02-29 01:02:03.456', '2024-02-29 01:02:03', 1999, '{\"a\": [1, \"\\\\\"]}', \
         ST_GeomFromText('POINT(1 2)'), '00112233-4455-6677-8899-aabbccddeeff', 'a\\\tb\nc'), \
         (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    );
    let source = connector(Role::Source, &from.settings());
    let original = driver::read_table(&source, "t", 1, 0).unwrap();
    for (n, mode) in [Replace, Merge, Append].into_iter().enumerate() {
        for existing in [false, true] {
            to.run("DROP TABLE IF EXISTS t");
            if existing {
                to.run(&create);
            }
            let what = format!("{mode:?} {existing}");
            copy(&from, &to, &["t"], mode, &format!("{n}{existing}"))
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            let source = connector(Role::Source, &to.settings());
            let copied = driver::read_table(&source, "t", 1, 0).unwrap();
            assert_eq!(copied.rows, original.rows, "{what}");
            if existing {
                assert_eq!(shape(&to, "t"), shape(&from, "t"), "{what}");
            }
        }
    }
}

#[test]
fn json_keeps_every_byte_if_it_is_text() {
    let db = Database::new();
    let json = |name| TableDef::new(name, &[("id", T::Int64), ("j", T::Json)], &["id"]);
    let own = [("b", json!({"json_type": "longtext", "lock_timeout": 5}))];
    let text = "{\"b\" :1.50, \"a\":1, \"a\":2}";
    let rows = [vec![Cell::Int(1), Cell::text(text)]];
    for (run, mode) in [Replace, Merge, Append].into_iter().enumerate() {
        for name in ["a", "b"] {
            let sink = connector_for(Role::Sink, &db.settings(), &own).unwrap();
            db.run(&format!("DROP TABLE IF EXISTS {name}"));
            load(sink, &run.to_string(), mode, &json(name), &rows).unwrap();
        }
        let kinds = db.column(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_schema = database() AND column_name = 'j' ORDER BY table_name",
        );
        let first = if is_maria() { "longtext" } else { "json" };
        assert_eq!(kinds, [Some(first.into()), Some("longtext".into())]);
        assert_eq!(db.value("SELECT j FROM b").unwrap(), text);
    }
}

#[test]
fn keys_that_are_the_same_for_the_target_are_refused_or_found() {
    let table = TableDef::new("t", &[("k", T::Text), ("v", T::Int64)], &["k"]);
    let row = |k: &str, v| vec![Cell::text(k), Cell::Int(v)];
    let latin = "varchar(9) CHARACTER SET latin1 COLLATE latin1_swedish_ci";
    for kind in ["varchar(9) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci", latin] {
        let db = Database::new();
        db.run(&format!("CREATE TABLE t (k {kind} PRIMARY KEY, v bigint)"));
        put(&db, &table, &[row("a", 1), row("é", 2)], Merge, "1").unwrap();
        put(&db, &table, &[row("A", 3), row("z", 4)], Merge, "2").unwrap();
        assert_eq!(count(&db, "t"), 3, "{kind}");
        assert_eq!(db.value("SELECT v FROM t WHERE k = 'a'").unwrap(), "3");
        let e = put(&db, &table, &[row("B", 1), row("b", 2)], Merge, "3").unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData);
        assert!(e.message.contains("collation of \"k\""), "{e}");
        let long = put(&db, &table, &[row("0123456789", 1)], Merge, "4").unwrap_err();
        assert_eq!(long.class, ErrorClass::BadData, "{long}");
        assert_eq!(count(&db, "t"), 3);
    }
    let db = Database::new();
    db.run(&format!("CREATE TABLE t (k {latin} PRIMARY KEY, v bigint)"));
    let e = put(&db, &table, &[row("𝄞", 1)], Merge, "1").unwrap_err();
    assert!(e.message.contains("character set latin1"), "{e}");
    // A table that Elver makes tells all of them apart, also by spaces at the end.
    let db = Database::new();
    let rows = [row("a", 1), row("A", 2), row("a ", 3), row("á", 4), row("", 5)];
    put(&db, &table, &rows, Merge, "1").unwrap();
    put(&db, &table, &rows, Merge, "2").unwrap();
    assert_eq!(count(&db, "t"), 5);
    let e = put(&db, &table, &[row(&"x".repeat(769), 1)], Merge, "3").unwrap_err();
    assert_eq!(e.class, ErrorClass::BadData, "{e}");
}

/// Each of these makes `ON DUPLICATE KEY UPDATE` unfit, or the join slow.
#[test]
fn a_merge_finds_its_rows_whatever_the_table_is_like() {
    for (what, columns, more) in [
        ("another unique index", "id bigint PRIMARY KEY, v varchar(20), UNIQUE (v)", ""),
        ("no key", "id bigint, v varchar(20)", ""),
        (
            "another key",
            "n bigint AUTO_INCREMENT PRIMARY KEY, id bigint, v varchar(20), KEY (id)",
            "",
        ),
        (
            "a trigger",
            "id bigint PRIMARY KEY, v varchar(20)",
            "CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET new.v = \
             if(new.id < 5, 'wrong', new.v)",
        ),
        ("a column without a default", "id bigint PRIMARY KEY, v varchar(20), o int NOT NULL", ""),
    ] {
        let db = Database::new();
        db.run(&format!("CREATE TABLE t ({columns})"));
        let extra = if what.starts_with("a column") { ", o" } else { "" };
        let value = if extra.is_empty() { "" } else { ", 9" };
        db.run(&format!(
            "INSERT INTO t (id, v{extra}) VALUES (1, 'a'{value}), (2, 'b'{value}), (3, 'c'{value})"
        ));
        db.run(more);
        let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
        let row = |id, v: &str| vec![Cell::Int(id), Cell::text(v)];
        let mut rows = vec![row(1, "x"), row(3, "y")];
        if extra.is_empty() {
            rows.push(row(7, "z"));
        }
        // The later row for a key wins.
        rows.push(row(1, "x2"));
        put(&db, &table, &rows, Merge, "1").unwrap_or_else(|e| panic!("{what}: {e}"));
        let found = db.column("SELECT v FROM t ORDER BY id").into_iter().flatten();
        let mut expected = vec!["x2", "b", "y"];
        expected.extend(extra.is_empty().then_some("z"));
        assert_eq!(found.collect::<Vec<_>>(), expected, "{what}");
    }
}

#[test]
fn columns_change_and_keep_the_rest_of_what_they_are() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int NOT NULL COMMENT 'the, id', a smallint NOT NULL DEFAULT 5 \
         COMMENT 'NOT NULL', b varchar(9) NOT NULL, c decimal(5,2), PRIMARY KEY (id), KEY (a));\n\
         INSERT INTO t VALUES (1, 2, 'x', 1.5)",
    );
    let table = TableDef::new(
        "t",
        &[
            ("id", T::Int64),
            ("a", T::Int32),
            ("b", T::Text),
            ("c", T::Decimal { precision: 20, scale: 4 }),
            ("new", T::Text),
            ("at", T::Timestamp { utc: true }),
        ],
        &["id"],
    );
    let row = vec![
        Cell::Int(1 << 40),
        Cell::Int(1 << 20),
        Cell::Null,
        Cell::decimal(12345),
        Cell::text("n"),
        Cell::Int(1),
    ];
    let mut table = table;
    table.schema.fields.iter_mut().skip(1).for_each(|f| f.nullable = true);
    put(&db, &table, &[row], Append, "1").unwrap();
    let shape = shape(&db, "t");
    for part in ["COMMENT 'the, id'", "DEFAULT 5", "COMMENT 'NOT NULL'", "\"a\" int", "KEY \"a\""] {
        assert!(shape.replace("'5'", "5").contains(part), "{part}: {shape}");
    }
    let rows = db.rows("SELECT id, a, b, c, new FROM t ORDER BY id");
    let text = |v: &[&str]| v.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>();
    assert_eq!(rows[0][..4], text(&["1", "2", "x", "1.5000"]));
    let id = (1i64 << 40).to_string();
    assert_eq!(rows[1][0], Some(id));
    assert_eq!(rows[1][2], None);
}

#[test]
fn partitioned_targets_take_every_mode() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id bigint PRIMARY KEY, v longtext) PARTITION BY RANGE (id) \
         (PARTITION a VALUES LESS THAN (50), PARTITION b VALUES LESS THAN MAXVALUE)",
    );
    let (table, rows) = numbers("t", 0..100);
    put(&db, &table, &rows, Append, "1").unwrap();
    put(&db, &table, &rows, Merge, "2").unwrap();
    assert_eq!(count(&db, "t"), 100);
    put(&db, &table, &rows[40..60], Replace, "3").unwrap();
    assert_eq!((count(&db, "t PARTITION (a)"), count(&db, "t")), (10, 20));
}

#[test]
fn a_view_is_refused_and_missing_databases_are_made() {
    let db = Database::new();
    db.run("CREATE VIEW w AS SELECT 1 AS id;\nCREATE TABLE m (id bigint, v text) ENGINE=MyISAM");
    let (table, rows) = numbers("w", 0..1);
    let e = put(&db, &table, &rows, Append, "1").unwrap_err();
    assert!(e.message.contains("is a view; load into a table"), "{e}");
    let (table, rows) = numbers("m", 0..1);
    for mode in [Append, Merge] {
        let e = put(&db, &table, &rows, mode, "1").unwrap_err();
        assert!(e.message.contains("ENGINE=InnoDB"), "{e}");
    }

    let other = format!("{}_x", db.name);
    let sink = sink(&db, json!({}));
    lock(&sink, &[stream(&format!("{other}.t"))], "1").unwrap();
    assert_eq!(count(&db, &format!("{other}._etl_commits")), 0);
    drop(sink);
    db.run(&format!("DROP DATABASE {other}"));
    let none = connector(Role::Sink, &json!({"url": server()}));
    let e = lock(&none, &[stream("t")], "1").unwrap_err();
    assert!(e.message.contains("write the database before \"t\""), "{e}");
}

#[test]
fn names_may_be_as_long_and_odd_as_the_server_allows() {
    let db = Database::new();
    for name in ["é".repeat(64), "a\"b`c'd e".into(), "Ünï".into()] {
        let (mut table, rows) = numbers(&name, 0..3);
        table.schema.fields[1].name = "x\"`'; \\".into();
        for (run, mode) in [Replace, Merge, Append, Replace].into_iter().enumerate() {
            put(&db, &table, &rows, mode, &run.to_string()).unwrap();
        }
        assert_eq!(count(&db, &quote(&name)), 3);
    }
    let (table, rows) = numbers(&"x".repeat(65), 0..3);
    let e = put(&db, &table, &rows, Append, "1").unwrap_err();
    assert!(e.message.contains("longer than 64"), "{e}");
}

/// Changing a table has to wait for those who read it, but not for ever.
#[test]
fn a_reader_in_the_way_is_waited_for() {
    let db = Database::new();
    let (table, rows) = numbers("t", 0..10);
    put(&db, &table, &rows, Replace, "1").unwrap();
    let mut reader = db.client();
    reader.query_drop("BEGIN").unwrap();
    reader.query_drop("DO (SELECT count(*) FROM t)").unwrap();
    let e = load(sink(&db, json!({"lock_timeout": 1})), "2", Replace, &table, &rows).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert_eq!(count(&db, "t"), 10);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_secs(7));
            reader.query_drop("COMMIT").unwrap();
        });
        let start = Instant::now();
        put(&db, &table, &rows[..5], Replace, "3").unwrap();
        assert!(start.elapsed() > Duration::from_secs(5));
    });
    assert_eq!(count(&db, "t"), 5);
}

#[test]
fn only_one_run_loads_a_table() {
    let db = Database::new();
    let first = sink(&db, json!({}));
    lock(&first, &[stream("a"), stream("b")], "1").unwrap();
    let second = sink(&db, json!({}));
    let e = lock(&second, &[stream("b")], "2").unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient);
    assert!(e.message.contains("is being loaded by another run (connection "), "{e}");
    lock(&second, &[stream("c")], "2").unwrap();
    drop(first);
    lock(&sink(&db, json!({})), &[stream("b")], "3").unwrap();
}

#[test]
fn rows_longer_than_the_server_takes_are_refused_by_name() {
    let db = Database::new();
    connect(None).query_drop("SET GLOBAL max_allowed_packet = 67108864").unwrap();
    let table = TableDef::new("t", &[("v", T::Text)], &[]);
    let row = |length: usize| vec![vec![Cell::text("x".repeat(length))]];
    for bulk in ["insert", "auto"] {
        let sink = || sink(&db, json!({ "bulk": bulk }));
        // More than one packet of the protocol.
        load(sink(), bulk, Append, &table, &row(17 << 20)).unwrap();
        let long = load(sink(), &format!("{bulk}2"), Append, &table, &row((64 << 20) + 1));
        // LOAD DATA knows no such limit.
        if bulk == "insert" {
            let e = long.unwrap_err();
            assert_eq!(e.class, ErrorClass::BadData, "{e}");
            assert!(e.message.contains("max_allowed_packet"), "{e}");
        } else {
            long.unwrap();
        }
    }
    let short = Some((17 << 20).to_string());
    let long = Some(((64 << 20) + 1).to_string());
    assert_eq!(
        db.column("SELECT length(v) FROM t ORDER BY 1 * length(v)"),
        [short.clone(), short, long]
    );
}

#[test]
fn rows_that_vanish_from_staging_are_missed() {
    for mode in [Append, Replace, Merge] {
        let db = Database::new();
        db.run(
            "CREATE TABLE t (id bigint, v text);\nCREATE TRIGGER g BEFORE INSERT ON t \
                FOR EACH ROW SET new.v = new.v",
        );
        let (table, rows) = numbers("t", 0..100);
        let sink = sink(&db, json!({"bulk": "insert"}));
        let (loader, status) = Loader::lock(sink, "t", "1").unwrap();
        loader.prepare(&table, mode, &status).unwrap();
        loader.write(&table, 0, &rows).unwrap();
        let stage = leftovers(&db).remove(0).unwrap();
        db.run(&format!("DELETE FROM {stage} WHERE id = 5"));
        let e = loader.commit(0, true, 100).unwrap_err();
        assert!(e.message.contains("refusing to commit"), "{mode:?}: {e}");
        assert_eq!(count(&db, "t"), 0, "{mode:?}");
    }
}

// Connections that break.

/// Passes everything on, until a statement that is to be the last.
struct Proxy {
    port: u16,
    /// How many more statements pass. Below zero: all of them.
    left: Arc<AtomicI64>,
}

impl Proxy {
    /// `seen`: whether the server still gets the last statement.
    fn start(seen: bool) -> Self {
        let left = Arc::new(AtomicI64::new(-1));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let counted = left.clone();
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let client = client.unwrap();
                let (host, port, ..) = address();
                let server = TcpStream::connect((host, port)).unwrap();
                let (mut from, mut to) = (server.try_clone().unwrap(), client.try_clone().unwrap());
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(Shutdown::Both);
                });
                let left = counted.clone();
                std::thread::spawn(move || pump(client, server, &left, seen));
            }
        });
        Self { port, left }
    }
}

fn pump(mut client: TcpStream, mut server: TcpStream, left: &AtomicI64, seen: bool) {
    loop {
        let mut packet = vec![0; 4];
        if client.read_exact(&mut packet).is_err() {
            break;
        }
        let length = u32::from_le_bytes([packet[0], packet[1], packet[2], 0]) as usize;
        packet.resize(4 + length, 0);
        if client.read_exact(&mut packet[4..]).is_err() {
            break;
        }
        // The first packet of something new.
        let last = packet[3] == 0 && left.load(SeqCst) >= 0 && left.fetch_sub(1, SeqCst) == 0;
        if last && !seen {
            break;
        }
        if server.write_all(&packet).is_err() || last {
            break;
        }
    }
    // The client learns at once; the server only once it is done.
    let _ = client.shutdown(Shutdown::Both);
    let _ = server.shutdown(Shutdown::Write);
    std::thread::sleep(Duration::from_millis(200));
    let _ = server.shutdown(Shutdown::Both);
}

/// What was there before the load that breaks.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Before {
    Nothing,
    Rows,
    /// Rows, and a trigger that keeps the table from being replaced by another.
    Fixed,
}

/// Cuts the connection at every single statement of a commit, with and without the server seeing
/// it. Whoever comes next finds all of the load or nothing of it, and a receipt that says which.
#[test]
fn a_commit_that_breaks_at_any_statement_leaves_all_or_nothing() {
    use Before::*;
    let paths = [
        (Replace, Rows, false),
        (Replace, Fixed, false),
        (Append, Nothing, false),
        (Append, Rows, false),
        (Append, Fixed, true),
        (Merge, Rows, false),
        (Merge, Nothing, false),
    ];
    let mut unknown = 0;
    for (mode, before, insert) in paths {
        let what = format!("{mode:?} {before:?}");
        for seen in [false, true] {
            for cut in 0.. {
                let db = Database::new();
                let old = if [Rows, Fixed].contains(&before) { 10 } else { 0 };
                if before != Nothing {
                    db.run("CREATE TABLE t (id bigint, v longtext) COLLATE utf8mb4_bin");
                    db.run("INSERT INTO t VALUES (100,''),(1,''),(2,''),(3,''),(4,''),(5,''),(6,''),(7,''),(8,''),(9,'')");
                }
                if before == Fixed {
                    db.run("CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET new.v = new.v");
                }
                let proxy = Proxy::start(seen);
                let bulk = if insert { "insert" } else { "auto" };
                let config = json!({"port": proxy.port, "sslmode": "disable", "bulk": bulk,
                                    "allow_public_key_retrieval": true});
                let (table, rows) = numbers("t", 0..50);
                let (loader, status) = Loader::lock(sink(&db, config), "t", "r").unwrap();
                loader.prepare(&table, mode, &status).unwrap();
                loader.write(&table, 0, &rows).unwrap();
                proxy.left.store(cut, SeqCst);
                let done = loader.commit(0, true, 50);
                let ended = proxy.left.swap(-1, SeqCst) >= 0;
                drop(loader);

                let next = sink(&db, json!({}));
                let deadline = Instant::now() + Duration::from_secs(20);
                while let Err(e) = lock(&next, &[stream("t")], "r") {
                    let wait = e.class == ErrorClass::Transient && Instant::now() < deadline;
                    assert!(wait, "{what} {cut}: {e}");
                }
                let found = lookup(&next, "r", 0).unwrap().is_some();
                let exists = db.value("SHOW TABLES LIKE 't'").is_some();
                let now = if exists { count(&db, "t") } else { 0 };
                let new = match mode {
                    Replace => 50,
                    Append => old + 50,
                    Merge if old > 0 => 51,
                    Merge => 50,
                };
                assert_eq!(now, if found { new } else { old }, "{what} {cut} {seen}: {done:?}");
                match &done {
                    Ok(()) => assert!(found, "{what} {cut}"),
                    Err(e) if e.class == ErrorClass::CommitUnknown => unknown += 1,
                    Err(e) => assert!(!found, "{what} {cut}: said it failed: {e}"),
                }
                assert_eq!(leftovers(&db), [], "{what} {cut}");
                if ended {
                    done.unwrap();
                    assert!(cut > 5, "{what}: only {cut} statements");
                    break;
                }
            }
        }
    }
    assert!(unknown >= 2 * paths.len(), "{unknown} commits were cut in the middle");
}

/// The server ends the connection itself.
#[test]
fn a_connection_ended_by_the_server_loses_nothing_and_doubles_nothing() {
    let db = Database::new();
    let (table, rows) = numbers("t", 0..2000);
    let mut expected = 0;
    for round in 0..30u64 {
        let run = format!("r{round}");
        let (loader, status) = Loader::lock(sink(&db, json!({})), "t", &run).unwrap();
        loader.prepare(&table, Append, &status).unwrap();
        loader.write(&table, 0, &rows).unwrap();
        let done = std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut client = db.client();
                std::thread::sleep(Duration::from_micros(300 * round));
                let sql = "SELECT id FROM information_schema.processlist \
                           WHERE db = database() AND id <> connection_id()";
                for id in client.query::<u64, _>(sql).unwrap_or_default() {
                    let _ = client.query_drop(format!("KILL {id}"));
                }
            });
            loader.commit(0, true, 2000)
        });
        drop(loader);
        let next = sink(&db, json!({}));
        while lock(&next, &[stream("t")], &run).is_err() {}
        let found = lookup(&next, &run, 0).unwrap().is_some();
        match done {
            Ok(()) => assert!(found),
            Err(e) if e.class == ErrorClass::CommitUnknown => {}
            Err(e) => assert!(!found, "said it failed, but it did not: {e}"),
        }
        expected += if found { 2000 } else { 0 };
        let exists = db.value("SHOW TABLES LIKE 't'").is_some();
        assert_eq!(if exists { count(&db, "t") } else { 0 }, expected);
    }
}

// Bad rows.

fn outside(check: impl Fn(&Outside)) {
    let (db, lanes) = (Database::new(), Lanes::new());
    check(&Outside {
        sink: &|| sink(&db, json!({})),
        // MySQL takes defaults of long texts only as expressions.
        run: &|sql| db.client().query_drop(sql.replace("DEFAULT 'd'", "DEFAULT ('d')")).is_ok(),
        number: &|sql| db.value(sql).unwrap().parse().unwrap(),
        lanes: lanes.path(),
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

/// A second target for bad rows must not cost the first one its short way in.
#[test]
fn rows_go_straight_into_the_target_while_bad_rows_are_saved() {
    let (db, lanes) = (Database::new(), Lanes::new());
    for errors in ["a_errors", "z_errors"] {
        db.run("DROP TABLE IF EXISTS t;\nCREATE TABLE t (id bigint, v longtext);\nINSERT INTO t VALUES (0, '')");
        let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &[]);
        let rows = [vec![Cell::Int(1), Cell::text("new")]];
        let both = Both {
            table: &table,
            mode: Append,
            rows: &rows,
            errors,
            errors_mode: Append,
            bad: &["a"],
        };
        let sink = sink(&db, json!({}));
        let commit = both.stage(&sink, lanes.path(), errors).unwrap();
        assert_eq!(leftovers(&db).len(), 1, "only bad rows are staged");
        assert_eq!(count(&db, "t"), 1);
        sink.call(Request::Commit(commit)).unwrap();
        assert_eq!((count(&db, "t"), count(&db, errors)), (2, 1));
    }
}

#[test]
fn a_refused_row_is_not_shown() {
    let db = Database::new();
    db.run("CREATE TABLE t (id bigint PRIMARY KEY, v text);\nINSERT INTO t VALUES (70707, 'old')");
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let row = vec![Cell::Int(70707), Cell::text("new")];
    for bulk in ["auto", "insert"] {
        let sink = sink(&db, json!({ "bulk": bulk }));
        let e = load(sink, "1", Append, &table, std::slice::from_ref(&row)).unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData, "{e}");
        assert!(e.message.contains("Duplicate entry"), "{e}");
        assert!(!e.message.contains("70707"), "{e}");
    }
}
