//! What the conformance suite cannot know about reading: the server's own types and objects.

mod support;

use elver_sdk::protocol::{ColumnType as T, *};
use elver_testkit::data::Cell;
use elver_testkit::driver::{self, bad_rows, discover};
use mysql::prelude::Queryable;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};
use support::*;

fn source(db: &Database, more: Value) -> client::Client {
    let mut config = db.settings();
    config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    connector(Role::Source, &config)
}

/// The type of a column and the values read from it, with those that were rejected.
fn column(db: &Database, ty: &str, values: &[&str], more: Value) -> (T, Vec<Cell>, Vec<String>) {
    let mut client = db.client();
    // Dates that are none have to get in somehow.
    client.query_drop("SET SESSION sql_mode = 'ANSI_QUOTES,NO_BACKSLASH_ESCAPES'").unwrap();
    client.query_drop("DROP TABLE IF EXISTS v").unwrap();
    client
        .query_drop(format!("CREATE TABLE v (n int AUTO_INCREMENT PRIMARY KEY, v {ty})"))
        .unwrap_or_else(|e| panic!("{ty}: {e}"));
    for value in values {
        let sql = format!("INSERT INTO v (v) VALUES ({value})");
        client.query_drop(&sql).unwrap_or_else(|e| panic!("{ty}: {sql}: {e}"));
    }
    let source = source(db, more);
    open(&source, &["v"], None, ReadMode::Table).unwrap();
    let columns = Some(vec!["v".to_string()]);
    let plan = plan(&source, 0, ReadSpec { columns, max_rejected: 100, ..spec(1) }).unwrap();
    let (rows, rejected) = read(&source, 0, &plan).unwrap_or_else(|e| panic!("{ty}: {e}"));
    let ty = plan.schema.fields[0].ty.clone();
    (ty, rows.into_iter().flatten().collect(), rejected.samples)
}

#[test]
fn every_type_is_carried_exactly() {
    let db = Database::new();
    let text = |v: &[&str]| v.iter().map(|v| Cell::text(*v)).collect::<Vec<_>>();
    let int = |v: &[i64]| v.iter().map(|v| Cell::Int(*v)).collect::<Vec<_>>();
    let bytes = |v: &[&[u8]]| v.iter().map(|v| Cell::Bytes(v.to_vec())).collect::<Vec<_>>();
    let decimal = |precision, scale| T::Decimal { precision, scale };
    let nines = "9".repeat(65);
    // Each type, what it becomes, and pairs of what is stored and what is read.
    let mut cases: Vec<(&str, T, Vec<&str>, Vec<Cell>)> = vec![
        ("tinyint(1)", T::Bool, vec!["1", "0"], vec![Cell::Bool(true), Cell::Bool(false)]),
        ("tinyint", T::Int16, vec!["-128", "127"], int(&[-128, 127])),
        ("tinyint unsigned", T::Int16, vec!["255"], int(&[255])),
        ("smallint", T::Int16, vec!["-32768", "32767"], int(&[-32768, 32767])),
        ("smallint unsigned", T::Int32, vec!["65535"], int(&[65535])),
        ("mediumint", T::Int32, vec!["-8388608", "8388607"], int(&[-8388608, 8388607])),
        ("mediumint unsigned", T::Int32, vec!["16777215"], int(&[16777215])),
        ("int", T::Int32, vec!["-2147483648", "2147483647"], int(&[-2147483648, 2147483647])),
        ("int unsigned", T::Int64, vec!["4294967295"], int(&[4294967295])),
        (
            "bigint",
            T::Int64,
            vec!["-9223372036854775808", "9223372036854775807"],
            int(&[i64::MIN, i64::MAX]),
        ),
        (
            "bigint unsigned",
            decimal(20, 0),
            vec!["18446744073709551615", "0"],
            vec![Cell::decimal(u64::MAX.into()), Cell::decimal(0)],
        ),
        ("year", T::Int16, vec!["1901", "2155", "0"], int(&[1901, 2155, 0])),
        (
            "decimal(10,2)",
            decimal(10, 2),
            vec!["-0.05", "99999999.99"],
            vec![Cell::decimal(-5), Cell::decimal(9_999_999_999)],
        ),
        (
            "decimal(38,30)",
            decimal(38, 30),
            vec!["-99999999.999999999999999999999999999999"],
            vec![Cell::decimal(-(10i128.pow(38) - 1))],
        ),
        ("decimal(65,0)", T::NumericText, vec![&nines], text(&[&nines])),
        ("decimal(50,2)", T::NumericText, vec!["1.5"], text(&["1.50"])),
        (
            "decimal(40,1) unsigned zerofill",
            T::NumericText,
            vec!["0", "0.5", "120"],
            text(&["0.0", "0.5", "120.0"]),
        ),
        ("decimal(65,30)", T::NumericText, vec!["100", "1.50"], text(&["100", "1.5"])),
        (
            "float",
            T::Float32,
            vec!["0.1", "-3.4028234e38"],
            vec![Cell::float(f64::from(0.1f32)), Cell::float(f64::from(f32::MIN))],
        ),
        (
            "double",
            T::Float64,
            vec!["0.1", "1.7976931348623157e308"],
            vec![Cell::float(0.1), Cell::float(f64::MAX)],
        ),
        ("char(4)", T::Text, vec!["'ab'"], text(&["ab"])),
        ("varchar(5)", T::Text, vec!["'ab '", "''"], text(&["ab ", ""])),
        ("text", T::Text, vec!["'é𝄞\n\t\\'"], text(&["é𝄞\n\t\\"])),
        ("text character set latin1", T::Text, vec!["'é€'"], text(&["é€"])),
        ("varchar(9) character set utf16", T::Text, vec!["'é𝄞'"], text(&["é𝄞"])),
        ("enum('sad','it''s')", T::Text, vec!["'it''s'", "1"], text(&["it's", "sad"])),
        ("set('a','b')", T::Text, vec!["'b,a'", "''"], text(&["a,b", ""])),
        ("binary(3)", T::Binary, vec!["X'01'"], bytes(&[b"\x01\0\0"])),
        ("varbinary(3)", T::Binary, vec!["X'01FF'"], bytes(&[b"\x01\xff"])),
        ("blob", T::Binary, vec!["X'00FF'", "''"], bytes(&[b"\0\xff", b""])),
        ("bit(1)", T::Bool, vec!["b'1'", "b'0'"], vec![Cell::Bool(true), Cell::Bool(false)]),
        ("bit(12)", T::Binary, vec!["b'100000000001'"], bytes(&[b"\x08\x01"])),
        ("date", T::Date, vec!["'1970-01-02'", "'9999-12-31'"], int(&[1, 2_932_896])),
        ("time", T::Time, vec!["'23:59:59'"], int(&[86_399_000_000])),
        ("time(6)", T::Time, vec!["'00:00:00.000001'"], int(&[1])),
        (
            "datetime(6)",
            T::Timestamp { utc: false },
            vec!["'1969-12-31 23:59:59.999999'", "'9999-12-31 23:59:59.999999'"],
            int(&[-1, 253_402_300_799_999_999]),
        ),
        ("datetime", T::Timestamp { utc: false }, vec!["'1970-01-01'"], int(&[0])),
        ("datetime(6) COMMENT 'UTC'", T::Timestamp { utc: true }, vec!["'1970-01-01'"], int(&[0])),
        // The session of the test is in UTC.
        (
            "timestamp(3) null",
            T::Timestamp { utc: true },
            vec!["'2038-01-19 03:14:07.999'"],
            int(&[2_147_483_647_999_000]),
        ),
        (
            "longtext COMMENT 'JSON'",
            T::Json,
            vec!["'{\"b\" :1,\"b\":2}'"],
            text(&["{\"b\" :1,\"b\":2}"]),
        ),
        (
            "point",
            T::Binary,
            vec!["ST_GeomFromText('POINT(1 2)')"],
            bytes(&[b"\x01\x01\0\0\0\0\0\0\0\0\0\xf0\x3f\0\0\0\0\0\0\0\x40"]),
        ),
    ];
    let id = "00112233-4455-6677-8899-aabbccddeeff";
    let id_text = format!("'{id}'");
    let id_bytes: Vec<u8> = (0..16).map(|i| i * 0x11).collect();
    if is_maria() {
        cases.extend([
            ("uuid", T::Uuid, vec![&*id_text], vec![Cell::Bytes(id_bytes)]),
            ("json", T::Json, vec!["'{\"b\" :1}'"], text(&["{\"b\" :1}"])),
            ("inet6", T::Text, vec!["'::1'"], text(&["::1"])),
        ]);
    } else {
        cases.extend([
            ("char(36) COMMENT 'UUID'", T::Uuid, vec![&*id_text], vec![Cell::Bytes(id_bytes)]),
            ("char(36)", T::Text, vec![&*id_text], text(&[id])),
            ("json", T::Json, vec!["'{\"b\" :1.50}'"], text(&["{\"b\": 1.5}"])),
            // Longitude first, whatever the server thinks.
            (
                "point srid 4326",
                T::Binary,
                vec!["ST_GeomFromText('POINT(1 2)', 4326, 'axis-order=long-lat')"],
                bytes(&[b"\x01\x01\0\0\0\0\0\0\0\0\0\xf0\x3f\0\0\0\0\0\0\0\x40"]),
            ),
        ]);
    }
    let vector = if is_maria() { version().1 >= (11, 7) } else { version().1 >= (9, 0) };
    if vector && is_maria() {
        cases.push(("vector(2)", T::Text, vec!["VEC_FromText('[1,2.5]')"], text(&["[1,2.5]"])));
    } else if vector {
        let expected = text(&["[1.00000e+00,2.50000e+00]"]);
        cases.push(("vector(2)", T::Text, vec!["STRING_TO_VECTOR('[1,2.5]')"], expected));
    }
    for (ty, expected, values, cells) in cases {
        let values: Vec<_> = values.into_iter().chain(["NULL"]).collect();
        let cells: Vec<_> = cells.into_iter().chain([Cell::Null]).collect();
        assert_eq!(column(&db, ty, &values, json!({})), (expected, cells, vec![]), "{ty}");
    }
}

#[test]
fn values_without_a_counterpart_are_rejected_and_named() {
    let db = Database::new();
    for (ty, values, good, words) in [
        ("tinyint(1)", vec!["1", "2", "-1"], 1, "set `types` to smallint"),
        ("time", vec!["'-00:00:01'", "'24:00:00'", "'838:59:59'", "0"], 1, "24 hours"),
        ("date", vec!["'0000-00-00'", "'2024-00-10'", "'2024-05-00'"], 0, "zero_dates"),
        ("datetime", vec!["'0000-00-00 00:00:00'"], 0, "zero_dates"),
        ("timestamp null", vec!["'0000-00-00 00:00:00'"], 0, "zero_dates"),
        ("longtext COMMENT 'JSON'", vec!["'{'", "'1'"], 1, "not JSON"),
        ("char(36) COMMENT 'UUID'", vec!["'x'"], 0, "not a UUID"),
    ] {
        let (_, cells, bad) = column(&db, ty, &values, json!({}));
        assert_eq!((cells.len(), bad.len()), (good, values.len() - good), "{ty}");
        assert!(bad.iter().all(|b| b.contains(words) && b.contains("\"v\"")), "{ty}: {bad:?}");
    }
    let zero = json!({"zero_dates": "as_null"});
    let (_, cells, bad) = column(&db, "date not null", &["'0000-00-00'"], zero);
    assert_eq!((cells, bad.len()), (vec![Cell::Null], 0));
}

#[test]
fn columns_can_be_read_as_other_types() {
    let db = Database::new();
    let one = |ty: &str, value: &str, wanted: &str| {
        let (ty, cells, bad) = column(&db, ty, &[value], json!({"types": {"V": wanted}}));
        assert_eq!(bad.len(), 0);
        (ty, cells.into_iter().next().unwrap())
    };
    assert_eq!(one("tinyint(1)", "7", "smallint"), (T::Int16, Cell::Int(7)));
    assert_eq!(one("tinyint(1)", "-7", "bigint"), (T::Int64, Cell::Int(-7)));
    assert_eq!(one("tinyint", "1", "bool"), (T::Bool, Cell::Bool(true)));
    let utc = T::Timestamp { utc: true };
    assert_eq!(
        one("datetime", "'1970-01-01 00:00:01'", "timestamptz"),
        (utc, Cell::Int(1_000_000))
    );
    for (ty, value, expected) in [
        ("time", "'-838:59:59'", "-838:59:59"),
        ("date", "'0000-00-00'", "0000-00-00"),
        ("bit(12)", "b'101'", "5"),
        ("varbinary(3)", "X'01FF'", "01FF"),
        ("decimal(5,2)", "1.5", "1.50"),
        ("point", "ST_GeomFromText('POINT(1 2)')", "POINT(1 2)"),
        ("json", "'[1]'", "[1]"),
    ] {
        assert_eq!(one(ty, value, "text"), (T::Text, Cell::text(expected)), "{ty}");
    }
    let config = json!({"url": db.url(), "types": {"v": "smallint"}});
    db.run("CREATE TABLE w (v bigint)");
    let e = open(&connector(Role::Source, &config), &["w"], None, ReadMode::Table).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    assert!(e.message.contains("cannot be read as that"), "{e}");
}

#[test]
fn rejected_rows_are_kept_as_the_server_has_them() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, a tinyint(1), b varchar(9), c blob, d datetime(3), \
         e time, f double);\nINSERT INTO t VALUES (1, 1, 'x', 'y', NULL, NULL, 1), \
         (2, 5, NULL, X'00FF', '2024-01-02 03:04:05.6', '25:00:00', 0.5)",
    );
    let source = source(&db, json!({}));
    let (good, bad) = bad_rows(&source, "t", None, &[]).unwrap();
    assert_eq!((good, bad.len()), (1, 1));
    let (place, _, column, raw, _) = &bad[0];
    assert_eq!((place, &**column), (&format!("{}.t", db.name), "a"));
    let raw: Value = serde_json::from_str(raw).unwrap();
    let expected = json!({"id": 2, "a": 5, "b": null, "c": "0x00ff", "e": "25:00:00", "f": "0.5",
                          "d": "2024-01-02 03:04:05.600000"});
    assert_eq!(raw, expected);
    // A null where the user wants none.
    let (good, bad) = bad_rows(&source, "t", Some(&["id", "b"]), &["b"]).unwrap();
    assert_eq!((good, bad.len(), &*bad[0].2), (1, 1, "b"));
}

#[test]
fn tables_and_views_are_found_but_not_what_belongs_to_elver_or_the_server() {
    let db = Database::new();
    let other = Database::new();
    other.run("CREATE TABLE o (id int)");
    db.run(
        "CREATE TABLE t (a int, b varchar(9), PRIMARY KEY (b, a));\n\
         CREATE VIEW w AS SELECT a FROM t;\n\
         CREATE TABLE gone (x int);\nCREATE VIEW broken AS SELECT x FROM gone;\nDROP TABLE gone;\n\
         CREATE TABLE _etl_commits (x int);\nCREATE TABLE _elver_stage_x (x int);\n\
         CREATE TABLE \"od\"\"d na`me\" (\"q\"\"`uo\" int);\nINSERT INTO \"od\"\"d na`me\" VALUES (4)",
    );
    let one = source(&db, json!({}));
    let mut found = discover(&one).unwrap();
    found.sort_by(|a, b| a.id.name.cmp(&b.id.name));
    let names: Vec<_> = found.iter().map(|s| (s.id.namespace.clone(), &*s.id.name)).collect();
    assert_eq!(names, [(None, "od\"d na`me"), (None, "t"), (None, "w")]);
    assert_eq!(found[1].primary_key, ["b", "a"]);
    let odd = driver::read_table(&one, "od\"d na`me", 1, 0).unwrap();
    assert_eq!((&*odd.schema.fields[0].name, odd.rows), ("q\"`uo", vec![vec![Cell::Int(4)]]));

    // Without a database, all of them are there, with their names.
    let all = connector(Role::Source, &json!({"url": server()}));
    let ids: Vec<_> = discover(&all).unwrap().into_iter().map(|s| s.id).collect();
    assert!(ids.contains(&stream(&format!("{}.o", other.name))));
    assert!(ids.iter().all(|id| id.namespace.as_deref() != Some("mysql")));
    let e = open(&all, &["o"], None, ReadMode::Table).unwrap_err();
    assert!(e.message.contains("write the database before \"o\""), "{e}");
    let name = format!("{}.t", db.name);
    open(&all, &[&name], None, ReadMode::Table).unwrap();
    let e = open(&one, &["nothing"], None, ReadMode::Table).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
}

/// A table with keys from 1 to `rows`, large enough for several lanes. The server counts its rows
/// from so many pages that it does not guess: that decides how a table is split.
fn large(db: &Database, name: &str, key: &str, rows: u32) {
    db.run(&format!(
        "CREATE TABLE {name} (k {key} PRIMARY KEY, n bigint NOT NULL) \
         STATS_SAMPLE_PAGES = 10000 STATS_AUTO_RECALC = 0;\n\
         INSERT INTO {name} VALUES (1, 1)"
    ));
    let mut have = 1;
    while have < rows {
        let more = have.min(rows - have);
        db.run(&format!(
            "INSERT INTO {name} SELECT n + {have}, n + {have} FROM {name} WHERE n <= {more}"
        ));
        have += more;
    }
    db.rows(&format!("ANALYZE TABLE {name}"));
}

fn sum(rows: &[Vec<Cell>], column: usize) -> i64 {
    rows.iter().map(|r| if let Cell::Int(v) = r[column] { v } else { panic!() }).sum()
}

#[test]
fn large_tables_are_split_by_every_kind_of_key() {
    let db = Database::new();
    let exact = exact();
    let latin = "varchar(20) character set latin1".to_string();
    // The last two are below the size from which this is worth it.
    for (i, (key, rows, split)) in [
        ("bigint unsigned".to_string(), 150_000, true),
        ("int".into(), 150_000, true),
        (format!("varchar(20) collate {exact}"), 1_600_000, true),
        (latin, 1_600_000, true),
        ("decimal(20,3)".into(), 1_600_000, true),
        ("varbinary(20)".into(), 150_000, false),
        ("int".into(), 1000, false),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("t{i}");
        large(&db, &name, &key, rows);
        let source = source(&db, json!({}));
        open(&source, &[&name], None, ReadMode::Table).unwrap();
        let plan = plan(&source, 0, spec(4)).unwrap();
        assert_eq!(plan.partitions.len() > 2, split, "{key}: {}", plan.partitions.len());
        let (got, _) = read(&source, 0, &plan).unwrap();
        let rows = i64::from(rows);
        assert_eq!((got.len() as i64, sum(&got, 1)), (rows, rows * (rows + 1) / 2), "{key}");
        finish(&source).unwrap();
        db.run(&format!("DROP TABLE {name}"));
    }
}

/// Money moves between accounts all the time, within one table and between two. All lanes and tables
/// of a read see the same moment, so the sum is always the same.
#[test]
fn all_lanes_and_tables_see_one_moment_under_concurrent_writes() {
    let db = Database::new();
    let rows = 120_000;
    for name in ["a", "b"] {
        large(&db, name, "int", rows);
        db.run(&format!("UPDATE {name} SET n = 1000"));
    }
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for seed in 1..=3u32 {
            let (db, stop) = (&db, &stop);
            scope.spawn(move || {
                let mut client = db.client();
                let mut x = seed;
                while !stop.load(Relaxed) {
                    x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                    let (from, to) = (x % rows + 1, (x >> 7) % rows + 1);
                    let (one, two) = if x & 64 == 0 { ("a", "b") } else { ("b", "a") };
                    // Deadlocks between the writers do not matter.
                    let _ = client.query_drop("BEGIN").and_then(|()| {
                        client
                            .query_drop(format!("UPDATE {one} SET n = n - 7 WHERE k = {from}"))?;
                        client.query_drop(format!("UPDATE {two} SET n = n + 7 WHERE k = {to}"))?;
                        client.query_drop("COMMIT")
                    });
                }
            });
        }
        let mut sums = vec![];
        for _ in 0..8 {
            let source = source(&db, json!({}));
            open(&source, &["a", "b"], None, ReadMode::Table).unwrap();
            let mut total = 0;
            for i in 0..2 {
                let plan = plan(&source, i, spec(4)).unwrap();
                assert!(plan.partitions.len() > 2);
                let (got, _) = read(&source, i, &plan).unwrap();
                assert_eq!(got.len(), rows as usize);
                total += sum(&got, 1);
            }
            finish(&source).unwrap();
            sums.push(total);
        }
        stop.store(true, Relaxed);
        assert_eq!(sums, [2000 * i64::from(rows); 8]);
    });
}

/// Without the right to lock tables, one connection reads everything. Tables that keep no versions
/// need the lock.
#[test]
fn a_user_who_may_only_read() {
    let db = Database::new();
    large(&db, "t", "int", 120_000);
    db.run("CREATE TABLE m (id int PRIMARY KEY) ENGINE=MyISAM;\nINSERT INTO m VALUES (1), (2)");
    let user = format!("{}_r", db.name);
    db.run(&format!(
        "CREATE USER {user} IDENTIFIED BY 'pw';\nGRANT SELECT ON {}.* TO {user}",
        db.name
    ));
    let config = json!({"url": db.url(), "user": user, "password": "pw"});
    let reader = connector(Role::Source, &config);
    open(&reader, &["t"], None, ReadMode::Table).unwrap();
    let plan = plan(&reader, 0, spec(4)).unwrap();
    assert_eq!(plan.partitions.len(), 1);
    assert_eq!(read(&reader, 0, &plan).unwrap().0.len(), 120_000);
    finish(&reader).unwrap();
    let e = open(&reader, &["m"], None, ReadMode::Table).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    assert!(e.message.contains("must be locked while it is read"), "{e}");

    // An administrator reads it, and nobody writes meanwhile.
    let admin = source(&db, json!({}));
    open(&admin, &["m", "t"], None, ReadMode::Table).unwrap();
    let mut other = db.client();
    other.query_drop("SET lock_wait_timeout = 1").unwrap();
    other.query_drop("INSERT INTO m VALUES (3)").unwrap_err();
    for (i, rows) in [(0, 2), (1, 120_000)] {
        let plan = support::plan(&admin, i, spec(4)).unwrap();
        assert_eq!(read(&admin, i, &plan).unwrap().0.len(), rows);
    }
    finish(&admin).unwrap();
    other.query_drop("INSERT INTO m VALUES (3)").unwrap();
    db.run(&format!("DROP USER {user}"));
}

/// Somebody who wants to change the table waits for the read, and does not break it.
#[test]
fn a_table_cannot_be_changed_or_dropped_while_it_is_read() {
    let db = Database::new();
    large(&db, "t", "int", 120_000);
    for change in ["ALTER TABLE t ADD COLUMN c int", "TRUNCATE t", "DROP TABLE t"] {
        let source = source(&db, json!({}));
        open(&source, &["t"], None, ReadMode::Table).unwrap();
        let mut other = db.client();
        other.query_drop("SET lock_wait_timeout = 1").unwrap();
        other.query_drop(change).unwrap_err();
        let plan = plan(&source, 0, spec(4)).unwrap();
        assert_eq!(read(&source, 0, &plan).unwrap().0.len(), 120_000);
        finish(&source).unwrap();
        other.query_drop("SET lock_wait_timeout = 20").unwrap();
        if !change.starts_with("TRUNCATE") {
            other.query_drop(change).unwrap();
        }
    }
}

/// A transaction that keeps a lock on a table delays the start, but not for ever.
#[test]
fn a_lock_of_somebody_else_leads_to_one_connection_or_an_error() {
    let db = Database::new();
    large(&db, "t", "int", 120_000);
    let mut other = db.client();
    // Writers that have not ended keep everybody from locking the table, but not from reading it.
    other.query_drop("BEGIN").unwrap();
    other.query_drop("UPDATE t SET n = 0 WHERE k = 1").unwrap();
    let source = source(&db, json!({}));
    let start = Instant::now();
    open(&source, &["t"], None, ReadMode::Table).unwrap();
    assert!(start.elapsed() < Duration::from_secs(40));
    let plan = plan(&source, 0, spec(4)).unwrap();
    assert_eq!(plan.partitions.len(), 1);
    let (rows, _) = read(&source, 0, &plan).unwrap();
    assert_eq!(sum(&rows, 1), 120_000 * 120_001 / 2);
}

#[test]
fn settings_of_the_server_change_nothing() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, v varchar(20), d timestamp(6) NULL);\n\
         INSERT INTO t VALUES (1, 'a\\\"b', '2024-06-01 12:00:00')",
    );
    let mut admin = connect(None);
    let had: (String, String) =
        admin.query_first("SELECT @@GLOBAL.sql_mode, @@GLOBAL.time_zone").unwrap().unwrap();
    let max = if is_maria() { "max_statement_time" } else { "max_execution_time" };
    let set = |mode: &str, zone: &str, most: &str| {
        format!("SET GLOBAL sql_mode = '{mode}', time_zone = '{zone}', {max} = {most}")
    };
    // Other tests of this program run meanwhile, and set what they need for themselves.
    admin
        .query_drop(set("PAD_CHAR_TO_FULL_LENGTH,PIPES_AS_CONCAT,IGNORE_SPACE", "+05:30", "0"))
        .unwrap();
    let source = source(&db, json!({"where": "id = 1 AND v LIKE 'a%'"}));
    let got = driver::read_table(&source, "t", 1, 0);
    admin.query_drop(set(&had.0, &had.1, "0")).unwrap();
    let noon = Cell::Int(1_717_243_200_000_000);
    assert_eq!(got.unwrap().rows, [vec![Cell::Int(1), Cell::text("a\\\"b"), noon]]);
}

fn window(
    db: &Database,
    cursor: &str,
    lower: Option<CursorValue>,
) -> Result<(Option<CursorBounds>, usize)> {
    let source = source(db, json!({}));
    let bounds = open(&source, &["t"], Some(cursor), ReadMode::Table)?.remove(0);
    let bound = |value, inclusive| Bound { value, inclusive };
    let upper = bounds.as_ref().and_then(|b| b.max.clone()).map(|v| bound(v, true));
    let lower = lower.map(|v| bound(v, false));
    let window = Window { cursor: cursor.into(), lower, upper, include_nulls: false };
    let spec = ReadSpec { window: Some(window), ..spec(1) };
    let plan = plan(&source, 0, spec)?;
    let rows = read(&source, 0, &plan)?.0.len();
    Ok((bounds, rows))
}

/// Whatever the collation says, the highest text is the one with the highest bytes, because that is
/// how the windows of two runs meet.
#[test]
fn cursors_do_not_depend_on_the_collation() {
    let db = Database::new();
    let exact = exact();
    for kind in
        ["utf8mb4 COLLATE utf8mb4_general_ci", "latin1", &format!("utf8mb4 COLLATE {exact}")]
    {
        db.run(&format!(
            "DROP TABLE IF EXISTS t;\n\
             CREATE TABLE t (c varchar(9) CHARACTER SET {kind}, UNIQUE (c));\n\
             INSERT INTO t VALUES ('B'), ('a'), ('Z'), ('é'), (NULL)"
        ));
        let (bounds, rows) = window(&db, "c", None).unwrap();
        let bounds = bounds.unwrap();
        assert_eq!(bounds.max, Some(CursorValue::Text("é".into())), "{kind}");
        assert!(bounds.has_nulls && bounds.unique, "{kind}");
        assert_eq!(rows, 4, "{kind}");
        let lower = CursorValue::Text("Z".into());
        assert_eq!(window(&db, "c", Some(lower)).unwrap().1, 2, "{kind}");
    }
}

#[test]
fn cursors_of_every_type_and_those_that_are_refused() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (i bigint unsigned UNIQUE, d date, m datetime(6), s timestamp(6) NULL, \
         n decimal(20,3), b blob, f double, u int, j json, UNIQUE (u, d), KEY (d));\n\
         INSERT INTO t VALUES (18446744073709551615, '2024-01-02', '2024-01-02 03:04:05.000006', \
         '2024-01-02 03:04:05.000006', 1.5, 'x', 1, 1, '1'), \
         (1, '1000-01-01', '1000-01-01', '1970-01-02', -1.5, 'y', 2, 2, '2')",
    );
    let micros = 1_704_164_645_000_006;
    let time = |utc| CursorValue::TimestampMicros { micros, utc };
    for (column, max, unique) in [
        ("i", CursorValue::Decimal("18446744073709551615".into()), true),
        ("d", CursorValue::Date(19_724), false),
        ("m", time(false), false),
        ("s", time(true), false),
        ("n", CursorValue::Decimal("1.500".into()), false),
        ("u", CursorValue::Int(2), false),
    ] {
        let (bounds, rows) = window(&db, column, None).unwrap();
        let bounds = bounds.unwrap();
        assert_eq!((bounds.max.clone(), bounds.unique), (Some(max), unique), "{column}");
        assert_eq!(rows, 2, "{column}");
        assert_eq!(window(&db, column, bounds.max).unwrap().1, 0, "{column}");
    }
    for column in ["b", "f", "j"] {
        assert_eq!(window(&db, column, None).unwrap_err().class, ErrorClass::Config, "{column}");
    }
}

#[test]
fn a_filter_is_checked_by_the_server_and_changes_nothing() {
    let db = Database::new();
    large(&db, "t", "int", 2000);
    let with = |filter: &str| {
        let source = source(&db, json!({ "where": filter }));
        driver::read_table(&source, "t", 1, 0).map(|got| got.rows.len())
    };
    assert_eq!(with("k <= 10 OR k = 2000").unwrap(), 11);
    assert_eq!(with("k <= 10 -- nothing").unwrap(), 10);
    for bad in ["nothing = 1", "k = ?", "k <", "1 = 1) OR (1 = 1", "1 = 1; DROP TABLE t"] {
        assert_eq!(with(bad).unwrap_err().class, ErrorClass::Config, "{bad}");
    }
    let some = source(&db, json!({"where": "k <= 100"}));
    let found = discover(&some).unwrap().remove(0);
    assert!(found.est_rows.unwrap() <= 200, "{:?}", found.est_rows);
    assert!(found.filter.is_some());
}

#[test]
fn a_read_that_is_cancelled_ends_soon() {
    let db = Database::new();
    large(&db, "t", "int", 1000);
    // Every row takes a while.
    let source = source(&db, json!({"where": "SLEEP(0.05) = 0"}));
    let start = Instant::now();
    open(&source, &["t"], None, ReadMode::Table).unwrap();
    let plan = plan(&source, 0, spec(1)).unwrap();
    let schema = plan.lane_schema().unwrap();
    let done = std::thread::scope(|scope| {
        let read = scope.spawn(|| {
            driver::read_partition(&source, 0, plan.partitions[0].clone(), &schema).map(drop)
        });
        std::thread::sleep(Duration::from_millis(500));
        source.call(Request::Cancel).unwrap();
        read.join().unwrap()
    });
    assert!(done.is_err());
    assert!(start.elapsed() < Duration::from_secs(20), "{:?}", start.elapsed());
}

/// Longer than one packet of the protocol, which holds 16 MB.
#[test]
fn a_value_may_be_longer_than_a_packet() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, v longtext, w longblob)");
    let set = "SET GLOBAL max_allowed_packet = 67108864";
    connect(None).query_drop(set).unwrap();
    // The length at which the row ends exactly with a packet is somewhere in here.
    for (id, length) in [(1, 17 << 20), (2, 0xff_ffff), (3, 0xff_ffff - 20), (4, 20 << 20)] {
        db.run(&format!("INSERT INTO t VALUES ({id}, repeat('x', {length}), 'end')"));
    }
    let got = driver::read_table(&source(&db, json!({})), "t", 1, 0).unwrap();
    let lengths = got.rows.iter().map(|r| match &r[1] {
        Cell::Text(v) => v.len(),
        _ => 0,
    });
    assert_eq!(lengths.collect::<Vec<_>>(), [17 << 20, 0xff_ffff, 0xff_ffff - 20, 20 << 20]);
    assert!(got.rows.iter().all(|r| r[2] == Cell::Bytes(b"end".to_vec())));
}
