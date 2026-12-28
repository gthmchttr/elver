//! What the conformance suite cannot know about reading: the server's own types and objects.

mod support;

use elver_sdk::protocol::{ColumnType as T, *};
use elver_testkit::data::Cell;
use elver_testkit::driver::{self, bad_rows, discover};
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
    client.run("DROP TABLE IF EXISTS v");
    client.run(&format!("CREATE TABLE v (n int IDENTITY PRIMARY KEY, v {ty})"));
    for value in values {
        client.run(&format!("INSERT INTO v (v) VALUES ({value})"));
    }
    let source = source(db, more);
    open(&source, &["v"], None, ReadMode::Table).unwrap();
    let columns = Some(vec!["v".to_string()]);
    let plan = plan(&source, 0, ReadSpec { columns, max_rejected: 100, ..spec(1) }).unwrap();
    let (rows, rejected) = read(&source, 0, &plan).unwrap_or_else(|e| panic!("{ty}: {e}"));
    let ty = plan.schema.fields[0].ty.clone();
    (ty, rows.into_iter().flatten().collect(), rejected.samples)
}

const LAST: i64 = 253_402_300_799_999_999;
/// The first microsecond of the year 1.
const FIRST: i64 = -62_135_596_800_000_000;

#[test]
fn every_type_is_carried_exactly() {
    let db = Database::new();
    let text = |v: &[&str]| v.iter().map(|v| Cell::text(*v)).collect::<Vec<_>>();
    let int = |v: &[i64]| v.iter().map(|v| Cell::Int(*v)).collect::<Vec<_>>();
    let bytes = |v: &[&[u8]]| v.iter().map(|v| Cell::Bytes(v.to_vec())).collect::<Vec<_>>();
    let decimal = |precision, scale| T::Decimal { precision, scale };
    let stamp = T::Timestamp { utc: false };
    let nines = "9".repeat(38);
    let long = format!("REPLICATE(CAST(N'é' AS nvarchar(max)), {})", 100_000);
    let long_text = "é".repeat(100_000);
    let point: &[u8] = b"\x01\x01\0\0\0\0\0\0\0\0\0\xf0\x3f\0\0\0\0\0\0\0\x40";
    let id_bytes: Vec<u8> = (0..16).map(|i| i * 0x11).collect();
    // Each type, what it becomes, and pairs of what is stored and what is read.
    let mut cases: Vec<(&str, T, Vec<&str>, Vec<Cell>)> = vec![
        ("bit", T::Bool, vec!["1", "0"], vec![Cell::Bool(true), Cell::Bool(false)]),
        ("tinyint", T::Int16, vec!["0", "255"], int(&[0, 255])),
        ("smallint", T::Int16, vec!["-32768", "32767"], int(&[-32768, 32767])),
        ("int", T::Int32, vec!["-2147483648", "2147483647"], int(&[-2147483648, 2147483647])),
        (
            "bigint",
            T::Int64,
            vec!["-9223372036854775808", "9223372036854775807"],
            int(&[i64::MIN, i64::MAX]),
        ),
        (
            "decimal(10,2)",
            decimal(10, 2),
            vec!["-0.05", "99999999.99"],
            vec![Cell::decimal(-5), Cell::decimal(9_999_999_999)],
        ),
        (
            "numeric(38,38)",
            decimal(38, 38),
            vec!["-0.99999999999999999999999999999999999999"],
            vec![Cell::decimal(-(10i128.pow(38) - 1))],
        ),
        ("decimal(38)", decimal(38, 0), vec![&nines], vec![Cell::decimal(10i128.pow(38) - 1)]),
        (
            "money",
            decimal(19, 4),
            vec!["-922337203685477.5808", "922337203685477.5807", "0.0001"],
            vec![Cell::decimal(i64::MIN.into()), Cell::decimal(i64::MAX.into()), Cell::decimal(1)],
        ),
        ("smallmoney", decimal(10, 4), vec!["-214748.3648"], vec![Cell::decimal(i32::MIN.into())]),
        (
            "real",
            T::Float32,
            vec!["0.1", "-3.4028234e38"],
            vec![Cell::float(f64::from(0.1f32)), Cell::float(f64::from(f32::MIN))],
        ),
        (
            "float",
            T::Float64,
            vec!["0.1", "1.7976931348623157e308", "2.2250738585072014e-308"],
            vec![Cell::float(0.1), Cell::float(f64::MAX), Cell::float(f64::MIN_POSITIVE)],
        ),
        ("char(4)", T::Text, vec!["'ab'"], text(&["ab  "])),
        ("varchar(5)", T::Text, vec!["'ab '", "''"], text(&["ab ", ""])),
        ("varchar(9) COLLATE Latin1_General_CI_AS", T::Text, vec!["'é€'"], text(&["é€"])),
        ("varchar(9) COLLATE Cyrillic_General_CI_AS", T::Text, vec!["N'ж'"], text(&["ж"])),
        ("varchar(9) COLLATE Japanese_CI_AS", T::Text, vec!["N'日本'"], text(&["日本"])),
        (
            "varchar(8000)",
            T::Text,
            vec!["REPLICATE('x', 8000)"],
            vec![Cell::text("x".repeat(8000))],
        ),
        ("varchar(max)", T::Text, vec!["'a'", "''"], text(&["a", ""])),
        ("nchar(3)", T::Text, vec!["N'é'"], text(&["é  "])),
        ("nvarchar(9)", T::Text, vec!["N'é𝄞\n\t\\'''", "N' '"], text(&["é𝄞\n\t\\'", " "])),
        (
            "nvarchar(4000)",
            T::Text,
            vec!["REPLICATE(N'é', 4000)"],
            vec![Cell::text("é".repeat(4000))],
        ),
        ("nvarchar(max)", T::Text, vec!["N'日'", &long, "N''"], text(&["日", &long_text, ""])),
        ("text", T::Text, vec!["'é'"], text(&["é"])),
        ("ntext", T::Text, vec!["N'日'"], text(&["日"])),
        ("xml", T::Text, vec!["N'<a b=\"1\">é</a>'"], text(&["<a b=\"1\">é</a>"])),
        ("binary(3)", T::Binary, vec!["0x01"], bytes(&[b"\x01\0\0"])),
        ("varbinary(3)", T::Binary, vec!["0x01FF", "0x"], bytes(&[b"\x01\xff", b""])),
        ("varbinary(max)", T::Binary, vec!["0x00FF", "0x"], bytes(&[b"\0\xff", b""])),
        ("image", T::Binary, vec!["0x00FF"], bytes(&[b"\0\xff"])),
        ("date", T::Date, vec!["'0001-01-01'", "'9999-12-31'"], int(&[-719_162, 2_932_896])),
        ("time(0)", T::Time, vec!["'23:59:59'"], int(&[86_399_000_000])),
        ("time(6)", T::Time, vec!["'00:00:00.000001'"], int(&[1])),
        // One digit more than there is room for is cut, not rounded into the next day.
        ("time", T::Time, vec!["'23:59:59.9999999'"], int(&[86_399_999_999])),
        ("datetime2(0)", stamp.clone(), vec!["'1970-01-01'"], int(&[0])),
        (
            "datetime2(6)",
            stamp.clone(),
            vec!["'1969-12-31 23:59:59.999999'", "'0001-01-01'"],
            int(&[-1, FIRST]),
        ),
        (
            "datetime2",
            stamp.clone(),
            vec!["'9999-12-31 23:59:59.9999999'", "'1969-12-31 23:59:59.9999999'"],
            int(&[LAST, -1]),
        ),
        (
            "datetime",
            stamp.clone(),
            vec!["'1753-01-01'", "'1970-01-01 00:00:00.003'", "'9999-12-31 23:59:59.997'"],
            int(&[-6_847_804_800_000_000, 3000, LAST - 2_999]),
        ),
        ("smalldatetime", stamp, vec!["'1970-01-01 00:01:00'"], int(&[60_000_000])),
        (
            "datetimeoffset",
            T::Timestamp { utc: true },
            vec![
                "'1970-01-01 05:30:00.0000019 +05:30'",
                "'1969-12-31 10:00:00 -14:00'",
                "'9999-12-31 23:59:59.9999999 +00:00'",
            ],
            int(&[1, 0, LAST]),
        ),
        (
            "uniqueidentifier",
            T::Uuid,
            vec!["'00112233-4455-6677-8899-AABBCCDDEEFF'"],
            vec![Cell::Bytes(id_bytes)],
        ),
        ("hierarchyid", T::Text, vec!["'/1/2.5/'"], text(&["/1/2.5/"])),
        ("geometry", T::Binary, vec!["geometry::Point(1, 2, 0)"], bytes(&[point])),
        // Longitude first.
        ("geography", T::Binary, vec!["geography::Point(2, 1, 4326)"], bytes(&[point])),
        (
            "sql_variant",
            T::Text,
            vec![
                "1",
                "N'é'",
                "CAST(0.1 AS float)",
                "CAST(1.5 AS money)",
                "0x01FF",
                "CAST('2024-01-02' AS date)",
                "CAST('2024-01-02 03:04:05.1234567' AS datetime2)",
                "CAST('2024-01-02 03:04' AS smalldatetime)",
                "CAST('00112233-4455-6677-8899-AABBCCDDEEFF' AS uniqueidentifier)",
            ],
            text(&[
                "1",
                "é",
                "1.0000000000000001e-001",
                "1.5000",
                "01FF",
                "2024-01-02",
                "2024-01-02 03:04:05.1234567",
                "2024-01-02 03:04:00.0000000",
                "00112233-4455-6677-8899-aabbccddeeff",
            ]),
        ),
        ("sysname null", T::Text, vec!["N'a'"], text(&["a"])),
        (
            "nvarchar(max) CHECK (ISJSON(v) = 1)",
            T::Json,
            vec!["N'{\"b\" :1,\"b\":2}'"],
            text(&["{\"b\" :1,\"b\":2}"]),
        ),
    ];
    if version() >= 15 {
        let utf8 = "varchar(9) COLLATE Latin1_General_100_CI_AS_SC_UTF8";
        cases.push((utf8, T::Text, vec!["N'é𝄞'"], text(&["é𝄞"])));
    }
    if version() >= 17 {
        cases.push(("json", T::Json, vec!["'{\"b\" :1.50}'"], text(&["{\"b\":1.50}"])));
        cases.push((
            "vector(2)",
            T::Text,
            vec!["'[1,2.5]'"],
            text(&["[1.0000000e+000,2.5000000e+000]"]),
        ));
    }
    for (ty, expected, values, cells) in cases {
        let values: Vec<_> = values.into_iter().chain(["NULL"]).collect();
        let cells: Vec<_> = cells.into_iter().chain([Cell::Null]).collect();
        assert_eq!(column(&db, ty, &values, json!({})), (expected, cells, vec![]), "{ty}");
    }
    let (ty, cells, _) = column(&db, "rowversion", &[], json!({}));
    assert_eq!((ty, cells.len()), (T::Binary, 0));
}

#[test]
fn values_without_a_counterpart_are_rejected_and_named() {
    let db = Database::new();
    // Half of a character. The rows around it arrive.
    for ty in ["nvarchar(9)", "nvarchar(max)", "nchar(1)"] {
        let (_, cells, bad) = column(&db, ty, &["N'a'", "NCHAR(0xD834)", "N'b'"], json!({}));
        assert_eq!((cells.len(), bad.len()), (2, 1), "{ty}");
        assert!(
            bad[0].contains("half of a character") && bad[0].contains("\"v\""),
            "{ty}: {bad:?}"
        );
    }
    let json = json!({"types": {"v": "json"}});
    let (_, cells, bad) = column(&db, "nvarchar(9)", &["N'{'", "N'1'"], json);
    assert_eq!((cells.len(), bad.len()), (1, 1));
    assert!(bad[0].contains("JSON"), "{bad:?}");
}

#[test]
fn columns_can_be_read_as_other_types() {
    let db = Database::new();
    let one = |ty: &str, value: &str, wanted: &str| {
        let (ty, cells, bad) = column(&db, ty, &[value], json!({"types": {"V": wanted}}));
        assert_eq!(bad.len(), 0);
        (ty, cells.into_iter().next().unwrap())
    };
    assert_eq!(one("tinyint", "7", "bigint"), (T::Int64, Cell::Int(7)));
    assert_eq!(one("smallint", "-7", "int"), (T::Int32, Cell::Int(-7)));
    let utc = T::Timestamp { utc: true };
    assert_eq!(
        one("datetime2", "'1970-01-01 00:00:01'", "timestamptz"),
        (utc.clone(), Cell::Int(1_000_000))
    );
    assert_eq!(
        one("datetime", "'1970-01-01 00:00:01'", "timestamptz"),
        (utc, Cell::Int(1_000_000))
    );
    for (ty, value, expected) in [
        ("bit", "1", "1"),
        ("bigint", "-5", "-5"),
        ("decimal(5,2)", "1.5", "1.50"),
        ("money", "1.23456", "1.2346"),
        ("float", "0.1", "1.0000000000000001e-001"),
        ("time", "'23:59:59.9999999'", "23:59:59.9999999"),
        ("date", "'0001-01-01'", "0001-01-01"),
        ("datetime", "'2024-01-02 03:04:05.007'", "2024-01-02 03:04:05.007"),
        ("datetime2", "'2024-01-02 03:04:05.1234567'", "2024-01-02 03:04:05.1234567"),
        (
            "datetimeoffset",
            "'2024-01-02 03:04:05.1234567 +05:30'",
            "2024-01-02 03:04:05.1234567 +05:30",
        ),
        ("varbinary(3)", "0x01FF", "01FF"),
        (
            "uniqueidentifier",
            "'00112233-4455-6677-8899-AABBCCDDEEFF'",
            "00112233-4455-6677-8899-aabbccddeeff",
        ),
        ("geometry", "geometry::Point(1, 2, 0)", "POINT (1 2)"),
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
        "CREATE TABLE t (id int PRIMARY KEY, a nvarchar(9), b varchar(9), c varbinary(9), \
         d datetime2(3), e time, f float, g decimal(9,2), h uniqueidentifier, i bit);\n\
         INSERT INTO t VALUES (1, 'a', 'x', 0x01, NULL, NULL, 1, 1, NULL, 1), \
         (2, N'x' + NCHAR(0xDC00), NULL, 0x00FF, '2024-01-02 03:04:05.6', '23:00', 0.5, -1.5, \
          '00112233-4455-6677-8899-AABBCCDDEEFF', 0)",
    );
    let source = source(&db, json!({}));
    let (good, bad) = bad_rows(&source, "t", None, &[]).unwrap();
    assert_eq!((good, bad.len()), (1, 1));
    let (place, _, column, raw, _) = &bad[0];
    assert_eq!((&**place, &**column), ("dbo.t", "a"));
    let raw: Value = serde_json::from_str(raw).unwrap();
    assert_eq!(raw["id"], 2);
    assert_eq!(raw["b"], Value::Null);
    assert_eq!(raw["d"], "2024-01-02T03:04:05.600000");
    assert_eq!(raw["g"], "-1.50");
    // The bytes, as it is no text.
    assert_eq!(raw["a"], "0x780000dc");
    // A null where the user wants none.
    let (good, bad) = bad_rows(&source, "t", Some(&["id", "b"]), &["b"]).unwrap();
    assert_eq!((good, bad.len(), &*bad[0].2), (1, 1, "b"));
}

#[test]
fn tables_and_views_are_found_but_not_what_belongs_to_elver_or_the_server() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (a int, b varchar(9), PRIMARY KEY (b, a));\n\
         CREATE VIEW w AS SELECT a FROM t;\n\
         CREATE TABLE _etl_commits (x int);\nCREATE TABLE _elver_stage_x (x int);\n\
         CREATE SCHEMA [o'ther];\nCREATE TABLE [o'ther].t (x int);\n\
         CREATE TABLE [od]]d na\"me] ([q\"]]uo] int);\nINSERT INTO [od]]d na\"me] VALUES (4)",
    );
    let one = source(&db, json!({}));
    let mut found = discover(&one).unwrap();
    found.sort_by_key(|s| (s.id.namespace.clone(), s.id.name.clone()));
    let names: Vec<_> =
        found.iter().map(|s| (s.id.namespace.clone().unwrap(), s.id.name.clone())).collect();
    let name = |a: &str, b: &str| (a.to_string(), b.to_string());
    let expected =
        [name("dbo", "od]d na\"me"), name("dbo", "t"), name("dbo", "w"), name("o'ther", "t")];
    assert_eq!(names, expected);
    assert_eq!(found[1].primary_key, ["b", "a"]);
    let odd = driver::read_table(&one, "od]d na\"me", 1, 0).unwrap();
    assert_eq!((&*odd.schema.fields[0].name, odd.rows), ("q\"]uo", vec![vec![Cell::Int(4)]]));
    open(&one, &["o'ther.t"], None, ReadMode::Table).unwrap();
    let e = open(&one, &["nothing"], None, ReadMode::Table).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
}

/// A table with keys from 1 to `rows`.
fn large(db: &Database, name: &str, key: &str, rows: u32) {
    db.run(&format!(
        "CREATE TABLE {name} (k {key} NOT NULL PRIMARY KEY, n bigint NOT NULL);\n\
         INSERT INTO {name} SELECT value, value FROM (SELECT TOP ({rows}) ROW_NUMBER() OVER \
         (ORDER BY (SELECT 1)) AS value FROM sys.all_columns AS a, sys.all_columns AS b, \
         sys.all_columns AS c) AS numbers;\nUPDATE STATISTICS {name} WITH FULLSCAN"
    ));
}

fn sum(rows: &[Vec<Cell>], column: usize) -> i64 {
    rows.iter().map(|r| if let Cell::Int(v) = r[column] { v } else { panic!() }).sum()
}

#[test]
fn large_tables_are_split_by_every_kind_of_key() {
    let db = Database::new();
    for (key, rows, split) in [
        ("bigint", 120_000, true),
        ("nvarchar(20)", 120_000, true),
        ("varchar(20) COLLATE Latin1_General_100_BIN2", 120_000, true),
        ("decimal(20,3)", 120_000, true),
        ("varbinary(20)", 120_000, false),
        ("int", 1000, false),
    ] {
        large(&db, "t", key, rows);
        let source = source(&db, json!({}));
        open(&source, &["t"], None, ReadMode::Table).unwrap();
        let plan = plan(&source, 0, spec(4)).unwrap();
        assert_eq!(plan.partitions.len() > 2, split, "{key}: {}", plan.partitions.len());
        let (got, _) = read(&source, 0, &plan).unwrap();
        let rows = i64::from(rows);
        assert_eq!((got.len() as i64, sum(&got, 1)), (rows, rows * (rows + 1) / 2), "{key}");
        finish(&source).unwrap();
        db.run("DROP TABLE t");
    }
    // Values that the server makes, in an order of its own.
    for (key, value) in [
        ("uniqueidentifier", "NEWID()"),
        ("datetime2", "DATEADD(second, n, '2024-01-01')"),
        (
            "datetimeoffset(3)",
            "DATEADD(minute, n, CAST('2024-01-01T00:00:00+05:00' AS datetimeoffset))",
        ),
        ("date", "DATEADD(day, n, CAST('1500-01-01' AS date))"),
    ] {
        large(&db, "s", "int", 120_000);
        db.run(&format!(
            "SELECT CAST({value} AS {key}) AS k, n INTO t FROM s;\n\
             ALTER TABLE t ALTER COLUMN k {key} NOT NULL;\nALTER TABLE t ADD PRIMARY KEY (k);\nUPDATE STATISTICS t WITH FULLSCAN"
        ));
        let source = source(&db, json!({}));
        let got = driver::read_table(&source, "t", 4, 0).unwrap().rows;
        assert_eq!((got.len(), sum(&got, 1)), (120_000, 120_000 * 120_001 / 2), "{key}");
        open(&source, &["t"], None, ReadMode::Table).unwrap();
        assert!(plan(&source, 0, spec(4)).unwrap().partitions.len() > 2, "{key}");
        drop(source);
        db.run("DROP TABLE s;\nDROP TABLE t");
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
    for consistency in ["snapshot", "lock"] {
        stop.store(false, Relaxed);
        std::thread::scope(|scope| {
            for seed in 1..=3u32 {
                let (db, stop) = (&db, &stop);
                scope.spawn(move || {
                    let mut client = db.client();
                    client.run("SET XACT_ABORT ON");
                    let mut x = seed;
                    while !stop.load(Relaxed) {
                        x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                        let (from, to) = (x % rows + 1, (x >> 7) % rows + 1);
                        let (one, two) = if x & 64 == 0 { ("a", "b") } else { ("b", "a") };
                        // Deadlocks between the writers do not matter.
                        let _ = client.try_run(&format!(
                            "BEGIN TRAN; UPDATE {one} SET n = n - 7 WHERE k = {from}; \
                             UPDATE {two} SET n = n + 7 WHERE k = {to}; COMMIT"
                        ));
                    }
                });
            }
            // Also if something fails.
            let _stop = Stop(&stop);
            let mut sums = vec![];
            let mut lanes = 0;
            for _ in 0..8 {
                let source = source(&db, json!({"consistency": consistency}));
                open(&source, &["a", "b"], None, ReadMode::Table).unwrap();
                let mut total = 0;
                for i in 0..2 {
                    let plan = plan(&source, i, spec(4)).unwrap();
                    lanes = lanes.max(plan.partitions.len());
                    let (got, _) = read(&source, i, &plan).unwrap();
                    assert_eq!(got.len(), rows as usize);
                    total += sum(&got, 1);
                }
                finish(&source).unwrap();
                sums.push(total);
            }
            assert_eq!(sums, [2000 * i64::from(rows); 8], "{consistency}");
            assert!(lanes > 2, "{consistency}");
        });
    }
}

#[test]
fn a_database_without_snapshots_names_the_command() {
    let db = Database::plain();
    db.run("CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (1), (2)");
    let snapshot = source(&db, json!({}));
    for e in [
        snapshot.call(Request::Check).unwrap_err(),
        open(&snapshot, &["t"], None, ReadMode::Table).unwrap_err(),
    ] {
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        let command = format!("ALTER DATABASE \"{}\" SET ALLOW_SNAPSHOT_ISOLATION ON", db.name);
        assert!(e.message.contains(&command), "{e}");
    }

    let lock = source(&db, json!({"consistency": "lock"}));
    open(&lock, &["t"], None, ReadMode::Table).unwrap();
    let mut other = db.client();
    other.run("SET LOCK_TIMEOUT 500");
    let e = other.try_run("INSERT INTO t VALUES (3)").unwrap_err();
    assert!(e.contains("1222"), "{e}");
    let one = plan(&lock, 0, spec(4)).unwrap();
    assert_eq!(read(&lock, 0, &one).unwrap().0.len(), 2);
    finish(&lock).unwrap();
    other.run("INSERT INTO t VALUES (3)");

    let none = source(&db, json!({"consistency": "none"}));
    open(&none, &["t"], None, ReadMode::Table).unwrap();
    other.run("INSERT INTO t VALUES (4)");
    let one = plan(&none, 0, spec(1)).unwrap();
    assert_eq!(read(&none, 0, &one).unwrap().0.len(), 4);
    finish(&none).unwrap();

    // Nobody can change anything.
    connect("master")
        .run(&format!("ALTER DATABASE {} SET READ_ONLY WITH ROLLBACK IMMEDIATE", db.name));
    assert_eq!(driver::read_table(&source(&db, json!({})), "t", 4, 0).unwrap().rows.len(), 4);
}

/// A user without any other right. Neither the plan of a filter nor statistics can be had.
#[test]
fn a_user_who_may_only_read() {
    let db = Database::new();
    large(&db, "t", "nvarchar(20)", 120_000);
    db.run("CREATE TABLE secret (id int, card varchar(20) MASKED WITH (FUNCTION = 'default()'))");
    let user = format!("{}_r", db.name);
    connect("master")
        .run(&format!("CREATE LOGIN {user} WITH PASSWORD = 'Secret!123', CHECK_POLICY = OFF"));
    db.run(&format!("CREATE USER {user};\nGRANT SELECT ON SCHEMA::dbo TO {user}"));
    let config = json!({"url": db.url(), "user": user, "password": "Secret!123", "where": "n > 0"});
    let reader = connector(Role::Source, &config);
    reader.call(Request::Check).unwrap();
    let found = discover(&reader).unwrap();
    assert_eq!(found.len(), 2);
    let got = driver::read_table(&reader, "t", 4, 0).unwrap();
    assert_eq!((got.rows.len(), sum(&got.rows, 1)), (120_000, 120_000 * 120_001 / 2));
    let plain = json!({"url": db.url(), "user": user, "password": "Secret!123"});
    let reader = connector(Role::Source, &plain);
    let e = open(&reader, &["secret"], None, ReadMode::Table).unwrap_err();
    assert!(e.message.contains("UNMASK"), "{e}");
    drop(reader);
    db.run(&format!("DROP USER {user}"));
    connect("master").run(&format!("DROP LOGIN {user}"));
}

/// A transaction that keeps a lock on a table delays the start, but not for ever.
#[test]
fn a_lock_of_somebody_else_leads_to_one_connection() {
    let db = Database::new();
    large(&db, "t", "int", 120_000);
    let mut other = db.client();
    other.run("BEGIN TRAN; UPDATE t SET n = 0 WHERE k = 1");
    let start = Instant::now();
    let reader = source(&db, json!({}));
    open(&reader, &["t"], None, ReadMode::Table).unwrap();
    assert!(start.elapsed() < Duration::from_secs(40));
    let one = plan(&reader, 0, spec(4)).unwrap();
    assert_eq!(one.partitions.len(), 1);
    assert_eq!(sum(&read(&reader, 0, &one).unwrap().0, 1), 120_000 * 120_001 / 2);
    // Only locks can help here, and somebody else has them.
    let e = open(&source(&db, json!({"consistency": "lock"})), &["t"], None, ReadMode::Table);
    let e = e.unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
}

/// The snapshot does not cover the structure of a table: the read fails and may be tried again.
#[test]
fn a_table_that_is_changed_while_it_is_read() {
    let db = Database::new();
    large(&db, "t", "int", 1000);
    for (change, rows) in [
        ("ALTER TABLE t ADD c int", None),
        ("DELETE FROM t WHERE k > 10", Some(1000)),
        ("TRUNCATE TABLE t", None),
        ("DROP TABLE t", None),
    ] {
        let reader = source(&db, json!({}));
        open(&reader, &["t"], None, ReadMode::Table).unwrap();
        let one = plan(&reader, 0, spec(1)).unwrap();
        let mut other = db.client();
        other.run("SET LOCK_TIMEOUT 1000");
        let changed = other.try_run(change);
        match (read(&reader, 0, &one), rows) {
            (Ok((got, _)), Some(rows)) => assert_eq!(got.len(), rows, "{change}"),
            // It waits until the read is over.
            (Ok((got, _)), None) => assert!(changed.is_err() && !got.is_empty(), "{change}"),
            (Err(e), None) => {
                assert!(
                    [ErrorClass::Transient, ErrorClass::Schema].contains(&e.class),
                    "{change}: {e}"
                )
            }
            (Err(e), Some(_)) => panic!("{change}: {e}"),
        }
    }
}

#[test]
fn settings_of_the_login_change_nothing() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, v varchar(20), d datetime2(6) NULL);\n\
         INSERT INTO t VALUES (1, 'a\\\"b', '2024-06-01T12:00:00')",
    );
    let user = format!("{}_g", db.name);
    connect("master").run(&format!(
        "CREATE LOGIN {user} WITH PASSWORD = 'Secret!123', CHECK_POLICY = OFF, \
         DEFAULT_LANGUAGE = German"
    ));
    db.run(&format!("CREATE USER {user};\nALTER ROLE db_owner ADD MEMBER {user}"));
    let config = json!({"url": db.url(), "user": user, "password": "Secret!123",
                        "where": "d < '2024-06-02' AND v LIKE 'a%'"});
    let reader = connector(Role::Source, &config);
    let got = driver::read_table(&reader, "t", 1, 0).unwrap();
    let noon = Cell::Int(1_717_243_200_000_000);
    assert_eq!(got.rows, [vec![Cell::Int(1), Cell::text("a\\\"b"), noon]]);
    drop(reader);
    db.run(&format!("DROP USER {user}"));
    connect("master").run(&format!("DROP LOGIN {user}"));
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

/// Whatever the collation says, the highest text is the one with the highest code points, because
/// that is how the windows of two runs meet. Nor do spaces at the end get lost.
#[test]
fn cursors_do_not_depend_on_the_collation() {
    let db = Database::new();
    for kind in [
        "nvarchar(9) COLLATE Latin1_General_CI_AS",
        "varchar(9)",
        "nvarchar(max)",
        "nvarchar(9) COLLATE Latin1_General_100_BIN2",
    ] {
        db.run(&format!(
            "DROP TABLE IF EXISTS t;\nCREATE TABLE t (c {kind});\n\
             INSERT INTO t VALUES (N'B'), (N'a'), (N'Z'), (N'é'), (NULL)"
        ));
        let (bounds, rows) = window(&db, "c", None).unwrap();
        let bounds = bounds.unwrap();
        assert_eq!(bounds.max, Some(CursorValue::Text("é".into())), "{kind}");
        assert!(bounds.has_nulls, "{kind}");
        assert_eq!(rows, 4, "{kind}");
        let lower = CursorValue::Text("Z".into());
        assert_eq!(window(&db, "c", Some(lower)).unwrap().1, 2, "{kind}");
        db.run("DELETE FROM t WHERE c = N'é';\nINSERT INTO t VALUES (N'a '), (N'a' + NCHAR(9))");
        let (bounds, _) = window(&db, "c", None).unwrap();
        assert_eq!(bounds.unwrap().max, Some(CursorValue::Text("a ".into())), "{kind}");
        for (lower, rows) in [("a", 2), ("a\t", 1), ("a ", 0)] {
            let lower = CursorValue::Text(lower.into());
            assert_eq!(window(&db, "c", Some(lower)).unwrap().1, rows, "{kind}");
        }
    }
}

#[test]
fn cursors_of_every_type_and_those_that_are_refused() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (i bigint UNIQUE, d date, m datetime2(6), s datetimeoffset, seven \
         datetime2, old datetime, small smalldatetime, n decimal(20,3), money money, b \
         varbinary(9), f float, u int, r rowversion, UNIQUE (u, d));\n\
         INSERT INTO t VALUES (9223372036854775807, '2024-01-02', '2024-01-02 03:04:05.000006', \
         '2024-01-02 08:34:05.0000069 +05:30', '2024-01-02 03:04:05.0000069', \
         '2024-01-02 03:04:05.007', '2024-01-02 03:04', 1.5, 1.5, 0x01, 1, 1, DEFAULT), \
         (-1, '0001-01-01', '0001-01-01', '0001-01-01 00:00 +00:00', '0001-01-01', '1753-01-01', \
          '1900-01-01', -1.5, -1.5, 0x02, 2, 2, DEFAULT)",
    );
    let micros = 1_704_164_645_000_006;
    let time = |micros, utc| CursorValue::TimestampMicros { micros, utc };
    for (column, max, unique) in [
        ("i", CursorValue::Int(i64::MAX), true),
        ("d", CursorValue::Date(19_724), false),
        ("m", time(micros, false), false),
        ("s", time(micros, true), false),
        ("seven", time(micros, false), false),
        ("old", time(micros + 6994, false), false),
        ("small", time(micros - 5_000_006, false), false),
        ("n", CursorValue::Decimal("1.500".into()), false),
        ("money", CursorValue::Decimal("1.5000".into()), false),
        ("u", CursorValue::Int(2), false),
    ] {
        let (bounds, rows) = window(&db, column, None).unwrap();
        let bounds = bounds.unwrap();
        assert_eq!((bounds.max.clone(), bounds.unique), (Some(max), unique), "{column}");
        assert_eq!(rows, 2, "{column}");
        assert_eq!(window(&db, column, bounds.max).unwrap().1, 0, "{column}");
    }
    for column in ["b", "f", "r"] {
        let e = window(&db, column, None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{column}");
        assert_eq!(e.message.contains("read: resume"), column == "r", "{e}");
    }
    // The very last moment there is.
    db.run("UPDATE t SET seven = '9999-12-31 23:59:59.9999999' WHERE i = -1");
    let (bounds, rows) = window(&db, "seven", None).unwrap();
    assert_eq!((bounds.unwrap().max, rows), (Some(time(LAST, false)), 2));
    assert_eq!(window(&db, "seven", Some(time(LAST, false))).unwrap().1, 0);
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
    for bad in
        ["nothing = 1", "k = @P1", "k <", "1 = 1) OR (1 = 1", "1 = 1; DROP TABLE t", "k <= 10 /*"]
    {
        assert_eq!(with(bad).unwrap_err().class, ErrorClass::Config, "{bad}");
    }
    let some = source(&db, json!({"where": "k <= 100"}));
    let found = discover(&some).unwrap().remove(0);
    assert!(found.est_rows.unwrap() <= 200, "{:?}", found.est_rows);
    assert!(found.filter.is_some());
    assert_eq!(db.value("SELECT count(*) FROM t"), Some("2000".into()));
}

#[test]
fn digits_that_are_cut_are_named() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int, a datetime2, b time(7), c datetime2(6), d datetimeoffset)");
    let of = |more: Value| discover(&source(&db, more)).unwrap().remove(0).loses;
    let loses = of(json!({})).unwrap();
    assert!(loses.contains("seventh digit") && loses.contains("\"a\", \"b\", \"d\""), "{loses}");
    assert_eq!(of(json!({"types": {"a": "text", "b": "text", "d": "text"}})), None);
}

#[test]
fn a_read_that_is_cancelled_ends_soon() {
    let db = Database::new();
    large(&db, "t", "int", 100_000);
    // Would take for ever.
    let filter = "(SELECT count(*) FROM t AS a, t AS b WHERE a.n + b.n = -t.n) = 0";
    let source = source(&db, json!({ "where": filter }));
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

/// Tables with versions of their own.
#[test]
fn tables_in_memory_and_other_kinds() {
    let db = Database::new();
    connect("master").run(&format!(
        "ALTER DATABASE {0} ADD FILEGROUP mem CONTAINS MEMORY_OPTIMIZED_DATA; ALTER DATABASE {0} \
         ADD FILE (NAME = 'mem', FILENAME = '/var/opt/mssql/data/{0}_mem') TO FILEGROUP mem",
        db.name
    ));
    db.run(
        "CREATE TABLE m (id int NOT NULL PRIMARY KEY NONCLUSTERED, v nvarchar(9)) \
         WITH (MEMORY_OPTIMIZED = ON);\nINSERT INTO m VALUES (1, 'a'), (2, 'b');\n\
         CREATE TABLE t (id int PRIMARY KEY, v nvarchar(9), a datetime2 GENERATED ALWAYS AS ROW \
         START HIDDEN, b datetime2 GENERATED ALWAYS AS ROW END HIDDEN, PERIOD FOR SYSTEM_TIME \
         (a, b), twice AS id * 2) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.old));\n\
         INSERT INTO t (id, v) VALUES (1, 'a');\nUPDATE t SET v = 'b';\n\
         CREATE TABLE c (id int, INDEX i CLUSTERED COLUMNSTORE);\nINSERT INTO c VALUES (1), (2)",
    );
    let reader = source(&db, json!({}));
    let rows = |name| driver::read_table(&reader, name, 4, 0).unwrap().rows;
    assert_eq!(rows("m").len(), 2);
    assert_eq!(rows("c").len(), 2);
    assert_eq!(rows("t"), [vec![Cell::Int(1), Cell::text("b"), Cell::Int(2)]]);
    assert_eq!(rows("old").len(), 1);
    let e = open(&reader, &["m", "t"], None, ReadMode::Table).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
}
