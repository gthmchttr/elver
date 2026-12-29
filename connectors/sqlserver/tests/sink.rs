//! What the conformance suite cannot know about writing: what users add to a table must survive a
//! load, nothing may change on its way in, and a broken connection may not leave half a load.

mod support;

use elver_sdk::protocol::{client::Client, ColumnType as T, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, load, Loader};
use elver_testkit::errors::Outside;
use elver_testkit::{lock, lookup};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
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

/// Everything about the columns of a table, and how much belongs to it.
fn shape(db: &Database, table: &str) -> Rows {
    db.rows(&format!(
        "SELECT c.name, t.name, c.max_length, c.precision, c.scale, c.collation_name, \
         c.is_nullable, c.is_identity, c.is_masked, c.is_sparse, c.is_computed, \
         OBJECT_DEFINITION(c.default_object_id), \
         (SELECT CONCAT(e.name, '=', CAST(e.value AS nvarchar(100))) \
          FROM sys.extended_properties AS e \
          WHERE e.major_id = c.object_id AND e.minor_id = c.column_id AND e.class = 1), \
         (SELECT count(*) FROM sys.indexes AS i WHERE i.object_id = c.object_id), \
         (SELECT count(*) FROM sys.objects AS o WHERE o.parent_object_id = c.object_id), \
         (SELECT count(*) FROM sys.partitions AS p WHERE p.object_id = c.object_id), \
         (SELECT count(*) FROM sys.database_permissions AS p WHERE p.major_id = c.object_id) \
         FROM sys.columns AS c JOIN sys.types AS t ON t.user_type_id = c.user_type_id \
         WHERE c.object_id = OBJECT_ID('{table}') ORDER BY c.column_id"
    ))
}

/// The number of what holds the rows, which is another one after a swap.
fn number(db: &Database, table: &str) -> Option<String> {
    let sql = "SELECT max(hobt_id) FROM sys.partitions WHERE object_id = OBJECT_ID";
    db.value(&format!("{sql}('{table}')"))
}

fn leftovers(db: &Database) -> Vec<Option<String>> {
    db.column("SELECT name FROM sys.tables WHERE LEFT(name, 6) = '_elver'")
}

#[test]
fn a_replace_swaps_tables_unless_one_thing_would_be_lost() {
    for (what, columns, prepare) in [
        ("", "id bigint, v nvarchar(max)", ""),
        ("", "id bigint, v nvarchar(max)", "CREATE VIEW w AS SELECT id FROM t"),
        ("key", "id bigint PRIMARY KEY, v nvarchar(max)", ""),
        ("index", "id bigint, v nvarchar(max)", "CREATE INDEX i ON t (id)"),
        ("columnstore", "id bigint, v nvarchar(max)", "CREATE CLUSTERED COLUMNSTORE INDEX i ON t"),
        ("default", "id bigint, v nvarchar(max) DEFAULT 'x'", ""),
        ("identity", "id bigint IDENTITY, v nvarchar(max)", ""),
        ("check", "id bigint CHECK (id >= 0), v nvarchar(max)", ""),
        ("type", "id bigint, v nvarchar(20)", ""),
        ("own type", "id big, v nvarchar(max)", ""),
        ("collation", "id bigint, v nvarchar(max) COLLATE Latin1_General_100_BIN2", ""),
        ("order", "v nvarchar(max), id bigint", ""),
        ("mask", "id bigint, v nvarchar(max) MASKED WITH (FUNCTION = 'default()')", ""),
        ("sparse", "id bigint SPARSE, v nvarchar(max)", ""),
        ("trigger", "id bigint, v nvarchar(max)", "CREATE TRIGGER g ON t AFTER INSERT AS SELECT 1"),
        ("grant", "id bigint, v nvarchar(max)", "GRANT SELECT ON t TO guest"),
        (
            "compression",
            "id bigint, v nvarchar(max)",
            "ALTER TABLE t REBUILD WITH (DATA_COMPRESSION = ROW)",
        ),
        (
            "bound view",
            "id bigint, v nvarchar(max)",
            "CREATE VIEW w WITH SCHEMABINDING AS SELECT id FROM dbo.t",
        ),
        (
            "description",
            "id bigint, v nvarchar(max)",
            "EXEC sp_addextendedproperty 'MS_Description', 'mine', 'SCHEMA', 'dbo', 'TABLE', 't'",
        ),
        ("statistics", "id bigint, v nvarchar(max)", "CREATE STATISTICS s ON t (id)"),
        (
            "tracking",
            "id bigint PRIMARY KEY, v nvarchar(max)",
            "ALTER TABLE t ENABLE CHANGE_TRACKING",
        ),
        (
            "reference from",
            "id bigint PRIMARY KEY, v nvarchar(max)",
            "CREATE TABLE c (t bigint REFERENCES t (id))",
        ),
        ("computed", "id bigint, v nvarchar(max), w AS id * 2", ""),
    ] {
        let db = Database::new();
        db.run("CREATE TYPE big FROM bigint");
        db.run(&format!("CREATE TABLE t ({columns})"));
        let (names, values) =
            if what == "identity" { ("v", "'old'") } else { ("id, v", "0, 'old'") };
        db.run(&format!("INSERT INTO t ({names}) VALUES ({values})"));
        db.run(prepare);
        let (mut table, rows) = numbers("t", 0..100);
        table.key.clear();
        let before = (shape(&db, "t"), number(&db, "t"));
        for run in ["r1", "r2"] {
            put(&db, &table, &rows, Replace, run).unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(shape(&db, "t"), before.0, "{what}");
            assert_eq!(count(&db, "t"), 100, "{what}");
        }
        assert_eq!(number(&db, "t") == before.1, !what.is_empty(), "{what}");
        assert_eq!(leftovers(&db), [], "{what}");
    }
}

#[test]
fn readers_do_not_notice_a_replace() {
    let db = Database::new();
    let (mut table, rows) = numbers("t", 0..100);
    table.key.clear();
    put(&db, &table, &rows, Replace, "first").unwrap();
    let before = db.value("SELECT OBJECT_ID('t')");
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _stop = Stop(&done);
        for _ in 0..4 {
            scope.spawn(|| {
                let mut reader = db.client();
                while !done.load(SeqCst) {
                    // Looks the table up each time.
                    let found = reader.try_rows("SELECT id, v FROM t OPTION (RECOMPILE)").unwrap();
                    assert_eq!(found.len(), 100);
                }
            });
        }
        for run in 0..60 {
            put(&db, &table, &rows, Replace, &run.to_string()).unwrap();
        }
    });
    assert_eq!(db.value("SELECT OBJECT_ID('t')"), before);
}

/// The rights that the README asks for. Nobody can see with them what depends on a table.
#[test]
fn a_user_who_may_only_write() {
    let db = Database::new();
    db.run("CREATE TABLE t (id bigint, v nvarchar(max));\nINSERT INTO t VALUES (500, 'old')");
    let user = format!("{}_w", db.name);
    connect("master")
        .run(&format!("CREATE LOGIN {user} WITH PASSWORD = 'Secret!123', CHECK_POLICY = OFF"));
    db.run(&format!(
        "CREATE USER {user};\nGRANT CREATE TABLE TO {user};\n\
         GRANT SELECT, INSERT, UPDATE, DELETE, ALTER ON SCHEMA::dbo TO {user}"
    ));
    let config = json!({"url": db.url(), "user": user, "password": "Secret!123"});
    for name in ["t", "new"] {
        let (mut table, rows) = numbers(name, 0..100);
        table.key.clear();
        for (run, mode) in [("r1", Replace), ("r2", Replace), ("r3", Append)] {
            let writer = connector(Role::Sink, &config);
            load(writer, &format!("{name}{run}"), mode, &table, &rows).unwrap();
        }
        assert_eq!(count(&db, name), 200);
    }
    assert_eq!(leftovers(&db), []);
    db.run(&format!("DROP USER {user}"));
    connect("master").run(&format!("DROP LOGIN {user}"));
}

/// Without versions of rows, emptying a table at once keeps nobody waiting who would not be anyway.
#[test]
fn tables_are_emptied_as_quickly_as_what_belongs_to_them_allows() {
    let db = Database::plain();
    db.run(
        "CREATE TABLE t (id bigint PRIMARY KEY, v nvarchar(max));\nINSERT INTO t VALUES (500, 'old');\n\
         CREATE TABLE i (id bigint IDENTITY(1, 1) PRIMARY KEY, v nvarchar(max));\nINSERT INTO i VALUES ('old')",
    );
    for (n, name) in ["t", "i"].into_iter().enumerate() {
        let (table, rows) = numbers(name, 10..20);
        put(&db, &table, &rows, Replace, &n.to_string()).unwrap();
        assert_eq!(count(&db, name), 10);
    }
    // The next number is after those that were loaded.
    db.run("INSERT INTO i (v) VALUES ('next')");
    assert_eq!(db.value("SELECT max(id) FROM i").unwrap(), "20");
}

#[test]
fn foreign_keys_are_never_followed_into_other_tables() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id bigint PRIMARY KEY, v nvarchar(max));\nINSERT INTO t VALUES (1, 'old');\n\
         CREATE TABLE c (t bigint REFERENCES t (id) ON DELETE CASCADE);\nINSERT INTO c VALUES (1)",
    );
    let (table, rows) = numbers("t", 0..10);
    let e = put(&db, &table, &rows, Replace, "r").unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    assert!(e.message.contains("dbo.c that refer to it"), "{e}");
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
    let latin = "COLLATE Latin1_General_CI_AS";
    let mut cases = vec![
        ("nvarchar(3)".into(), T::Text, Cell::text("abc"), Cell::text("abcd")),
        ("nvarchar(3)".into(), T::Text, Cell::text("ab "), Cell::text("abc ")),
        (
            "nvarchar(3)".into(),
            T::Text,
            Cell::text("\u{e9}\u{1d11e}"),
            Cell::text("\u{e9}\u{e9}\u{1d11e}"),
        ),
        (
            format!("varchar(9) {latin}"),
            T::Text,
            Cell::text("\u{e9}\u{20ac}"),
            Cell::text("\u{1d11e}"),
        ),
        (format!("varchar(max) {latin}"), T::Text, Cell::text("\u{e9}"), Cell::text("\u{3b1}")),
        (format!("varchar(3) {latin}"), T::Text, Cell::text("ab "), Cell::text("abc ")),
        (format!("text {latin}"), T::Text, Cell::text("\u{e9}"), Cell::text("\u{3b1}")),
        ("ntext".into(), T::Text, Cell::text("\u{3b1}"), Cell::Bytes(vec![])),
        ("varbinary(2)".into(), T::Binary, Cell::Bytes(vec![0, 255]), Cell::Bytes(vec![1, 2, 0])),
        ("image".into(), T::Binary, Cell::Bytes(vec![0, 255]), Cell::Null),
        ("datetime2(0)".into(), time.clone(), Cell::Int(year), Cell::Int(year + 1)),
        ("datetime2(3)".into(), time.clone(), Cell::Int(year + 1000), Cell::Int(year + 1001)),
        ("datetime".into(), time.clone(), Cell::Int(year + 3000), Cell::Int(year + 4000)),
        ("datetime".into(), time.clone(), Cell::Int(year), Cell::Int(-10_000_000_000_000_000)),
        ("smalldatetime".into(), time.clone(), Cell::Int(year), Cell::Int(year + 1_000_000)),
        ("time(1)".into(), T::Time, Cell::Int(100_000), Cell::Int(150_000)),
        (
            "datetimeoffset(0)".into(),
            T::Timestamp { utc: true },
            Cell::Int(year),
            Cell::Int(year + 1),
        ),
        ("tinyint".into(), T::Int16, Cell::Int(255), Cell::Int(-1)),
        (
            "smallmoney".into(),
            dec(10, 4),
            Cell::decimal(2_147_483_647),
            Cell::decimal(2_147_483_648),
        ),
        (
            "money".into(),
            dec(19, 4),
            Cell::decimal(i64::MAX.into()),
            Cell::decimal(i128::from(i64::MAX) + 1),
        ),
        ("xml".into(), T::Text, Cell::text("<a/>"), Cell::text("<a")),
        ("hierarchyid".into(), T::Text, Cell::text("/1/2/"), Cell::text("1/2")),
        ("sql_variant".into(), T::Text, Cell::text("x"), Cell::text("x".repeat(4001))),
        ("int CHECK (v < 9)".into(), T::Int32, Cell::Int(8), Cell::Int(9)),
    ];
    if version() >= 17 {
        cases.push(("json".into(), T::Json, Cell::text("[1]"), Cell::text("[1")));
        cases.push(("vector(2)".into(), T::Text, Cell::text("[1,2]"), Cell::text("[1]")));
    }
    let db = Database::new();
    for (column, ty, good, bad) in cases {
        for mode in [Append, Replace, Merge] {
            db.run("DROP TABLE IF EXISTS t;\nDROP TABLE IF EXISTS _etl_commits");
            db.run(&format!("CREATE TABLE t (id bigint PRIMARY KEY, v {column})"));
            db.run("INSERT INTO t (id) VALUES (7)");
            let table = TableDef::new("t", &[("id", T::Int64), ("v", ty.clone())], &["id"]);
            let row = |v: &Cell| vec![vec![Cell::Int(1), v.clone()]];
            let what = format!("{column} {mode:?}");
            put(&db, &table, &row(&good), mode, "1").unwrap_or_else(|e| panic!("{what}: {e}"));
            let before = count(&db, "t");
            db.run("DELETE FROM t WHERE id = 1");
            // All values fit these.
            if matches!(&*column, "ntext" | "image") {
                continue;
            }
            let e = put(&db, &table, &row(&bad), mode, "2").expect_err(&what);
            assert_eq!(e.class, ErrorClass::BadData, "{what}: {e}");
            assert_eq!(count(&db, "t"), before - 1, "{what}");
        }
    }
}

#[test]
fn columns_that_a_load_cannot_fill_are_named() {
    let db = Database::new();
    let place = T::Binary;
    for (column, ty) in [
        ("v AS id * 2", T::Int64),
        ("v rowversion", T::Binary),
        ("v geometry", place.clone()),
        ("v geography", place),
    ] {
        db.run("DROP TABLE IF EXISTS t");
        db.run(&format!("CREATE TABLE t (id bigint, {column})"));
        let table = TableDef::new("t", &[("id", T::Int64), ("v", ty.clone())], &["id"]);
        let cell = if ty == T::Int64 { Cell::Int(2) } else { Cell::Bytes(vec![1; 8]) };
        let e = put(&db, &table, &[vec![Cell::Int(1), cell]], Append, column).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{column}: {e}");
        assert!(e.message.contains("\"v\""), "{column}: {e}");
    }
}

/// From here on, each value has a limit of its type somewhere.
#[test]
fn everything_read_from_the_server_can_be_written_back() {
    let (from, to) = (Database::new(), Database::new());
    let create = "CREATE TABLE t (id int PRIMARY KEY, a bit, b tinyint, c smallint, d bigint, \
        e decimal(38,38), f decimal(38,0), g numeric(10,2), h real, i float, j money, k smallmoney, \
        l nchar(5), m char(5) COLLATE Latin1_General_CI_AS, n varchar(9) COLLATE Greek_CI_AS, \
        o varchar(9) COLLATE Latin1_General_100_CI_AS_SC_UTF8, p nvarchar(4000), q varchar(max), \
        r nvarchar(max), s ntext, u binary(4), w varbinary(8000), x varbinary(max), y image, \
        z date, aa time(2), ab datetime, ac smalldatetime, ad datetime2(6), ae datetimeoffset(3), \
        af uniqueidentifier, ag xml, ah hierarchyid, ai sql_variant, aj sysname NULL)";
    from.run(create);
    from.run(
        "INSERT INTO t VALUES (1, 1, 255, -32768, -9223372036854775808, \
         -0.99999999999999999999999999999999999999, 99999999999999999999999999999999999999, -0.05, \
         -3.4028235e38, 1.7976931348623157e308, -922337203685477.5808, 214748.3647, N'ab', 'e', \
         N'\u{3b1}', N'\u{1d11e}', REPLICATE(N'\u{3b1}', 4000), REPLICATE(CAST('x' AS varchar(max)), 70000), \
         REPLICATE(CAST(N'\u{1d11e}' AS nvarchar(max)), 40000), N'\u{3b1}', 0x00FF, \
         CAST(REPLICATE('a', 8000) AS varbinary(8000)), \
         CAST(REPLICATE(CAST('b' AS varchar(max)), 70000) AS varbinary(max)), 0x00, '9999-12-31', \
         '23:59:59.99', '9999-12-31T23:59:59.997', '2079-06-06T23:59:00', \
         '9999-12-31T23:59:59.999999', '0001-01-01T00:00:00.001+00:00', \
         '00112233-4455-6677-8899-aabbccddeeff', '<a>1</a>', '/1/2/', N'text', N'name');\n\
         INSERT INTO t VALUES (2, 0, 0, 32767, 9223372036854775807, 0, 0, 0, 1.4e-45, 2.3e-308, 0, 0, N'', '', '', '', \
         N'', '', N'', N'', 0x, 0x, 0x, 0x, '0001-01-01', '00:00', '1753-01-01', '1900-01-01', \
         '0001-01-01', '9999-12-31T23:59:59.999+00:00', '00000000-0000-0000-0000-000000000000', '', \
         '/', N'', N' ');\n\
         INSERT INTO t VALUES (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
         NULL, NULL, NULL, NULL, NULL)",
    );
    let source = connector(Role::Source, &from.settings());
    let original = driver::read_table(&source, "t", 1, 0).unwrap();
    for (n, mode) in [Replace, Merge, Append].into_iter().enumerate() {
        for existing in [false, true] {
            to.run("DROP TABLE IF EXISTS t");
            if existing {
                to.run(create);
            }
            let what = format!("{mode:?} {existing}");
            copy(&from, &to, &["t"], mode, &format!("{n}{existing}"))
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            let source = connector(Role::Source, &to.settings());
            let mut copied = driver::read_table(&source, "t", 1, 0).unwrap();
            copied.rows.sort_by(|a, b| a[0].order(&b[0]));
            for (i, field) in original.schema.fields.iter().enumerate() {
                for (old, new) in original.rows.iter().zip(&copied.rows) {
                    assert!(old[i] == new[i], "{what}, {}: {:?}", field.name, new[0]);
                }
            }
            assert_eq!(copied.rows.len(), 3);
            if existing {
                assert_eq!(shape(&to, "t"), shape(&from, "t"), "{what}");
            }
        }
    }
}

/// Rows go to the server in one of three ways, by the length of their values. The lengths here are
/// those around which that changes.
#[test]
fn rows_with_long_and_short_values_stay_what_they_are() {
    let db = Database::new();
    let columns = [
        ("id", T::Int64),
        ("a", T::Text),
        ("b", T::Binary),
        ("c", T::NumericText),
        ("d", T::Timestamp { utc: true }),
    ];
    let table = TableDef::new("t", &columns, &["id"]);
    let lengths = [0, 1, 1999, 2000, 2001, 3999, 4000, 4001, 32_767, 32_768, 70_000];
    let rows: Vec<Row> = (0..3000_i64)
        .map(|i| {
            // Most are short, and some are long in one column or in both.
            let long = |n: i64| if i % n == 0 { lengths[(i / n) as usize % 11] } else { 5 };
            let letter = ["a", "\u{e9}", "\u{1d11e}", " "][i as usize % 4];
            let text = letter.repeat(long(7)) + &format!("{i}")[..(i % 2) as usize];
            vec![
                Cell::Int(i),
                if i % 13 == 0 { Cell::Null } else { Cell::text(text) },
                if i % 17 == 0 { Cell::Null } else { Cell::Bytes(vec![i as u8; long(11)]) },
                Cell::text(format!("{i}.{}", "5".repeat(i as usize % 50 + 1))),
                Cell::Int(i * 1_000_001),
            ]
        })
        .collect();
    for (mode, run) in [(Replace, "r1"), (Merge, "r2"), (Replace, "r3")] {
        put(&db, &table, &rows, mode, run).unwrap_or_else(|e| panic!("{mode:?}: {e}"));
        let source = connector(Role::Source, &db.settings());
        open(&source, &["t"], None, ReadMode::Table).unwrap();
        let plan = driver::plan(&source, 0, driver::spec(1)).unwrap();
        let mut found = driver::read(&source, 0, &plan).unwrap().0;
        found.sort_by_key(|r| if let Cell::Int(id) = r[0] { id } else { panic!("no number") });
        assert_eq!(found.len(), rows.len());
        let differs = found.iter().zip(&rows).find(|(a, b)| a != b);
        assert!(differs.is_none(), "{mode:?}: row {:?}", differs.map(|(_, b)| &b[0]));
        assert_eq!(leftovers(&db), []);
    }
}

#[test]
fn keys_that_are_the_same_for_the_target_are_refused_or_found() {
    let table = TableDef::new("t", &[("k", T::Text), ("v", T::Int64)], &["k"]);
    let row = |k: &str, v| vec![Cell::text(k), Cell::Int(v)];
    for kind in [
        "nvarchar(9) COLLATE Latin1_General_100_CI_AS",
        "varchar(9) COLLATE Latin1_General_CI_AS",
        "nvarchar(3000) COLLATE Latin1_General_100_CI_AS",
    ] {
        let db = Database::new();
        let key = if kind.contains("3000") { "" } else { "PRIMARY KEY" };
        db.run(&format!("CREATE TABLE t (k {kind} {key}, v bigint)"));
        put(&db, &table, &[row("a", 1), row("\u{e9}", 2)], Merge, "1").unwrap();
        // Either the same row spelled anew, or another one. Nobody can tell.
        let e = put(&db, &table, &[row("A", 3), row("z", 4)], Merge, "2").unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData, "{kind}: {e}");
        assert!(e.message.contains("\"k\""), "{e}");
        let e = put(&db, &table, &[row("B", 1), row("b", 2)], Merge, "3").unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData, "{kind}: {e}");
        put(&db, &table, &[row("a", 5), row("c", 6)], Merge, "4")
            .unwrap_or_else(|e| panic!("{kind}: {e}"));
        assert_eq!(db.value("SELECT v FROM t WHERE k = 'a'").unwrap(), "5");
        if !key.is_empty() {
            let long = put(&db, &table, &[row("0123456789", 1)], Merge, "5").unwrap_err();
            assert_eq!(long.class, ErrorClass::BadData, "{long}");
        }
        assert_eq!(count(&db, "t"), 3);
    }
    // A table that Elver makes tells all of them apart, but for spaces at the end.
    let db = Database::new();
    let rows = [row("a", 1), row("A", 2), row(" a", 3), row("\u{e1}", 4), row("", 5)];
    for run in ["1", "2"] {
        put(&db, &table, &rows, Merge, run).unwrap();
    }
    assert_eq!(count(&db, "t"), 5);
    for spaces in [vec![row("b", 1), row("b ", 2)], vec![row("a ", 1)]] {
        let e = put(&db, &table, &spaces, Merge, "3").unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData, "{e}");
        assert!(e.message.contains("spaces and zero bytes at the end"), "{e}");
    }
    let e = put(&db, &table, &[row(&"x".repeat(851), 1)], Merge, "4").unwrap_err();
    assert_eq!(e.class, ErrorClass::BadData, "{e}");
    assert_eq!(count(&db, "t"), 5);
    // The same for a new table and for bytes.
    let e = put(&Database::new(), &table, &[row("b", 1), row("b ", 2)], Merge, "1").unwrap_err();
    assert_eq!(e.class, ErrorClass::BadData, "{e}");
    let bytes = TableDef::new("b", &[("k", T::Binary)], &["k"]);
    let rows = [vec![Cell::Bytes(vec![1])], vec![Cell::Bytes(vec![1, 0])]];
    let e = put(&db, &bytes, &rows, Merge, "5").unwrap_err();
    assert_eq!(e.class, ErrorClass::BadData, "{e}");
}

#[test]
fn a_merge_finds_its_rows_whatever_the_table_is_like() {
    for (what, columns, more) in [
        ("another unique index", "id bigint PRIMARY KEY, v nvarchar(20) UNIQUE", ""),
        ("no key", "id bigint, v nvarchar(20)", ""),
        ("another key", "n bigint IDENTITY PRIMARY KEY, id bigint, v nvarchar(20)", ""),
        ("numbers of the server", "id bigint IDENTITY PRIMARY KEY, v nvarchar(20)", ""),
        ("columnstore", "id bigint, v nvarchar(20)", "CREATE CLUSTERED COLUMNSTORE INDEX i ON t"),
        (
            "a trigger that writes elsewhere",
            "id bigint PRIMARY KEY, v nvarchar(20)",
            "CREATE TRIGGER g ON t AFTER INSERT, UPDATE AS \
             INSERT INTO seen SELECT id FROM inserted UNION ALL SELECT 0",
        ),
        ("a column without a default", "id bigint PRIMARY KEY, v nvarchar(20), o int NOT NULL", ""),
        (
            "history",
            "id bigint PRIMARY KEY, v nvarchar(20), a datetime2 GENERATED ALWAYS AS ROW START \
         HIDDEN DEFAULT '2000-01-01', b datetime2 GENERATED ALWAYS AS ROW END HIDDEN DEFAULT \
         '9999-12-31 23:59:59.9999999', PERIOD FOR SYSTEM_TIME (a, b)",
            "ALTER TABLE t SET (SYSTEM_VERSIONING = ON)",
        ),
    ] {
        let db = Database::new();
        db.run("CREATE TABLE seen (id bigint)");
        db.run(&format!("CREATE TABLE t ({columns})"));
        let bare = what.starts_with("a column");
        let (extra, value) = if bare { (", o", ", 9") } else { ("", "") };
        let own = what.starts_with("numbers");
        let on =
            |on: &str| if own { format!("SET IDENTITY_INSERT t {on};") } else { String::new() };
        db.run(&format!(
            "{} INSERT INTO t (id, v{extra}) VALUES (1, 'a'{value}), (2, 'b'{value}), \
             (3, 'c'{value}); {}",
            on("ON"),
            on("OFF")
        ));
        db.run(more);
        let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
        let row = |id, v: &str| vec![Cell::Int(id), Cell::text(v)];
        let mut rows = vec![row(1, "x"), row(3, "y")];
        if !bare {
            rows.push(row(7, "z"));
        }
        // The later row for a key wins.
        rows.push(row(1, "x2"));
        put(&db, &table, &rows, Merge, "1").unwrap_or_else(|e| panic!("{what}: {e}"));
        let found = db.column("SELECT v FROM t ORDER BY id").into_iter().flatten();
        let mut expected = vec!["x2", "b", "y"];
        expected.extend((!bare).then_some("z"));
        assert_eq!(found.collect::<Vec<_>>(), expected, "{what}");
    }
}

/// Somebody asked for errors to be swallowed. Then rows would be lost without a word.
#[test]
fn an_index_that_swallows_rows_is_noticed() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id bigint, v nvarchar(20));\n\
            CREATE UNIQUE INDEX i ON t (v) WITH (IGNORE_DUP_KEY = ON)",
    );
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let rows = [1, 2].map(|id| vec![Cell::Int(id), Cell::text("same")]);
    for mode in [Append, Merge, Replace] {
        put(&db, &table, &rows, mode, "1").expect_err(&format!("{mode:?}"));
        assert_eq!(count(&db, "t"), 0);
    }
}

#[test]
fn columns_change_and_keep_the_rest_of_what_they_are() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int NOT NULL CONSTRAINT mine PRIMARY KEY NONCLUSTERED, \
         a smallint NOT NULL, b nvarchar(9) COLLATE Greek_CI_AS NOT NULL, c decimal(5,2), \
         d decimal(5,2), e int);\nINSERT INTO t VALUES (1, 2, 'x', 1.5, 2.5, 7)",
    );
    let mut table = TableDef::new(
        "t",
        &[
            ("id", T::Int64),
            ("a", T::Int32),
            ("b", T::Text),
            ("c", T::Decimal { precision: 20, scale: 4 }),
            ("d", T::NumericText),
            ("e", T::NumericText),
            ("new", T::Text),
            ("number", T::NumericText),
            ("at", T::Timestamp { utc: true }),
        ],
        &["id"],
    );
    table.schema.fields.iter_mut().skip(1).for_each(|f| f.nullable = true);
    let row = vec![
        Cell::Int(1 << 40),
        Cell::Int(1 << 20),
        Cell::Null,
        Cell::decimal(12345),
        Cell::text("0.5"),
        Cell::text("12345678901234567890"),
        Cell::text("n"),
        Cell::text("1.5"),
        Cell::Int(1),
    ];
    put(&db, &table, &[row], Append, "1").unwrap();
    let rows = db.rows(
        "SELECT CAST(id AS varchar(20)), CAST(a AS varchar(20)), b, \
                        CAST(c AS varchar(20)), d, e, new, number FROM t ORDER BY id",
    );
    let text = |v: &[&str]| v.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>();
    assert_eq!(rows[0][..6], text(&["1", "2", "x", "1.5000", "2.50", "7"]));
    assert_eq!(rows[1][0], Some((1i64 << 40).to_string()));
    assert_eq!(rows[1][2], None);
    assert_eq!(rows[1][4..8], text(&["0.5", "12345678901234567890", "n", "1.5"]));
    let shape = shape(&db, "t");
    assert_eq!(shape[2][5].as_deref(), Some("Greek_CI_AS"));
    let key = "SELECT CONCAT(name, ' ', type_desc COLLATE DATABASE_DEFAULT) FROM sys.indexes \
               WHERE object_id = OBJECT_ID('t') AND is_primary_key = 1";
    assert_eq!(db.value(key).unwrap(), "mine NONCLUSTERED");
    // The marks make the types come back as they were.
    let source = connector(Role::Source, &db.settings());
    let read = driver::read_table(&source, "t", 1, 0).unwrap().schema;
    let types: Vec<_> = read.fields.iter().map(|f| f.ty.clone()).collect();
    assert_eq!(types, table.schema.fields.iter().map(|f| f.ty.clone()).collect::<Vec<_>>());
}

/// The server orders texts by their letters, so '9' would be after '10'.
#[test]
fn the_newest_of_long_numbers_wins() {
    let db = Database::new();
    let numbers = [
        "-1000000000000000000000000000000000000000",
        "-20",
        "-19.5",
        "-19.05",
        "-3",
        "-0.5",
        "0",
        "0.05",
        "0.5",
        "2",
        "2.5",
        "10",
        "10.01",
        "1000000000000000000000000000000000000000.5",
    ];
    let mut table = TableDef::new("t", &[("id", T::Int64), ("n", T::NumericText)], &["id"]);
    table.schema.fields[1].nullable = true;
    let mut rows = vec![];
    for pair in 0..numbers.len() - 1 {
        // The higher one is first, and a missing one is below all.
        rows.push(vec![Cell::Int(pair as i64), Cell::text(numbers[pair + 1])]);
        rows.push(vec![Cell::Int(pair as i64), Cell::text(numbers[pair])]);
        rows.push(vec![Cell::Int(pair as i64), Cell::Null]);
    }
    let (loader, status) = Loader::lock(sink(&db, json!({})), "t", "1").unwrap();
    let mut load = driver::stream_load(&table, Merge, &status).unwrap();
    load.dedup_cursor = Some("n".into());
    loader.client.call(Request::Prepare { streams: vec![load] }).unwrap();
    loader.write(&table, 0, &rows).unwrap();
    loader.commit(0, true, rows.len()).unwrap();
    let expected: Vec<_> = numbers[1..].iter().map(|n| Some(n.to_string())).collect();
    assert_eq!(db.column("SELECT n FROM t ORDER BY id"), expected);
}

#[test]
fn partitioned_targets_take_every_mode() {
    let db = Database::new();
    db.run(
        "CREATE PARTITION FUNCTION f (bigint) AS RANGE RIGHT FOR VALUES (50);\n\
         CREATE PARTITION SCHEME s AS PARTITION f ALL TO ([PRIMARY]);\n\
         CREATE TABLE t (id bigint PRIMARY KEY, v nvarchar(max)) ON s (id)",
    );
    let (table, rows) = numbers("t", 0..100);
    put(&db, &table, &rows, Append, "1").unwrap();
    put(&db, &table, &rows, Merge, "2").unwrap();
    assert_eq!(count(&db, "t"), 100);
    put(&db, &table, &rows[40..60], Replace, "3").unwrap();
    assert_eq!((count(&db, "t WHERE $PARTITION.f(id) = 1"), count(&db, "t")), (10, 20));
}

#[test]
fn a_view_is_refused_and_missing_schemas_are_made() {
    let db = Database::new();
    db.run("CREATE VIEW w AS SELECT 1 AS id");
    let (table, rows) = numbers("w", 0..1);
    let e = put(&db, &table, &rows, Append, "1").unwrap_err();
    assert!(e.message.contains("is a view; load into a table"), "{e}");

    let sink = sink(&db, json!({}));
    lock(&sink, &[stream("new schema.t")], "1").unwrap();
    assert_eq!(count(&db, "[new schema]._etl_commits"), 0);
    connect("master")
        .run(&format!("ALTER DATABASE {} SET READ_ONLY WITH ROLLBACK IMMEDIATE", db.name));
    let e = lock(&self::sink(&db, json!({})), &[stream("t")], "1").unwrap_err();
    assert!(e.message.contains("can only be read"), "{e}");
}

#[test]
fn names_may_be_as_long_and_odd_as_the_server_allows() {
    let db = Database::new();
    for name in ["\u{e9}".repeat(128), "a\"b]c'd [e".into(), "\u{dc}n\u{ef}".into()] {
        let (mut table, rows) = numbers(&name, 0..3);
        table.schema.fields[1].name = "x\"]'; \\@".into();
        for (run, mode) in [Replace, Merge, Append, Replace].into_iter().enumerate() {
            put(&db, &table, &rows, mode, &run.to_string()).unwrap();
        }
        assert_eq!(count(&db, &quote(&name)), 3);
    }
    let (table, rows) = numbers(&"x".repeat(129), 0..3);
    let e = put(&db, &table, &rows, Append, "1").unwrap_err();
    assert!(e.message.contains("longer than 128"), "{e}");
}

/// Changing a table has to wait for those who use it, but not for ever.
#[test]
fn somebody_in_the_way_is_waited_for() {
    let db = Database::new();
    let (table, rows) = numbers("t", 0..10);
    put(&db, &table, &rows, Replace, "1").unwrap();
    let mut other = db.client();
    other.run("BEGIN TRANSACTION");
    other.run("UPDATE t SET v = v WHERE id = 1");
    let e = load(sink(&db, json!({"lock_timeout": 1})), "2", Replace, &table, &rows).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_secs(7));
            other.run("COMMIT");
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
    assert!(e.message.contains("is being loaded by another run"), "{e}");
    lock(&second, &[stream("c")], "2").unwrap();
    drop(first);
    lock(&sink(&db, json!({})), &[stream("b")], "3").unwrap();
}

#[test]
fn rows_that_vanish_from_staging_are_missed() {
    for mode in [Append, Replace, Merge] {
        let db = Database::new();
        db.run("CREATE TABLE t (id bigint, v nvarchar(20))");
        let (table, rows) = numbers("t", 0..100);
        let (loader, status) = Loader::lock(sink(&db, json!({})), "t", "1").unwrap();
        loader.prepare(&table, mode, &status).unwrap();
        loader.write(&table, 0, &rows).unwrap();
        let stage = leftovers(&db).remove(0).unwrap();
        db.run(&format!("DELETE FROM {stage} WHERE id = 5"));
        let e = loader.commit(0, true, 100).unwrap_err();
        assert!(e.message.contains("refusing to commit"), "{mode:?}: {e}");
        assert_eq!(count(&db, "t"), 0, "{mode:?}");
    }
}

/// A database may be told never to wait for the disk. A load still is on it once it is done.
#[test]
fn commits_are_durable_even_where_others_are_not() {
    let db = Database::new();
    db.run(&format!("ALTER DATABASE {} SET DELAYED_DURABILITY = FORCED", db.name));
    let (table, rows) = numbers("t", 0..10);
    for mode in [Append, Replace, Merge] {
        put(&db, &table, &rows, mode, &format!("{mode:?}")).unwrap();
    }
    assert_eq!(count(&db, "t"), 10);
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
        let mut packet = vec![0; 5];
        if client.read_exact(&mut packet).is_err() {
            break;
        }
        // The login is encrypted, without packets around it.
        let is_login = (0x14..=0x17).contains(&packet[0]);
        let at = if is_login { 3 } else { 2 };
        let length = u16::from_be_bytes([packet[at], packet[at + 1]]) as usize;
        packet.resize(if is_login { 5 + length } else { length }, 0);
        if client.read_exact(&mut packet[5..]).is_err() {
            break;
        }
        // The last packet of a message.
        let is_end = !is_login && packet[1] & 1 == 1;
        let last = is_end && left.load(SeqCst) >= 0 && left.fetch_sub(1, SeqCst) == 0;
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
        (Replace, Rows),
        (Replace, Fixed),
        (Append, Nothing),
        (Append, Rows),
        (Append, Fixed),
        (Merge, Rows),
        (Merge, Nothing),
    ];
    let mut unknown = 0;
    for (mode, before) in paths {
        let what = format!("{mode:?} {before:?}");
        for seen in [false, true] {
            for cut in 0.. {
                let db = Database::new();
                let old = if [Rows, Fixed].contains(&before) { 10 } else { 0 };
                if before != Nothing {
                    db.run("CREATE TABLE t (id bigint, v nvarchar(max))");
                    db.run(
                        "INSERT INTO t VALUES (100,''),(1,''),(2,''),(3,''),(4,''),(5,''),(6,''),\
                         (7,''),(8,''),(9,'')",
                    );
                }
                if before == Fixed {
                    db.run("CREATE TRIGGER g ON t AFTER INSERT AS SELECT 1");
                }
                let proxy = Proxy::start(seen);
                let host = format!("127.0.0.1:{}", proxy.port);
                let (server, port, ..) = address();
                let url = db.url().replace(&format!("{server}:{port}"), &host);
                let config = json!({"url": url + "?sslmode=disable"});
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
                let exists = number(&db, "t").is_some();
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
                let sql = "SELECT session_id FROM sys.dm_exec_sessions \
                           WHERE database_id = DB_ID() AND session_id <> @@SPID";
                for id in client.try_rows(sql).unwrap_or_default().into_iter().flatten() {
                    let _ = client.try_run(&format!("KILL {}", id.unwrap()));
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
        let exists = number(&db, "t").is_some();
        assert_eq!(if exists { count(&db, "t") } else { 0 }, expected);
    }
}

// Bad rows.

fn outside(check: impl Fn(&Outside)) {
    let (db, lanes) = (Database::new(), Lanes::new());
    check(&Outside {
        sink: &|| sink(&db, json!({})),
        run: &|sql| db.client().try_run(&sql.replace(" TEXT", " varchar(9)")).is_ok(),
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

#[test]
fn a_refused_row_is_not_shown() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id bigint PRIMARY KEY, v nvarchar(max));\nINSERT INTO t VALUES (70707, 'old')",
    );
    let (table, rows) = numbers("t", 70707..70708);
    let e = put(&db, &table, &rows, Append, "1").unwrap_err();
    assert_eq!(e.class, ErrorClass::BadData, "{e}");
    assert!(e.message.contains("duplicate key"), "{e}");
    assert!(!e.message.contains("70707"), "{e}");
}
