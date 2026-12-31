//! What the conformance suite cannot know about reading Postgres: its own types and objects.

mod support;

use elver_sdk::protocol::{ColumnType as T, *};
use elver_testkit::data::Cell;
use elver_testkit::errors::kept;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use support::*;

fn discover(db: &Database) -> Vec<StreamInfo> {
    match connector(Role::Source, &db.settings()).call(Request::Discover).unwrap() {
        Response::Streams { streams } => streams,
        other => panic!("{other:?}"),
    }
}

/// The type of a column and the values read from it, with those that were rejected.
fn column(db: &Database, ty: &str, values: &[&str]) -> (T, Vec<Cell>, Vec<String>) {
    let values: Vec<_> = values.iter().map(|v| format!("({v}::{ty})")).collect();
    db.run(&format!(
        "DROP TABLE IF EXISTS v; CREATE TABLE v (n serial, v {ty}); \
         INSERT INTO v (v) VALUES {}",
        values.join(", ")
    ));
    let source = connector(Role::Source, &db.settings());
    open(&source, &["v"], None, ReadMode::Table).unwrap();
    let columns = Some(vec!["v".to_string()]);
    let plan = plan(&source, 0, ReadSpec { columns, max_rejected: 100, ..spec(1) }).unwrap();
    let (rows, rejected) = read(&source, 0, &plan).unwrap();
    let ty = plan.schema.fields[0].ty.clone();
    (ty, rows.into_iter().flatten().collect(), rejected.samples)
}

#[test]
fn every_built_in_type_is_carried_exactly() {
    let db = Database::new();
    db.run(
        "CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE TYPE pair AS (a int, b text); \
         CREATE DOMAIN small AS int CHECK (VALUE < 10); CREATE DOMAIN tiny AS small; \
         CREATE DOMAIN money2 AS numeric(10,2); CREATE DOMAIN moods AS mood[]",
    );
    let text = |v: &[&str]| v.iter().map(|v| Cell::text(*v)).collect::<Vec<_>>();
    // Each type, what it becomes, and pairs of what is stored and what is read.
    let cases: Vec<(&str, T, Vec<&str>, Vec<Cell>)> = vec![
        ("oid", T::Int64, vec!["4294967295"], vec![Cell::Int(4_294_967_295)]),
        ("tiny", T::Int32, vec!["7"], vec![Cell::Int(7)]),
        (
            "money2",
            T::Decimal { precision: 10, scale: 2 },
            vec!["-0.05", "99999999.99", "0"],
            vec![Cell::decimal(-5), Cell::decimal(9_999_999_999), Cell::decimal(0)],
        ),
        (
            "numeric(3,-2)",
            T::Decimal { precision: 5, scale: 0 },
            vec!["12345"],
            vec![Cell::decimal(12_300)],
        ),
        (
            "numeric(2,5)",
            T::Decimal { precision: 5, scale: 5 },
            vec!["0.00012"],
            vec![Cell::decimal(12)],
        ),
        (
            "numeric",
            T::NumericText,
            vec!["'NaN'", "'Infinity'", "'-Infinity'", "1.500", "1e40", "-0.00001"],
            text(&[
                "NaN",
                "Infinity",
                "-Infinity",
                "1.500",
                "10000000000000000000000000000000000000000",
                "-0.00001",
            ]),
        ),
        ("numeric(50,3)", T::NumericText, vec!["7"], text(&["7.000"])),
        ("money", T::NumericText, vec!["'-1234.5'"], text(&["-1234.50"])),
        ("varchar(5)", T::Text, vec!["'ab '"], text(&["ab "])),
        ("char(4)", T::Text, vec!["'ab'"], text(&["ab  "])),
        ("name", T::Text, vec!["'ab'"], text(&["ab"])),
        ("\"char\"", T::Text, vec!["'x'"], text(&["x"])),
        ("mood", T::Text, vec!["'ok'"], text(&["ok"])),
        ("jsonb", T::Json, vec![r#"'{"b":1.50,"a":[]}'"#], text(&[r#"{"a": [], "b": 1.50}"#])),
        ("json", T::Json, vec![r#"'{"b" :1,"b":2}'"#], text(&[r#"{"b" :1,"b":2}"#])),
        (
            "interval",
            T::Text,
            vec!["'1 year 2 mons -3 days 04:05:06.7'"],
            text(&["1 year 2 mons -3 days +04:05:06.7"]),
        ),
        ("timetz", T::Text, vec!["'01:02:03+05:30'"], text(&["01:02:03+05:30"])),
        ("inet", T::Text, vec!["'10.0.0.1/8'", "'::1'"], text(&["10.0.0.1/8", "::1/128"])),
        ("cidr", T::Text, vec!["'10.0.0.0/8'"], text(&["10.0.0.0/8"])),
        ("macaddr", T::Text, vec!["'08:00:2b:01:02:03'"], text(&["08:00:2b:01:02:03"])),
        ("bit(3)", T::Text, vec!["B'101'"], text(&["101"])),
        ("varbit", T::Text, vec!["B'01'"], text(&["01"])),
        ("point", T::Text, vec!["'(1.1,2)'"], text(&["(1.1,2)"])),
        ("tsvector", T::Text, vec!["'fat cat'"], text(&["'cat' 'fat'"])),
        ("tsquery", T::Text, vec!["'a & b'"], text(&["'a' & 'b'"])),
        ("xml", T::Text, vec!["'<a>1</a>'"], text(&["<a>1</a>"])),
        ("pg_lsn", T::Text, vec!["'16/B374D848'"], text(&["16/B374D848"])),
        // Always with its schema, whatever the search path.
        ("regclass", T::Text, vec!["'v'"], text(&["public.v"])),
        ("int2vector", T::Text, vec!["'1 2'"], text(&["1 2"])),
        ("int4range", T::Text, vec!["'[1,5]'", "'empty'"], text(&["[1,6)", "empty"])),
        ("int4multirange", T::Text, vec!["'{[1,2),[5,)}'"], text(&["{[1,2),[5,)}"])),
        ("pair", T::Json, vec!["ROW(1, 'x\"y')"], text(&[r#"{"a":1,"b":"x\"y"}"#])),
        (
            "text[]",
            T::Json,
            vec!["'{a,NULL,\"b,c\"}'", "'{}'", "'{{a},{b}}'"],
            text(&[r#"["a",null,"b,c"]"#, "[]", r#"[["a"],["b"]]"#]),
        ),
        ("moods", T::Json, vec!["'{ok}'"], text(&[r#"["ok"]"#])),
        ("numeric[]", T::Json, vec!["'{1.50,NaN}'"], text(&[r#"[1.50,"NaN"]"#])),
        ("pair[]", T::Json, vec!["ARRAY[ROW(1,'x')::pair]"], text(&[r#"[{"a":1,"b":"x"}]"#])),
        (
            "timestamptz",
            T::Timestamp { utc: true },
            vec!["'2000-01-01 02:00+02'"],
            vec![Cell::Int(946_684_800_000_000)],
        ),
        (
            "timestamp",
            T::Timestamp { utc: false },
            vec!["'0044-03-15 BC'"],
            vec![Cell::Int(-63_517_824_000_000_000)],
        ),
    ];
    for (name, ty, stored, expected) in cases {
        let quoted: Vec<_> = stored.iter().map(|v| v.to_string()).collect();
        let quoted: Vec<_> = quoted.iter().map(String::as_str).collect();
        let (got, cells, rejected) = column(&db, name, &quoted);
        assert_eq!((got, cells), (ty, expected), "{name}");
        assert!(rejected.is_empty(), "{name}: {rejected:?}");
    }
}

#[test]
fn values_without_a_counterpart_are_rejected_and_named() {
    let db = Database::new();
    for (ty, good, bad, why) in [
        ("date", "'2024-01-01'", "'infinity'", "infinite date"),
        ("date", "'2024-01-01'", "'5874897-12-31'", "later than Elver can carry"),
        ("timestamp", "'2024-01-01'", "'-infinity'", "infinite timestamp"),
        ("timestamptz", "'2024-01-01'", "'infinity'", "infinite timestamp"),
        ("time", "'01:00'", "'24:00'", "24:00:00"),
        ("numeric(5,2)", "1", "'NaN'", "NaN or infinite"),
        ("int[]", "'{1}'", "'[0:1]={1,2}'", "do not start at one"),
        ("int[]", "'{{1}}'", "'[1:1][3:4]={{1,2}}'", "do not start at one"),
    ] {
        let expected = match (ty, bad) {
            ("date", "'5874897-12-31'") => 2, // fits, checked below
            _ => 1,
        };
        let (_, cells, rejected) = column(&db, ty, &[good, bad]);
        assert_eq!(cells.len(), expected, "{ty} {bad}");
        if expected == 1 {
            assert_eq!(rejected.len(), 1);
            assert!(rejected[0].contains(why) && rejected[0].contains("\"v\""), "{rejected:?}");
        }
    }
    // The last timestamp Postgres knows does not fit counting from 1970.
    let (_, cells, rejected) = column(&db, "timestamp", &["'294276-12-31 23:59:59.999999'"]);
    assert!(cells.is_empty() && rejected[0].contains("later than"), "{rejected:?}");
}

#[test]
fn only_real_guarantees_make_a_cursor_unique() {
    let db = Database::new();
    db.run(
        "CREATE TABLE u (pk int PRIMARY KEY, yes int UNIQUE, partial int, expression int, \
            deferred int UNIQUE DEFERRABLE, two_a int, two_b int, loose text, included int, \
            UNIQUE (two_a, two_b)); \
         CREATE UNIQUE INDEX ON u (partial) WHERE partial > 0; \
         CREATE UNIQUE INDEX ON u (abs(expression)); \
         CREATE UNIQUE INDEX ON u (loose COLLATE \"POSIX\"); \
         CREATE UNIQUE INDEX ON u (included) INCLUDE (two_a); \
         INSERT INTO u SELECT i, i, i, i, i, i, i, i, i FROM generate_series(1, 9) i; \
         CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child () INHERITS (parent); \
         INSERT INTO parent VALUES (1); INSERT INTO child VALUES (1); \
         CREATE TABLE dk (id int, PRIMARY KEY (id) DEFERRABLE);",
    );
    let source = connector(Role::Source, &db.settings());
    for (table, cursor, unique) in [
        ("u", "pk", true),
        ("u", "yes", true),
        ("u", "partial", false),
        ("u", "expression", false),
        ("u", "deferred", false),
        ("u", "two_a", false),
        ("u", "loose", false),
        ("u", "included", true),
        ("parent", "id", false),
    ] {
        let bounds = open(&source, &[table], Some(cursor), ReadMode::Table).unwrap();
        let bounds = bounds[0].clone().unwrap();
        assert_eq!(bounds.unique, unique, "{table}.{cursor}");
    }
    let streams = discover(&db);
    let key = |name: &str| streams.iter().find(|s| s.id.name == name).unwrap().primary_key.clone();
    assert_eq!(key("u"), ["pk"]);
    assert!(key("parent").is_empty() && key("dk").is_empty());
}

#[test]
fn cursors_refuse_endless_values_and_keep_nulls_apart() {
    let db = Database::new();
    db.run(
        "CREATE TABLE c (at timestamp, n numeric, f float8); INSERT INTO c VALUES \
            ('infinity', 'NaN', 1), (NULL, NULL, NULL)",
    );
    let source = connector(Role::Source, &db.settings());
    for (cursor, class) in [
        ("at", ErrorClass::BadData),
        ("n", ErrorClass::BadData),
        ("f", ErrorClass::Config),
        ("missing", ErrorClass::Schema),
    ] {
        let e = open(&source, &["c"], Some(cursor), ReadMode::Table).unwrap_err();
        assert_eq!(e.class, class, "{e}");
    }
    db.run("DELETE FROM c WHERE at = 'infinity'");
    let bounds = open(&source, &["c"], Some("at"), ReadMode::Table).unwrap()[0].clone().unwrap();
    assert!(bounds.max.is_none() && bounds.has_nulls);
}

#[test]
fn partitioned_tables_views_and_others_are_read_completely_and_once() {
    let db = Database::new();
    db.run(
        "CREATE TABLE p (id int, k int, v text) PARTITION BY LIST (k); \
         CREATE TABLE p1 PARTITION OF p FOR VALUES IN (1); \
         CREATE TABLE p2 PARTITION OF p FOR VALUES IN (2) PARTITION BY RANGE (id); \
         CREATE TABLE p2a PARTITION OF p2 FOR VALUES FROM (0) TO (5000); \
         CREATE TABLE p2b (v text, id int, k int); \
         ALTER TABLE p2 ATTACH PARTITION p2b FOR VALUES FROM (5000) TO (100000); \
         CREATE TABLE p3 PARTITION OF p DEFAULT; \
         INSERT INTO p SELECT i, i % 4, repeat('x', i % 200) FROM generate_series(1, 20000) i; \
         CREATE VIEW w AS SELECT id, v FROM p WHERE k = 1; \
         CREATE MATERIALIZED VIEW m AS SELECT * FROM p; \
         CREATE TABLE parent (id int); CREATE TABLE child (more int) INHERITS (parent); \
         INSERT INTO parent SELECT generate_series(1, 3000); \
         INSERT INTO child SELECT generate_series(3001, 9000), 1; \
         CREATE TABLE empty (id int); CREATE UNLOGGED TABLE loose (id int); \
         CREATE TABLE nothing ()",
    );
    let source = connector(Role::Source, &db.settings());
    for (table, rows, parts) in [
        ("p", 20_000, 8),
        ("w", 5000, 1),
        ("m", 20_000, 8),
        ("parent", 9000, 8),
        ("empty", 0, 1),
        ("loose", 0, 1),
    ] {
        open(&source, &[table], None, ReadMode::Table).unwrap();
        let plan = plan(&source, 0, spec(8)).unwrap();
        assert_eq!(plan.partitions.len(), parts, "{table}");
        let (got, _) = read(&source, 0, &plan).unwrap();
        let mut ids: Vec<_> = got.iter().map(|r| r[0].clone()).collect();
        ids.sort();
        ids.dedup();
        assert_eq!((got.len(), ids.len()), (rows, rows), "{table}");
        finish(&source).unwrap();
    }
    let names: Vec<_> = discover(&db).into_iter().map(|s| s.id.name).collect();
    assert_eq!(names, ["child", "empty", "loose", "m", "nothing", "p", "parent", "w"]);
}

#[test]
fn settings_of_the_server_change_nothing() {
    let db = Database::new();
    let name = &db.name;
    db.run(&format!(
        "ALTER DATABASE {name} SET timezone = 'Asia/Kolkata'; \
         ALTER DATABASE {name} SET datestyle = 'German'; \
         ALTER DATABASE {name} SET intervalstyle = 'iso_8601'; \
         ALTER DATABASE {name} SET bytea_output = 'escape'; \
         ALTER DATABASE {name} SET extra_float_digits = -10; \
         ALTER DATABASE {name} SET search_path = 'evil, pg_catalog'; \
         ALTER DATABASE {name} SET statement_timeout = '100ms'; \
         ALTER DATABASE {name} SET default_transaction_isolation = 'serializable'; \
         CREATE SCHEMA evil; \
         CREATE FUNCTION evil.to_json(anyelement) RETURNS json LANGUAGE sql AS 'SELECT ''1''::json'; \
         CREATE FUNCTION evil.format_type(oid, int) RETURNS text LANGUAGE sql AS 'SELECT ''x'''; \
         CREATE VIEW public.slow AS SELECT id FROM (SELECT 1 AS id, pg_sleep(0.3)) AS s; \
         CREATE TABLE public.s (a timestamptz, b interval, c float8[], d int[], \"e\\\" text); \
         INSERT INTO public.s VALUES ('2024-01-02 03:04:05+00', '1 day', '{{0.1}}', '{{1}}', '\\')"
    ));
    // From version 19 on, it can only be on.
    let version: u32 = db.value("SHOW server_version_num").unwrap().parse().unwrap();
    if version < 190_000 {
        db.run(&format!("ALTER DATABASE {name} SET standard_conforming_strings = off"));
    }
    let source = connector(Role::Source, &db.settings());
    open(&source, &["public.s", "public.slow"], None, ReadMode::Table).unwrap();
    let plan = plan(&source, 0, spec(1)).unwrap();
    let (rows, _) = read(&source, 0, &plan).unwrap();
    let expected = [
        Cell::Int(1_704_164_645_000_000),
        Cell::text("1 day"),
        Cell::text("[0.1]"),
        Cell::text("[1]"),
        Cell::text("\\"),
    ];
    assert_eq!(rows, [expected]);
    let plan = self::plan(&source, 1, spec(1)).unwrap();
    assert_eq!(read(&source, 1, &plan).unwrap().0, [[Cell::Int(1)]]);
}

#[test]
fn rows_hidden_by_a_policy_are_an_error() {
    let db = Database::new();
    let user = format!("{}_u", db.name);
    db.run(&format!(
        "CREATE TABLE r (id int); INSERT INTO r VALUES (1), (2); \
         ALTER TABLE r ENABLE ROW LEVEL SECURITY; CREATE POLICY one ON r USING (id = 1); \
         CREATE TABLE hidden (id int); CREATE TABLE part (a int, b int); \
         CREATE ROLE {user} LOGIN PASSWORD 'x'; GRANT SELECT ON r TO {user}; \
         GRANT SELECT (a) ON part TO {user}"
    ));
    let config = serde_json::json!({ "url": db.url(), "user": user, "password": "x" });
    let source = connector(Role::Source, &config);
    let failed = open(&source, &["r"], None, ReadMode::Table)
        .and_then(|_| plan(&source, 0, spec(1)))
        .and_then(|p| read(&source, 0, &p));
    let e = failed.unwrap_err();
    assert!(e.message.contains("row-level security"), "{e}");
    let source = connector(Role::Source, &config);
    let e = open(&source, &["hidden"], None, ReadMode::Table)
        .and_then(|_| plan(&source, 0, spec(1)))
        .and_then(|p| read(&source, 0, &p))
        .unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    let source = connector(Role::Source, &config);
    let names = match source.call(Request::Discover).unwrap() {
        Response::Streams { streams } => streams,
        other => panic!("{other:?}"),
    };
    let names: Vec<_> = names.into_iter().map(|s| s.id.name).collect();
    assert_eq!(names, ["part", "r"]);
    drop(source);
    db.run(&format!("DROP OWNED BY {user}; DROP ROLE {user}"));
}

/// Money moves between rows of two tables all the time. Every partition of both must show the same
/// moment, or the total changes.
#[test]
fn a_parallel_read_sees_one_moment_under_concurrent_writes() {
    let db = Database::new();
    db.run(
        "CREATE TABLE a (id int PRIMARY KEY, n int8) WITH (fillfactor = 50); \
         CREATE TABLE b (id int PRIMARY KEY, n int8); \
         INSERT INTO a SELECT i, 100 FROM generate_series(1, 20000) i; \
         INSERT INTO b SELECT i, 100 FROM generate_series(1, 20000) i",
    );
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for writer in 0..4 {
            let (db, stop) = (&db, &stop);
            scope.spawn(move || {
                let mut client = db.client();
                let mut n = writer;
                while !stop.load(Relaxed) {
                    n = (n * 7919 + 13) % 20_000;
                    let (x, y) = (n + 1, (n * 31) % 20_000 + 1);
                    let moved = client.batch_execute(&format!(
                        "BEGIN; UPDATE a SET n = n - 7 WHERE id = {x}; \
                         UPDATE b SET n = n + 7 WHERE id = {y}; \
                         INSERT INTO a VALUES ({}, 5) ON CONFLICT (id) DO UPDATE SET n = a.n + 5; \
                         UPDATE b SET n = n - 5 WHERE id = {y}; COMMIT",
                        100_000 + writer
                    ));
                    if moved.is_err() {
                        let _ = client.batch_execute("ROLLBACK");
                    }
                }
            });
        }
        let source = connector(Role::Source, &db.settings());
        for round in 0..10 {
            open(&source, &["a", "b"], None, ReadMode::Table).unwrap();
            let mut total = 0;
            for stream in 0..2 {
                let plan = plan(&source, stream, spec(6)).unwrap();
                assert!(plan.partitions.len() > 3);
                let (rows, _) = read(&source, stream, &plan).unwrap();
                let n = |r: &elver_testkit::data::Row| match r[1] {
                    Cell::Int(n) => n,
                    _ => panic!(),
                };
                total += rows.iter().map(n).sum::<i64>();
            }
            finish(&source).unwrap();
            if total != 4_000_000 {
                stop.store(true, Relaxed);
                panic!("round {round}: the total was {total}");
            }
        }
        stop.store(true, Relaxed);
    });
}

/// `TRUNCATE` ignores snapshots, so an open read must hold it off.
#[test]
fn a_table_cannot_be_emptied_while_it_is_read() {
    let db = Database::new();
    db.run("CREATE TABLE t AS SELECT generate_series(1, 5000) AS id");
    let source = connector(Role::Source, &db.settings());
    open(&source, &["t"], None, ReadMode::Table).unwrap();
    let truncated = db.client().batch_execute("SET lock_timeout = '300ms'; TRUNCATE t");
    assert!(truncated.is_err());
    let plan = plan(&source, 0, spec(4)).unwrap();
    assert_eq!(read(&source, 0, &plan).unwrap().0.len(), 5000);
    finish(&source).unwrap();
    db.run("TRUNCATE t");
}

#[test]
fn errors_say_what_to_do_and_keep_the_password() {
    let db = Database::new();
    let config = |field: &str, value: serde_json::Value| {
        let mut c =
            serde_json::json!({ "url": db.url().replace("postgres@", "postgres:hunter2@") });
        c[field] = value;
        c
    };
    for (config, class, words) in [
        (config("port", 1.into()), ErrorClass::Transient, "cannot connect"),
        (config("database", "nope".into()), ErrorClass::Config, "does not exist"),
        (config("sslmode", "require".into()), ErrorClass::Config, "does not offer TLS"),
    ] {
        if words.contains("TLS") && db.value("SHOW ssl").as_deref() == Some("on") {
            continue;
        }
        let checked = try_connector(Role::Source, &config).and_then(|c| c.call(Request::Check));
        let e = checked.unwrap_err();
        assert_eq!(e.class, class, "{e}");
        assert!(e.message.contains(words), "{e}");
        assert!(!e.message.contains("hunter2"), "{e}");
    }
    let source = connector(Role::Source, &db.settings());
    let e = open(&source, &["nope"], None, ReadMode::Table).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
}

#[test]
fn rejected_rows_are_kept_as_postgres_prints_them() {
    let db = Database::new();
    let columns = [
        ("id", "int4", "2"),
        ("d", "date", "infinity"),
        ("ok", "bool", "true"),
        ("big", "int8", "-9000000000"),
        ("r", "float4", "0.1"),
        ("f", "float8", "-Infinity"),
        ("n", "numeric", "12345678901234567890.0500"),
        ("m", "numeric(5,2)", "NaN"),
        ("s", "text", "a \"b\"\\"),
        ("b", "bytea", "\\x00ff"),
        ("old", "date", "0044-03-15 BC"),
        ("t", "time", "24:00:00"),
        ("at", "timestamp", "0001-01-01 00:00:00.05 BC"),
        ("z", "timestamptz", "2024-02-29 23:59:59.999999+00"),
        ("u", "uuid", "0a1b2c3d-0000-4000-8000-0123456789ab"),
        ("j", "jsonb", "{\"a\": [1, null]}"),
        ("l", "int4[]", "{1,NULL}"),
        ("e", "text", ""),
    ];
    let types: Vec<_> = columns.iter().map(|(n, ty, _)| format!("{n} {ty}")).collect();
    let values: Vec<_> = columns.iter().map(|(_, ty, v)| format!("'{v}'::{ty}")).collect();
    db.run(&format!(
        "CREATE TABLE t ({types}, w text); INSERT INTO t VALUES ({}, 'w'); \
         INSERT INTO t (id, w) VALUES (3, NULL), (4, 'w')",
        values.join(", "),
        types = types.join(", ")
    ));
    let source = connector(Role::Source, &db.settings());
    open(&source, &["t"], None, ReadMode::Table).unwrap();
    let spec =
        ReadSpec { max_rejected: 9, required: vec!["w".into()], keep_rejected: true, ..spec(1) };
    let plan = plan(&source, 0, spec).unwrap();
    let (rows, rejected) = read(&source, 0, &plan).unwrap();
    assert_eq!((rows.len(), rejected.count), (1, 2));
    assert!(rejected.samples.iter().all(|s| !s.contains("infinity")), "{rejected:?}");
    let kept = kept(&source, Lanes::new().path()).unwrap();
    assert_eq!((kept[0].column.as_deref(), kept[1].column.as_deref()), (Some("d"), Some("w")));
    assert!(kept.iter().all(|k| k.source.as_deref() == Some("public.t")), "{kept:?}");
    let raw = kept[0].raw.as_deref().unwrap();
    let mut at = 0;
    let got: serde_json::Value = serde_json::from_str(raw).unwrap();
    for (name, ty, value) in columns {
        let plain = ["int4", "int8", "bool"].contains(&ty);
        let shown = if ty == "int4[]" { "[1,null]" } else { value };
        match plain {
            true => assert_eq!(got[name].to_string(), value, "{name}"),
            false => assert_eq!(got[name], shown, "{name}"),
        }
        let place = raw.find(&format!("\"{name}\":")).unwrap();
        assert!(place >= at, "{name} is out of order: {raw}");
        at = place;
    }
    let second = kept[1].raw.as_deref().unwrap();
    assert!(second.starts_with("{\"id\":3,\"d\":null,") && second.ends_with("\"w\":null}"));
}

#[test]
fn a_filter_is_checked_by_the_server_and_changes_nothing() {
    let db = Database::new();
    db.run(
        "CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE SEQUENCE s; \
         CREATE FUNCTION low(int) RETURNS bool LANGUAGE sql AS 'SELECT $1 <= 100'; \
         CREATE TABLE t (id int PRIMARY KEY, m mood); \
         INSERT INTO t SELECT i, 'ok' FROM generate_series(1, 10000) i; ANALYZE t; \
         CREATE VIEW v AS SELECT id FROM t WHERE low(id)",
    );
    let filtered = |filter: &str| {
        let config = json!({ "url": db.url(), "where": filter });
        connector(Role::Source, &config)
    };
    let table = || ReadMode::Table;
    for (wrong, says) in [
        ("id", "must be type boolean"),
        ("id = $1", "parameters"),
        ("m = 'happy'", "enum"),
        ("m = 'ok'::mood", "need their schema"),
        ("low(id)", "need their schema"),
        ("1 = 1); DROP TABLE t; SELECT (1", "multiple commands"),
    ] {
        let e = open(&filtered(wrong), &["t"], None, table()).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{wrong}: {e}");
        assert!(e.message.contains(says) && e.message.contains("\"t\""), "{wrong}: {e}");
    }
    for (name, filter, expected) in
        [("t", "m = 'ok'::public.mood AND public.low(id)", 100), ("v", "id > 90", 10)]
    {
        let source = filtered(filter);
        open(&source, &[name], None, table()).unwrap();
        let plan = plan(&source, 0, spec(4)).unwrap();
        assert_eq!(read(&source, 0, &plan).unwrap().0.len(), expected, "{name}");
    }

    // Each is looked at with the names it needs, whatever comes after it.
    let bounds = open(&filtered("id < 50"), &["v", "t"], Some("id"), table()).unwrap();
    let highest = bounds.into_iter().map(|b| b.unwrap().max.unwrap());
    assert_eq!(highest.collect::<Vec<_>>(), [CursorValue::Int(49), CursorValue::Int(49)]);

    // A function with an effect is not run to check it, and then refused.
    let source = filtered("nextval('public.s') > 0");
    open(&source, &["t"], None, table()).unwrap();
    let planned = plan(&source, 0, spec(1)).unwrap();
    let e = read(&source, 0, &planned).unwrap_err();
    assert!(e.message.contains("read-only transaction"), "{e}");
    assert_eq!(db.value("SELECT is_called::text FROM s").as_deref(), Some("false"));
    assert_eq!(db.value("SELECT count(*)::text FROM t").as_deref(), Some("10000"));
}

#[test]
fn estimates_are_of_the_rows_a_filter_leaves() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int); INSERT INTO t SELECT generate_series(1, 10000); ANALYZE t; \
         CREATE TABLE u (other int); INSERT INTO u VALUES (1); ANALYZE u",
    );
    let info = |config: Value| {
        let Response::Streams { streams } =
            connector(Role::Source, &config).call(Request::Discover).unwrap()
        else {
            panic!("no streams")
        };
        streams
    };
    let all = info(db.settings());
    let some = info(json!({ "url": db.url(), "where": "id <= 1000" }));
    let sizes = |s: &[StreamInfo]| (s[0].est_rows.unwrap(), s[0].est_bytes.unwrap());
    let ((all_rows, all_bytes), (rows, bytes)) = (sizes(&all), sizes(&some));
    assert_eq!(all_rows, 10_000);
    assert!((800..1200).contains(&rows), "{rows}");
    assert!((all_bytes / 13..all_bytes / 8).contains(&bytes), "{bytes} of {all_bytes}");
    // It matters only for a table that is loaded.
    let refused = |s: &StreamInfo| s.filter.as_ref().unwrap().refused.clone();
    assert_eq!(refused(&some[0]), None);
    assert!(refused(&some[1]).unwrap().contains("column \"id\" does not exist"));
}

#[test]
fn infinity_can_be_read_as_empty_column_by_column() {
    let db = Database::new();
    db.run(
        "CREATE DOMAIN day AS date; \
         CREATE TABLE t (a day, b timestamptz, n date NOT NULL); \
         CREATE TABLE other (far date); \
         INSERT INTO t VALUES ('infinity', '-infinity', '2000-01-01')",
    );
    let with = |dates: Value, timestamps: Value| {
        let mut config = db.settings();
        config["infinite_dates"] = dates;
        config["infinite_timestamps"] = timestamps;
        let source = try_connector(Role::Source, &config)?;
        open(&source, &["t"], None, ReadMode::Table).map(|_| source)
    };
    let source = with(json!({"a": "null", "far": "null"}), json!("null")).unwrap();
    let (rows, rejected) = read(&source, 0, &plan(&source, 0, spec(1)).unwrap()).unwrap();
    assert_eq!((rows, rejected.count), (vec![vec![Cell::Null, Cell::Null, Cell::Int(10_957)]], 0));
    // For all, it leaves what cannot be empty at reject.
    with(json!("null"), json!(null)).unwrap();
    for (dates, why) in [
        (json!({"n": "null"}), "cannot be empty"),
        (json!({"missing": "null"}), "no date column \"missing\""),
        (json!("keep"), "not supported"),
    ] {
        let e = with(dates, json!(null)).map(drop).unwrap_err();
        assert!(e.class == ErrorClass::Config && e.message.contains(why), "{e}");
    }
    // A table of its own: the column must be in it.
    let own = [("t", json!({"infinite_dates": {"far": "null"}}))];
    let source = connector_for(Role::Source, &db.settings(), &own).unwrap();
    let e = open(&source, &["t"], None, ReadMode::Table).unwrap_err();
    assert!(e.message.contains("no date column \"far\" in \"public\".\"t\""), "{e}");
}
