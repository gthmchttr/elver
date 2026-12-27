//! What the conformance suite cannot know about writing to Postgres: what users add to a table must
//! survive a load, and nothing may change on its way in.

mod support;

use elver_sdk::protocol::{client::Client, ColumnType as T, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::errors::{Both, Outside};
use elver_testkit::{lock, lookup, Load};
use serde_json::json;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::*;

/// One load of rows straight into the sink, in as many lanes.
fn put(
    config: &serde_json::Value,
    table: &TableDef,
    lanes: &[&[Row]],
    mode: WriteMode,
    run: &str,
) -> Result<()> {
    let sink = connector(Role::Sink, config);
    let streams = [stream(&table.name)];
    let status = lock(&sink, &streams, run)?;
    let alter = match &status[0].schema {
        Some(now) => table.schema.changes_for(now)?,
        None => vec![],
    };
    stage(&sink, table, lanes, mode, alter)?;
    let rows = lanes.iter().map(|l| l.len() as u64).sum();
    commit(&sink, rows).map(drop)
}

fn stage(
    sink: &Client,
    table: &TableDef,
    lanes: &[&[Row]],
    mode: WriteMode,
    alter: Vec<SchemaChange>,
) -> Result<()> {
    let load = StreamLoad {
        schema: table.schema.clone(),
        mode,
        key: table.key.clone(),
        changes: false,
        alter,
        dedup_cursor: None,
        errors: false,
        chunks: false,
    };
    sink.call(Request::Prepare { streams: vec![load] })?;
    write_lanes(sink, table, lanes, 0)
}

fn write_lanes(sink: &Client, table: &TableDef, lanes: &[&[Row]], first: u32) -> Result<()> {
    let sockets = Lanes::new();
    let mut waiting = vec![];
    for (partition, rows) in (first..).zip(lanes) {
        let lane = sockets.next();
        sink.call(Request::BindLane { lane: lane.clone() })?;
        let slot = Slot { stream: 0, partition, chunk: 0 };
        waiting.push(sink.send(Request::WriteLane { lane: lane.clone(), slot })?);
        let mut feed = elver_testkit::peer::Feed::connect(&lane, &table.schema)?;
        for rows in rows.chunks(1000) {
            if feed.send(rows).is_err() {
                break; // the sink gave up and says why
            }
        }
        let _ = feed.finish();
    }
    waiting.into_iter().try_for_each(|w| w.wait().map(drop))
}

fn commit(sink: &Client, rows: u64) -> Result<Vec<CommitReceipt>> {
    let streams = vec![StreamCommit { staged_rows: rows, state: json!({}) }];
    match sink.call(Request::Commit(CommitSpec { chunk: 0, last: true, streams }))? {
        Response::Committed { receipts } => Ok(receipts),
        other => panic!("{other:?}"),
    }
}

fn copy(from: &Database, to: &Database, names: &[&str], mode: WriteMode, run: &str) -> Result<()> {
    let source = connector(Role::Source, &from.settings());
    let sink = connector(Role::Sink, &to.settings());
    let streams: Vec<_> = names.iter().map(|n| stream(n)).collect();
    let lanes = Lanes::new();
    let load = Load {
        source: &source,
        sink: &sink,
        streams: &streams,
        run_id: run,
        mode,
        resume: None,
        partitions: 4,
        max_rejected: 0,
        lanes: lanes.path(),
    };
    load.run().map(drop)
}

fn numbers(name: &str, ids: std::ops::Range<i64>) -> (TableDef, Vec<Row>) {
    let table = TableDef::new(name, &[("id", T::Int64), ("v", T::Text)], &["id"]);
    (table, ids.map(|i| vec![Cell::Int(i), Cell::text(format!("v{i}"))]).collect())
}

/// Everything about a table that is not its rows.
fn belongings(db: &Database) -> Vec<Option<String>> {
    db.column(
        "SELECT x FROM (SELECT 1, indexdef::text AS x FROM pg_indexes WHERE tablename = 't' \
         UNION ALL SELECT 2, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 't'::regclass \
         UNION ALL SELECT 3, pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid = 't'::regclass \
         UNION ALL SELECT 4, relacl::text || relowner || coalesce(reloptions::text, '') \
             FROM pg_class WHERE oid = 't'::regclass \
         UNION ALL SELECT 5, obj_description('t'::regclass) || col_description('t'::regclass, 2) \
         UNION ALL SELECT 6, pg_get_viewdef('w'::regclass) \
         UNION ALL SELECT 7, polname::text FROM pg_policy \
         UNION ALL SELECT 8, prpubid::text FROM pg_publication_rel \
         UNION ALL SELECT 9, pg_get_expr(adbin, adrelid) FROM pg_attrdef) AS b(n, x) ORDER BY n, x",
    )
}

#[test]
fn a_replace_keeps_whatever_users_attached() {
    let db = Database::new();
    let (table, rows) = numbers("t", 0..100);
    put(&db.settings(), &table, &[&rows], WriteMode::Replace, "r1").unwrap();
    let first = db.value("SELECT 't'::regclass::oid::text");
    // While nothing is attached, a new table takes the place of the old one.
    put(&db.settings(), &table, &[&rows], WriteMode::Replace, "r2").unwrap();
    assert_ne!(db.value("SELECT 't'::regclass::oid::text"), first);
    db.run(
        "ALTER TABLE t ADD PRIMARY KEY (id); CREATE INDEX ON t (lower(v)); \
         ALTER TABLE t ADD CHECK (id >= 0); ALTER TABLE t ALTER v SET DEFAULT 'x'; \
         CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'; \
         CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f(); \
         GRANT SELECT ON t TO PUBLIC; ALTER TABLE t SET (fillfactor = 70); \
         COMMENT ON TABLE t IS 'mine'; COMMENT ON COLUMN t.v IS 'also mine'; \
         CREATE VIEW w AS SELECT v FROM t; CREATE POLICY p ON t USING (true); \
         CREATE PUBLICATION pub FOR TABLE t",
    );
    let before = belongings(&db);
    assert!(before.len() >= 9, "{before:?}");
    let (_, rows) = numbers("t", 50..70);
    put(&db.settings(), &table, &[&rows], WriteMode::Replace, "r3").unwrap();
    assert_eq!(belongings(&db), before);
    assert_eq!(db.value("SELECT count(*) || ' ' || min(id) FROM t").unwrap(), "20 50");
}

/// Each of these alone must keep a table from being swapped.
#[test]
fn one_thing_attached_is_enough_to_keep_the_table() {
    let db = Database::new();
    let user = format!("{}_u", db.name);
    db.run(&format!("CREATE ROLE {user}"));
    let (table, rows) = numbers("t", 1..10);
    for attach in [
        "CREATE INDEX ON t (v)",
        "ALTER TABLE t ADD CHECK (id > 0)",
        "GRANT SELECT ON t TO elver_other_user",
        "GRANT SELECT (v) ON t TO elver_other_user",
        "COMMENT ON COLUMN t.v IS 'x'",
        "CREATE VIEW w AS SELECT id FROM t",
        "CREATE FUNCTION g(t) RETURNS int LANGUAGE sql AS 'SELECT 1'",
        "CREATE TABLE other (r t)",
        "CREATE TABLE child () INHERITS (t)",
        "ALTER TABLE t ALTER v SET DEFAULT 'x'",
        "ALTER TABLE t ALTER v SET STATISTICS 500",
        "ALTER TABLE t ALTER v SET (n_distinct = 5)",
        "ALTER TABLE t ALTER v SET STORAGE EXTERNAL",
        "ALTER TABLE t ALTER v TYPE varchar",
        "ALTER TABLE t ALTER v TYPE text COLLATE \"C\"",
        "ALTER TABLE t SET (fillfactor = 50)",
        "ALTER TABLE t SET (toast.autovacuum_enabled = false)",
        "ALTER TABLE t OWNER TO elver_other_user",
        "ALTER TABLE t SET UNLOGGED",
        "ALTER TABLE t REPLICA IDENTITY FULL",
        "CREATE STATISTICS s ON id, v FROM t",
        "CREATE RULE r AS ON DELETE TO t DO ALSO NOTHING",
        "CREATE PUBLICATION only_t FOR TABLE t",
    ] {
        db.run("DROP TABLE IF EXISTS t, other, _etl_commits CASCADE");
        put(&db.settings(), &table, &[&rows], WriteMode::Replace, "a").unwrap();
        db.run(&attach.replace("elver_other_user", &user));
        let before = db.value("SELECT 't'::regclass::oid::text");
        put(&db.settings(), &table, &[&rows], WriteMode::Replace, "b").unwrap();
        assert_eq!(db.value("SELECT 't'::regclass::oid::text"), before, "{attach}");
    }
    db.run(&format!("DROP TABLE t CASCADE; DROP ROLE {user}"));
}

#[test]
fn foreign_keys_are_never_followed_into_other_tables() {
    let db = Database::new();
    let (table, rows) = numbers("t", 1..10);
    let attempt = |rule: &str| {
        db.run(&format!(
            "DROP TABLE IF EXISTS t, c; CREATE TABLE t (id int8 PRIMARY KEY, v text); \
             CREATE TABLE c (id int8 REFERENCES t {rule}); \
             INSERT INTO t VALUES (1, 'old'); INSERT INTO c VALUES (1)"
        ));
        let done = put(&db.settings(), &table, &[&rows], WriteMode::Replace, "r");
        assert_eq!(db.value("SELECT count(id)::text FROM c").unwrap(), "1", "{rule}");
        done
    };
    for rule in ["ON DELETE CASCADE", "ON DELETE SET NULL"] {
        assert_eq!(attempt(rule).unwrap_err().class, ErrorClass::Config);
    }
    assert_eq!(attempt("").unwrap_err().class, ErrorClass::BadData);
    // Checked at the end, when row 1 is there again.
    attempt("DEFERRABLE").unwrap();
    assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "9");
    // Merging updates in place.
    db.run("INSERT INTO c VALUES (2)");
    put(&db.settings(), &table, &[&rows], WriteMode::Merge, "m").unwrap();
    // A constraint that fails in the commit itself is a definite answer.
    let (_, none) = numbers("t", 5..6);
    let e = put(&db.settings(), &table, &[&none], WriteMode::Replace, "n");
    assert_eq!(e.unwrap_err().class, ErrorClass::BadData);
    assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "9");
}

/// Types that Postgres would round or cut to on assignment.
#[test]
fn values_that_do_not_fit_the_users_columns_exactly_are_refused() {
    let db = Database::new();
    let ts = |utc| T::Timestamp { utc };
    let dec = T::Decimal { precision: 10, scale: 4 };
    let cases = [
        ("varchar(3)", T::Text, Cell::text("abc"), Some(Cell::text("ab  "))),
        ("char(3)", T::Text, Cell::text("ab"), Some(Cell::text("abcd"))),
        ("name", T::Text, Cell::text("abc"), Some(Cell::text("x".repeat(64)))),
        ("bit(3)", T::Text, Cell::text("101"), Some(Cell::text("1011"))),
        ("interval", T::Text, Cell::text("1 day"), Some(Cell::text("one"))),
        ("interval(0)", T::Text, Cell::text("00:00:01"), Some(Cell::text("00:00:01.5"))),
        ("interval day", T::Text, Cell::text("1 day"), Some(Cell::text("1 day 02:00"))),
        ("inet", T::Text, Cell::text("10.0.0.1"), Some(Cell::text("10.0.0"))),
        ("int4range", T::Text, Cell::text("[1,2)"), Some(Cell::text("1"))),
        ("mood", T::Text, Cell::text("ok"), Some(Cell::text("bad"))),
        ("money", T::NumericText, Cell::text("1.25"), Some(Cell::text("1.255"))),
        ("numeric(50,2)", T::NumericText, Cell::text("1.25"), Some(Cell::text("1.255"))),
        ("numeric(50,2)", dec, Cell::decimal(12_500), Some(Cell::decimal(12_550))),
        ("timestamp(0)", ts(false), Cell::Int(1_000_000), Some(Cell::Int(1_500_000))),
        ("timestamptz(3)", ts(true), Cell::Int(1_500_000), Some(Cell::Int(1_500_001))),
        ("time(0)", T::Time, Cell::Int(1_000_000), Some(Cell::Int(1_500_000))),
        ("int[]", T::Json, Cell::text("[1, null, 2]"), Some(Cell::text(r#"{"a":1}"#))),
        ("int[]", T::Json, Cell::text("[[1],[2]]"), Some(Cell::text("[1.5]"))),
        ("pair", T::Json, Cell::text(r#"{"a":1,"b":"x"}"#), Some(Cell::text(r#"{"a":1,"c":2}"#))),
        ("small", T::Int32, Cell::Int(5), Some(Cell::Int(50))),
        ("jsonb", T::Json, Cell::text(r#"{"a":1}"#), Some(Cell::text("{"))),
        ("oid", T::Int64, Cell::Int(4_000_000_000), Some(Cell::Int(-5_000_000_000))),
    ];
    db.run(
        "CREATE TYPE mood AS ENUM ('ok'); CREATE TYPE pair AS (a int, b text); \
         CREATE DOMAIN small AS int CHECK (VALUE < 10)",
    );
    for (n, (column, ty, good, bad)) in (0..).zip(cases) {
        for mode in [WriteMode::Append, WriteMode::Merge, WriteMode::Replace] {
            db.run(&format!(
                "DROP TABLE IF EXISTS x; CREATE TABLE x (id int8 PRIMARY KEY, v {column}); \
                 INSERT INTO x (id) VALUES (0)"
            ));
            let table = TableDef::new("x", &[("id", T::Int64), ("v", ty.clone())], &["id"]);
            let config = db.settings();
            let load = |id, v: &Cell| {
                let rows = [vec![Cell::Int(id), v.clone()], vec![Cell::Int(id + 1), Cell::Null]];
                put(&config, &table, &[&rows], mode, &format!("{n}-{mode:?}-{id}"))
            };
            load(1, &good).unwrap_or_else(|e| panic!("{column} {mode:?}: {e}"));
            let stored = db.value("SELECT v::text FROM x WHERE id = 1");
            assert!(stored.is_some(), "{column} {mode:?}");
            let Some(bad) = &bad else { continue };
            let e = load(3, bad).expect_err(&format!("{column} {mode:?} took {bad:?}"));
            let odd = column == "jsonb"; // malformed JSON never gets as far as the target
            assert!(e.class == ErrorClass::BadData || odd, "{column} {mode:?}: {e}");
            let misleading = e.message.contains("for type integer") || e.message.contains('\u{1}');
            // Of an array, it is an element that really is no integer.
            assert!(!misleading || column == "int[]", "{column} {mode:?}: {e}");
            assert_eq!(db.value("SELECT v::text FROM x WHERE id = 1"), stored, "{column} {mode:?}");
        }
    }
}

#[test]
fn everything_read_from_postgres_can_be_written_back() {
    let (from, to) = (Database::new(), Database::new());
    let types = "a int[], b text[], c int4range, d interval, e inet, f jsonb, g bit(3), h money, \
                 i numeric, j timestamptz, k oid, l tsvector, m point[], n bytea[], o timestamp[]";
    from.run(&format!(
        "CREATE TABLE every (id int PRIMARY KEY, {types}); \
         INSERT INTO every SELECT i, ARRAY[i, NULL], '{{\"a,\\\"b\",NULL,\"\"}}', int4range(i, i+5), \
             make_interval(days => i, secs => i / 7.0), '10.0.0.1/8', '{{\"a\": 1.50}}', B'101', \
             i::numeric::money, i / 7.0, '2024-01-01'::timestamptz + make_interval(secs => i), i, \
             'fat cat', ARRAY[point(i, 0.1)], ARRAY['\\x00ff'::bytea], ARRAY['2024-01-01'::timestamp] \
             FROM generate_series(1, 3000) i; \
         INSERT INTO every (id) VALUES (0)"
    ));
    to.run(&format!("CREATE TABLE every (id int PRIMARY KEY, {types})"));
    let contents = "SELECT md5(string_agg(e::text, '|' ORDER BY id)) FROM every e";
    for mode in [WriteMode::Replace, WriteMode::Merge] {
        copy(&from, &to, &["every"], mode, &format!("{mode:?}")).unwrap();
        assert_eq!(from.value(contents), to.value(contents), "{mode:?}");
    }
}

#[test]
fn columns_that_postgres_fills_in_may_be_left_out_or_given() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text, \
         at timestamptz NOT NULL DEFAULT now(), twice text GENERATED ALWAYS AS (v || v) STORED)",
    );
    let (table, rows) = numbers("t", 5..8);
    for (mode, run) in [(WriteMode::Merge, "1"), (WriteMode::Merge, "2"), (WriteMode::Replace, "3")]
    {
        put(&db.settings(), &table, &[&rows], mode, run).unwrap();
        let sum = db.value("SELECT sum(id) || max(twice) || count(at) FROM t").unwrap();
        assert_eq!(sum, "18v7v73");
    }
    let (_, more) = numbers("t", 8..9);
    put(&db.settings(), &table, &[&more], WriteMode::Append, "4").unwrap();
    assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "4");
}

#[test]
fn partitioned_targets_take_every_mode() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int8 PRIMARY KEY, v text) PARTITION BY RANGE (id); \
         CREATE TABLE t1 PARTITION OF t FOR VALUES FROM (0) TO (50); \
         CREATE TABLE t2 PARTITION OF t FOR VALUES FROM (50) TO (1000)",
    );
    let (table, rows) = numbers("t", 0..100);
    put(&db.settings(), &table, &[&rows], WriteMode::Replace, "1").unwrap();
    let (_, more) = numbers("t", 90..110);
    put(&db.settings(), &table, &[&more], WriteMode::Merge, "2").unwrap();
    let (_, more) = numbers("t", 110..120);
    put(&db.settings(), &table, &[&more], WriteMode::Append, "3").unwrap();
    assert_eq!(
        db.value("SELECT count(*) || ' ' || (SELECT count(*) FROM t1) FROM t").unwrap(),
        "120 50"
    );
}

#[test]
fn a_view_is_refused_and_missing_schemas_are_made() {
    let db = Database::new();
    db.run("CREATE VIEW t AS SELECT 1 AS id");
    let (table, rows) = numbers("t", 0..1);
    let e = put(&db.settings(), &table, &[&rows], WriteMode::Append, "1").unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
    let (table, rows) = numbers("new one.t", 0..5);
    put(&db.settings(), &table, &[&rows], WriteMode::Append, "1").unwrap();
    assert_eq!(db.value("SELECT count(*)::text FROM \"new one\".t").unwrap(), "5");
}

#[test]
fn staging_is_unlogged_where_a_crash_does_not_need_it() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int8 PRIMARY KEY, v text); INSERT INTO t VALUES (1000, '')");
    let (table, rows) = numbers("t", 0..10);
    let staged =
        "SELECT relpersistence::text FROM pg_class WHERE relname LIKE '\\_elver\\_stage%' \
                  AND relkind = 'r'";
    for (mode, expected) in [
        (WriteMode::Merge, Some("u")),
        (WriteMode::Replace, Some("p")), // it may become the table itself
        (WriteMode::Append, None),       // straight into the target
    ] {
        let sink = connector(Role::Sink, &db.settings());
        lock(&sink, &[stream("t")], &format!("{mode:?}")).unwrap();
        stage(&sink, &table, &[&rows], mode, vec![]).unwrap();
        assert_eq!(db.value(staged).as_deref(), expected, "{mode:?}");
        assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "1");
    }
}

/// A server that a test may crash: every connection to it ends, and unlogged tables are emptied.
fn crash(url: &str) {
    let client = || postgres::Client::connect(url, postgres::NoTls);
    // The shell's parent is the server process of this connection, and losing one restarts all.
    let kill = "COPY (SELECT) TO PROGRAM 'kill -9 $PPID'";
    assert!(client().unwrap().batch_execute(kill).is_err());
    let up = |_: &i32| client().is_ok_and(|mut c| c.batch_execute("SELECT 1").is_ok());
    assert!((0..600).any(|i| {
        std::thread::sleep(Duration::from_millis(50));
        up(&i)
    }));
}

/// Like a pooler that hides from its client that the server restarted. Only for logins without a
/// password.
fn hide_restarts(address: String) -> u16 {
    fn login(address: &str, startup: &[u8]) -> Option<TcpStream> {
        let mut server = TcpStream::connect(address).ok()?;
        server.write_all(startup).ok()?;
        Some(server)
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let (mut client, address) = (client.unwrap(), address.clone());
            std::thread::spawn(move || -> Option<()> {
                let mut startup = vec![0; 4];
                client.read_exact(&mut startup).ok()?;
                let length = u32::from_be_bytes(startup[..].try_into().unwrap()) as usize;
                startup.resize(length, 0);
                client.read_exact(&mut startup[4..]).ok()?;
                let mut server = login(&address, &startup)?;
                client.set_nonblocking(true).unwrap();
                let mut buffer = vec![0; 1 << 16];
                loop {
                    server.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
                    match server.read(&mut buffer) {
                        Ok(n) if n > 0 => {
                            client.set_nonblocking(false).unwrap();
                            client.write_all(&buffer[..n]).ok()?;
                            client.set_nonblocking(true).unwrap();
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                        _ => {
                            // The server died. Log in again, and keep its greeting.
                            server = loop {
                                std::thread::sleep(Duration::from_millis(50));
                                let Some(mut s) = login(&address, &startup) else { continue };
                                s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                                let mut greeting = vec![];
                                while !greeting.ends_with(b"Z\0\0\0\x05I") {
                                    match s.read(&mut buffer) {
                                        Ok(n) if n > 0 => greeting.extend(&buffer[..n]),
                                        _ => break,
                                    }
                                }
                                if greeting.ends_with(b"Z\0\0\0\x05I") {
                                    break s;
                                }
                            };
                        }
                    }
                    match client.read(&mut buffer) {
                        Ok(0) => return None,
                        Ok(n) => drop(server.write_all(&buffer[..n])),
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                        Err(_) => return None,
                    }
                }
            });
        }
    });
    port
}

/// Rows were staged, and then the server crashed. Nothing that was counted before may be trusted.
#[test]
fn a_server_crash_between_staging_and_commit_is_noticed() {
    let Ok(server) = std::env::var("ELVER_TEST_POSTGRES_CRASH") else {
        println!("skipped: ELVER_TEST_POSTGRES_CRASH names no server that may crash");
        return;
    };
    let url = format!("{server}/postgres");
    let run = |sql: &str| {
        let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        client.batch_execute(sql).unwrap();
    };
    let count = || -> i64 {
        let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        client.query_one("SELECT count(*) FROM t", &[]).unwrap().get(0)
    };
    let address = server.rsplit(['@', '/']).next().unwrap().to_string();
    let hidden = json!({ "url": url, "host": "127.0.0.1", "port": hide_restarts(address), "sslmode": "disable" });
    let (table, rows) = numbers("t", 0..100);
    // Of this type rows are staged in an unlogged table, and moved. An empty table of the usual
    // types is replaced by the staging table.
    for (config, ty) in [
        (json!({ "url": url }), "varchar(100)"),
        (json!({ "url": url }), "text"),
        (hidden.clone(), "varchar(100)"),
        (hidden, "text"),
    ] {
        run(&format!("DROP TABLE IF EXISTS t, _etl_commits; CREATE TABLE t (id int8, v {ty})"));
        let sink = connector(Role::Sink, &config);
        lock(&sink, &[stream("t")], "r").unwrap();
        stage(&sink, &table, &[&rows], WriteMode::Append, vec![]).unwrap();
        crash(&url);
        let e = commit(&sink, 100).unwrap_err();
        assert_ne!(e.class, ErrorClass::CommitUnknown, "{e}");
        assert_eq!(count(), 0, "{e}");
        // The same process goes on with a new connection, and the old numbers must be gone.
        lock(&sink, &[stream("t")], "r").unwrap();
        assert!(lookup(&sink, "r", 0).unwrap().is_none());
        let load = StreamLoad {
            schema: table.schema.clone(),
            mode: WriteMode::Append,
            key: vec![],
            changes: false,
            alter: vec![],
            dedup_cursor: None,
            errors: false,
            chunks: false,
        };
        sink.call(Request::Prepare { streams: vec![load] }).unwrap();
        let e = commit(&sink, 100).unwrap_err();
        assert!(e.message.contains("refusing to commit"), "{e}");
        assert_eq!(count(), 0);
        drop(sink);
        put(&config, &table, &[&rows], WriteMode::Append, "r2").unwrap();
        assert_eq!(count(), 100);
    }
}

/// The server took the rows of a lane, but its answer was lost, so the lane is tried again. (The
/// SDK takes every partition only once, so this one has another number.)
#[test]
fn a_lane_that_was_repeated_never_counts_twice() {
    for (ty, mode) in [
        ("text", WriteMode::Append),
        ("varchar(100)", WriteMode::Append),
        ("text", WriteMode::Replace),
    ] {
        let db = Database::new();
        db.run(&format!("CREATE TABLE t (id int8, v {ty})"));
        let proxy = Proxy::start(Cut::AfterCopy);
        let config = json!({ "url": db.url(), "host": "127.0.0.1", "port": proxy.port, "sslmode": "disable" });
        let (table, rows) = numbers("t", 0..100);
        let sink = connector(Role::Sink, &config);
        lock(&sink, &[stream("t")], "r").unwrap();
        proxy.cut.store(true, Relaxed);
        stage(&sink, &table, &[&rows], mode, vec![]).unwrap_err();
        proxy.cut.store(false, Relaxed);
        write_lanes(&sink, &table, &[&rows], 1).unwrap();
        let e = commit(&sink, 100).unwrap_err();
        assert!(e.message.contains("refusing to commit"), "{e}");
        assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "0");
    }
}

#[test]
fn a_wrong_number_of_rows_is_refused() {
    for (ty, mode) in [
        ("text", WriteMode::Append),
        ("varchar(100)", WriteMode::Append),
        ("text", WriteMode::Replace),
        ("varchar(100)", WriteMode::Replace),
        ("text", WriteMode::Merge),
    ] {
        for claimed in [199, 201] {
            let db = Database::new();
            db.run(&format!(
                "CREATE TABLE t (id int8, v {ty}); INSERT INTO t SELECT -1 WHERE 'text' <> '{ty}'"
            ));
            let before = db.value("SELECT count(*)::text FROM t");
            let (table, rows) = numbers("t", 0..200);
            let sink = connector(Role::Sink, &db.settings());
            lock(&sink, &[stream("t")], "r").unwrap();
            stage(&sink, &table, &[&rows[..50], &rows[50..]], mode, vec![]).unwrap();
            let e = commit(&sink, claimed).unwrap_err();
            assert!(e.message.contains("refusing to commit"), "{e}");
            assert_eq!(db.value("SELECT count(*)::text FROM t"), before);
        }
    }
}

/// Someone emptied the staging table before its rows were moved. A trigger may do the same to the
/// rows on their way, and that is its good right.
#[test]
fn rows_that_vanish_from_staging_are_missed_but_not_those_a_trigger_drops() {
    for tampered in [true, false] {
        let db = Database::new();
        db.run(
            "CREATE TABLE t (id int8, v varchar(100)); \
             CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS \
             'BEGIN IF new.id < 30 THEN RETURN NULL; END IF; RETURN new; END'; \
             CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
        );
        let (table, rows) = numbers("t", 0..100);
        let sink = connector(Role::Sink, &db.settings());
        lock(&sink, &[stream("t")], "r").unwrap();
        stage(&sink, &table, &[&rows], WriteMode::Append, vec![]).unwrap();
        if tampered {
            let name = "SELECT relname::text FROM pg_class WHERE relname LIKE '\\_elver\\_stage%'";
            db.run(&format!("DELETE FROM {} WHERE id = 50", db.value(name).unwrap()));
            let e = commit(&sink, 100).unwrap_err();
            assert!(e.message.contains("100 rows were staged, 99 are there"), "{e}");
        } else {
            commit(&sink, 100).unwrap();
            assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "70");
        }
    }
}

/// Passes bytes on, until told to cut the connection right after it passed on a `COMMIT`, which it
/// can also hold back from the server or answer never.
struct Proxy {
    port: u16,
    cut: Arc<AtomicBool>,
}

#[derive(Clone, Copy)]
enum Cut {
    BeforeTheServerSeesIt,
    AfterTheServerSeesIt,
    /// Not at a `COMMIT`, but when the server says that it took the rows of a `COPY`.
    AfterCopy,
}

impl Proxy {
    fn start(kind: Cut) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let cut = Arc::new(AtomicBool::new(false));
        let armed = cut.clone();
        let address = address();
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let client = client.unwrap();
                let server = TcpStream::connect(&address).unwrap();
                let (mut c, mut s) = (client.try_clone().unwrap(), server.try_clone().unwrap());
                let cut = armed.clone();
                std::thread::spawn(move || {
                    let mut buffer = [0; 65536];
                    while let Ok(n) = s.read(&mut buffer) {
                        let copied = buffer[..n].windows(5).any(|w| w == b"COPY ");
                        let lose = copied && matches!(kind, Cut::AfterCopy) && cut.load(Relaxed);
                        if n == 0 || lose || c.write_all(&buffer[..n]).is_err() {
                            break;
                        }
                    }
                    let _ = c.shutdown(std::net::Shutdown::Both);
                });
                let armed = armed.clone();
                std::thread::spawn(move || pump(client, server, &armed, kind));
            }
        });
        Self { port, cut }
    }
}

fn pump(mut client: TcpStream, mut server: TcpStream, armed: &AtomicBool, kind: Cut) {
    let mut buffer = [0; 65536];
    while let Ok(n) = client.read(&mut buffer) {
        let commit = buffer[..n].windows(7).any(|w| w == b"COMMIT\0");
        if commit && armed.load(Relaxed) && !matches!(kind, Cut::AfterCopy) {
            if let Cut::AfterTheServerSeesIt = kind {
                let _ = server.write_all(&buffer[..n]);
            }
            // The client learns at once; the server only once it is done.
            let _ = client.shutdown(std::net::Shutdown::Both);
            std::thread::sleep(Duration::from_millis(500));
            break;
        }
        if n == 0 || server.write_all(&buffer[..n]).is_err() {
            break;
        }
    }
    let _ = server.shutdown(std::net::Shutdown::Both);
}

/// The connection breaks during `COMMIT`. The sink must say that it does not know, and a lookup
/// afterwards must know, even if the server is still at it.
#[test]
fn a_commit_that_gets_no_answer_can_be_looked_up() {
    for (kind, slow) in [
        (Cut::BeforeTheServerSeesIt, false),
        (Cut::AfterTheServerSeesIt, false),
        (Cut::AfterTheServerSeesIt, true),
    ] {
        let db = Database::new();
        db.run("CREATE TABLE t (id int8 PRIMARY KEY, v text)");
        if slow {
            // Runs within COMMIT, long after the client has gone.
            db.run(
                "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS \
                 'BEGIN PERFORM pg_sleep(2); RETURN NULL; END'; \
                 CREATE CONSTRAINT TRIGGER g AFTER INSERT ON t DEFERRABLE INITIALLY DEFERRED \
                 FOR EACH ROW WHEN (new.id = 0) EXECUTE FUNCTION f()",
            );
        }
        let proxy = Proxy::start(kind);
        let config = json!({ "url": db.url(), "host": "127.0.0.1", "port": proxy.port, "sslmode": "disable" });
        let (table, rows) = numbers("t", 0..100);
        let streams = [stream("t")];
        let sink = connector(Role::Sink, &config);
        lock(&sink, &streams, "r").unwrap();
        stage(&sink, &table, &[&rows], WriteMode::Merge, vec![]).unwrap();
        proxy.cut.store(true, Relaxed);
        let e = commit(&sink, 100).unwrap_err();
        assert_eq!(e.class, ErrorClass::CommitUnknown, "{e}");
        drop(sink);

        // As the runner does: take the lock, then look.
        let deadline = Instant::now() + Duration::from_secs(20);
        let sink = connector(Role::Sink, &db.settings());
        while let Err(e) = lock(&sink, &streams, "r") {
            assert!(e.class == ErrorClass::Transient && Instant::now() < deadline, "{e}");
        }
        let found = lookup(&sink, "r", 0).unwrap().is_some();
        let rows = db.value("SELECT count(*)::text FROM t").unwrap();
        assert_eq!(found, rows == "100", "{rows} rows");
        assert!(found || rows == "0");
        if let Cut::BeforeTheServerSeesIt = kind {
            assert!(!found);
        }
        std::thread::sleep(Duration::from_millis(if slow { 2500 } else { 0 }));
        assert_eq!(
            db.value("SELECT count(*)::text FROM t").unwrap(),
            rows,
            "changed after the lookup"
        );
    }
}

/// The server ends the connection itself.
#[test]
fn a_connection_ended_by_the_server_loses_nothing_and_doubles_nothing() {
    let db = Database::new();
    let (table, rows) = numbers("t", 0..2000);
    let mut unknown = 0;
    for round in 0..30 {
        let sink = connector(Role::Sink, &db.settings());
        let run = format!("r{round}");
        lock(&sink, &[stream("t")], &run).unwrap();
        stage(&sink, &table, &[&rows], WriteMode::Append, vec![]).unwrap();
        let before: u64 = db
            .value("SELECT coalesce((SELECT sum(rows) FROM _etl_commits), 0)::text")
            .unwrap()
            .parse()
            .unwrap();
        let done = std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut client = db.client();
                std::thread::sleep(Duration::from_micros(300 * round));
                let _ = client.execute(
                    "SELECT pg_terminate_backend(l.pid) FROM pg_locks l WHERE locktype = 'advisory' \
                     AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
                    &[],
                );
            });
            commit(&sink, 2000)
        });
        drop(sink);
        let sink = connector(Role::Sink, &db.settings());
        while lock(&sink, &[stream("t")], &run).is_err() {}
        let found = lookup(&sink, &run, 0).unwrap().is_some();
        match done {
            Ok(_) => assert!(found),
            Err(e) if e.class == ErrorClass::CommitUnknown => unknown += 1,
            Err(e) => assert!(!found, "said it failed, but it did not: {e}"),
        }
        let exists = db.value("SELECT to_regclass('t')::text").is_some();
        let count =
            if exists { db.value("SELECT count(*)::text FROM t").unwrap() } else { "0".into() };
        assert_eq!(count, (before + if found { 2000 } else { 0 }).to_string());
    }
    println!("{unknown} of 30 commits were cut off in the middle");
}

fn outside(check: impl Fn(&Outside)) {
    let (db, lanes) = (Database::new(), Lanes::new());
    let config = db.settings();
    check(&Outside {
        sink: &|| connector(Role::Sink, &config),
        run: &|sql| db.client().batch_execute(sql).is_ok(),
        number: &|sql| {
            let text = sql.replace("count(*)", "count(*)::text");
            db.value(&text).unwrap().parse().unwrap()
        },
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
    // Which of the two names comes first must not matter: targets are locked in order of name.
    for errors in ["a_errors", "z_errors"] {
        db.run(
            "DROP TABLE IF EXISTS t; CREATE TABLE t (id int8, v text); INSERT INTO t VALUES (0)",
        );
        let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &[]);
        let rows = [vec![Cell::Int(1), Cell::text("new")]];
        let both = Both {
            table: &table,
            mode: WriteMode::Append,
            rows: &rows,
            errors,
            errors_mode: WriteMode::Append,
            bad: &["a"],
        };
        let sink = connector(Role::Sink, &db.settings());
        let commit = both.stage(&sink, lanes.path(), errors).unwrap();
        let writing = "SELECT count(*)::text FROM pg_locks \
                       WHERE relation = 't'::regclass AND mode = 'RowExclusiveLock'";
        assert_eq!(db.value(writing).unwrap(), "1", "{errors}: not written directly");
        assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "1");
        sink.call(Request::Commit(commit)).unwrap();
        assert_eq!(db.value("SELECT count(*)::text FROM t").unwrap(), "2");
        assert_eq!(db.value(&format!("SELECT count(*)::text FROM {errors}")).unwrap(), "1");
    }
}

#[test]
fn a_refused_row_is_not_shown() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int8 PRIMARY KEY, v text); INSERT INTO t VALUES (70707, 'old')");
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let row = vec![Cell::Int(70707), Cell::text("new")];
    let e = put(&db.settings(), &table, &[&[row]], WriteMode::Append, "1").unwrap_err();
    assert!(e.message.contains("Key (id) already exists"), "{e}");
    assert!(!e.message.contains("70707"), "{e}");
}

/// `json_type` of the tables that have one of their own, however they are written.
#[test]
fn each_table_can_have_its_own_json_type() {
    let db = Database::new();
    let own = [("s.b", json!({ "json_type": "jsonb", "lock_timeout": 5 }))];
    let json = |name| TableDef::new(name, &[("id", T::Int64), ("j", T::Json)], &["id"]);
    let kind = |table: &str, column: &str| {
        let sql = "SELECT format_type(atttypid, NULL) FROM pg_attribute WHERE attrelid";
        db.value(&format!("{sql} = 's.{table}'::regclass AND attname = '{column}'")).unwrap()
    };
    let rows = [vec![Cell::Int(1), Cell::text("{\"a\": 1}")]];
    for (run, mode) in [(0, WriteMode::Replace), (1, WriteMode::Merge), (2, WriteMode::Append)] {
        for name in ["a", "b"] {
            let sink = connector_for(Role::Sink, &db.settings(), &own).unwrap();
            let status = lock(&sink, &[stream(&format!("s.{name}"))], &run.to_string()).unwrap();
            let mut table = json(name);
            // The last one adds a column.
            let mut rows = rows.to_vec();
            if run == 2 {
                table.schema.fields.push(Field::new("more", T::Json, true));
                rows[0].push(Cell::text("[]"));
            }
            let now = status[0].schema.as_ref();
            let alter = now.map(|now| table.schema.changes_for(now).unwrap()).unwrap_or_default();
            if mode != WriteMode::Merge {
                table.key.clear();
            }
            stage(&sink, &table, &[&rows], mode, alter).unwrap();
            commit(&sink, 1).unwrap();
        }
        assert_eq!((kind("a", "j"), kind("b", "j")), ("json".into(), "jsonb".into()), "{mode:?}");
    }
    assert_eq!((kind("a", "more"), kind("b", "more")), ("json".into(), "jsonb".into()));
    assert_eq!(db.value("SELECT count(*)::text FROM s.b").unwrap(), "2");
}
