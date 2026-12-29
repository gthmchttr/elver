//! Following changes: what the server tells, and all that it does not.

mod support;

use elver_sdk::protocol::*;
use elver_testkit::data::{Cell, Row};
use elver_testkit::driver::{self, discover};
use elver_testkit::Load;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use support::*;

/// A database with a table `t` that has these columns, and changes that are tracked.
fn tracked(columns: &str) -> Database {
    let db = Database::new();
    db.run(&format!("CREATE TABLE t ({columns});\nALTER TABLE t ENABLE CHANGE_TRACKING"));
    db
}

struct Read {
    changes: bool,
    rows: Vec<Row>,
    end: ReadEnd,
}

fn resume(db: &Database, position: &Option<Value>, max_rows: Option<u64>) -> Result<Read> {
    let source = connector(Role::Source, &db.settings());
    let mode = ReadMode::Resume { position: position.clone(), max_rows };
    open(&source, &["t"], None, mode)?;
    let plan = plan(&source, 0, spec(3))?;
    let (rows, _) = read(&source, 0, &plan)?;
    Ok(Read { changes: plan.changes, rows, end: finish(&source)? })
}

fn start(db: &Database) -> Option<Value> {
    let first = resume(db, &None, None).unwrap();
    assert!(first.changes && !first.end.more);
    first.end.position
}

fn lost(db: &Database, position: &Option<Value>, words: &str) {
    let e = resume(db, position, None).map(|r| r.rows).expect_err(words);
    assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
    assert!(e.message.contains(words), "{e}");
}

#[test]
fn what_is_missing_is_said_with_the_commands() {
    let db = Database::plain();
    db.run("CREATE TABLE t (id int);\nCREATE VIEW v AS SELECT 1 AS x");
    let source = connector(Role::Source, &db.settings());
    let refused = |name: &str| {
        let found = discover(&source).unwrap();
        let stream = found.into_iter().find(|s| s.id.name == name).unwrap();
        if let Some(why) = &stream.resume.refused {
            let mode = ReadMode::Resume { position: None, max_rows: None };
            let e = open(&source, &[name], None, mode).unwrap_err();
            assert_eq!((e.class, &e.message), (ErrorClass::Config, why));
        }
        (stream.resume.refused.unwrap_or_default(), stream.resume.note.unwrap_or_default())
    };
    assert!(refused("v").0.contains("it is a view"));
    assert!(refused("t").0.contains("ALTER TABLE \"dbo\".\"t\" ADD PRIMARY KEY"));
    db.run("DROP TABLE t;\nCREATE TABLE t (id int PRIMARY KEY)");
    let (why, _) = refused("t");
    for command in [
        format!(
            "ALTER DATABASE \"{}\" SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, \
             AUTO_CLEANUP = ON)",
            db.name
        ),
        "ALTER TABLE \"dbo\".\"t\" ENABLE CHANGE_TRACKING".into(),
        format!("ALTER DATABASE \"{}\" SET ALLOW_SNAPSHOT_ISOLATION ON", db.name),
    ] {
        assert!(why.contains(&command), "{why}");
        // It works as it is written.
        db.run(&format!("SET QUOTED_IDENTIFIER ON; {command}"));
    }
    let (why, note) = refused("t");
    assert_eq!(why, "");
    assert!(note.contains("7 days"), "{note}");

    let none = json!({"url": db.url(), "consistency": "none"});
    let e = open(
        &connector(Role::Source, &none),
        &["t"],
        None,
        ReadMode::Resume { position: None, max_rows: None },
    );
    assert!(e.unwrap_err().message.contains("consistent view"));
    let filter = json!({"url": db.url(), "where": "id = 1"});
    let e = open(
        &connector(Role::Source, &filter),
        &["t"],
        None,
        ReadMode::Resume { position: None, max_rows: None },
    );
    assert!(e.unwrap_err().message.contains("`where`"));

    // Somebody who may read the table, but not its changes.
    let user = format!("{}_r", db.name);
    connect("master")
        .run(&format!("CREATE LOGIN {user} WITH PASSWORD = 'Secret!123', CHECK_POLICY = OFF"));
    db.run(&format!("CREATE USER {user};\nGRANT SELECT ON t TO {user}"));
    let config = json!({"url": db.url(), "user": user, "password": "Secret!123"});
    let reader = connector(Role::Source, &config);
    let of = |s: Vec<StreamInfo>| s.into_iter().find(|s| s.id.name == "t").unwrap().resume;
    let why = of(discover(&reader).unwrap()).refused.unwrap();
    let grant = format!("GRANT VIEW CHANGE TRACKING ON \"dbo\".\"t\" TO \"{user}\"");
    assert!(why.contains(&grant), "{why}");
    db.run(&format!("SET QUOTED_IDENTIFIER ON; {grant}"));
    assert!(of(discover(&reader).unwrap()).refused.is_none());
    drop(reader);
    db.run(&format!("DROP USER {user}"));
    connect("master").run(&format!("DROP LOGIN {user}"));
}

fn deleted(key: Cell, others: usize, sequence: i64) -> Row {
    let nulls = std::iter::repeat_n(Cell::Null, others);
    std::iter::once(key).chain(nulls).chain([Cell::Bool(true), Cell::Int(sequence)]).collect()
}

#[test]
fn each_row_arrives_once_as_it_is_now() {
    let db = tracked("id int PRIMARY KEY, v nvarchar(9), big nvarchar(max)");
    db.run("INSERT INTO t VALUES (1, 'a', 'x'), (2, 'b', NULL), (3, 'c', NULL)");
    let first = resume(&db, &None, None).unwrap();
    let Cell::Int(copied) = first.rows[0][4] else { panic!() };
    db.run(
        "UPDATE t SET v = 'b1' WHERE id = 2;\nUPDATE t SET v = 'b2' WHERE id = 2;\n\
         DELETE FROM t WHERE id = 3;\nINSERT INTO t VALUES (4, 'd', 'y');\n\
         INSERT INTO t VALUES (5, 'e', NULL);\nDELETE FROM t WHERE id = 5",
    );
    let got = resume(&db, &first.end.position, None).unwrap();
    assert!(got.changes && !got.end.more);
    let mut rows = got.rows;
    rows.sort_by_key(|r| format!("{:?}", r[0]));
    let live = |id, v: &str, big: Cell, sequence| {
        vec![Cell::Int(id), Cell::text(v), big, Cell::Bool(false), Cell::Int(sequence)]
    };
    // Two for each transaction since the copy.
    let expected = [
        live(2, "b2", Cell::Null, copied + 4),
        deleted(Cell::Int(3), 2, copied + 6),
        live(4, "d", Cell::text("y"), copied + 8),
        deleted(Cell::Int(5), 2, copied + 12),
    ];
    assert_eq!(rows, expected);
    let next = got.end.position;
    let got = resume(&db, &next, None).unwrap();
    assert!(got.rows.is_empty() && got.changes);
    assert_eq!(got.end.position, next);
}

#[test]
fn a_limit_ends_between_two_transactions() {
    let db = tracked("id int PRIMARY KEY, v int");
    let mut position = start(&db);
    for i in 0..5 {
        db.run(&format!(
            "INSERT INTO t VALUES ({}, 0), ({}, 0), ({}, 0)",
            i * 3,
            i * 3 + 1,
            i * 3 + 2
        ));
    }
    let (mut sizes, mut more) = (vec![], true);
    while more {
        let got = resume(&db, &position, Some(4)).unwrap();
        sizes.push(got.rows.len());
        (position, more) = (got.end.position, got.end.more);
    }
    assert_eq!(sizes, [6, 6, 3]);
}

/// Loads the changes of `t` into `copy`, in another database, as a run of Elver does.
fn load(from: &Database, to: &Database, mode: WriteMode, run: &str) -> Result<u64> {
    let lanes = Lanes::new();
    let load = Load {
        source: &connector(Role::Source, &from.settings()),
        sink: &connector(Role::Sink, &to.settings()),
        streams: &[stream("t")],
        run_id: run,
        mode,
        resume: Some(None),
        partitions: 4,
        max_rejected: 0,
        lanes: lanes.path(),
    };
    load.run().map(|loaded| loaded.receipts[0].rows)
}

#[test]
fn a_history_goes_on_after_the_first_copy() {
    let (db, to) = (tracked("id int PRIMARY KEY, v nvarchar(9) NOT NULL"), Database::new());
    db.run("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    let history = "SELECT id, v, _elver_deleted FROM t ORDER BY id, _elver_seq";
    let newest = "SELECT id, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY id \
                  ORDER BY _elver_seq DESC) AS n FROM t) AS t WHERE n = 1 AND _elver_deleted = 0 \
                  ORDER BY id";
    assert_eq!(load(&db, &to, WriteMode::Append, "1").unwrap(), 3);
    db.run(
        "INSERT INTO t VALUES (4, 'd');\nUPDATE t SET v = 'b2' WHERE id = 2;\n\
         DELETE FROM t WHERE id = 3",
    );
    assert_eq!(load(&db, &to, WriteMode::Append, "2").unwrap(), 3);
    assert_eq!(load(&db, &to, WriteMode::Append, "3").unwrap(), 0);
    let row = |id: &str, v: Option<&str>, deleted: &str| {
        vec![Some(id.to_string()), v.map(String::from), Some(deleted.to_string())]
    };
    let mut expected = vec![
        row("1", Some("a"), "0"),
        row("2", Some("b"), "0"),
        row("2", Some("b2"), "0"),
        row("3", Some("c"), "0"),
        row("3", None, "1"),
        row("4", Some("d"), "0"),
    ];
    assert_eq!(to.rows(history), expected);
    assert_eq!(to.rows(newest), db.rows("SELECT id, v FROM t ORDER BY id"));

    // The position is lost, and the count begins again, below what the history has.
    db.run(&format!(
        "ALTER TABLE t DISABLE CHANGE_TRACKING;\n\
         ALTER DATABASE {0} SET CHANGE_TRACKING = OFF;\n\
         ALTER DATABASE {0} SET CHANGE_TRACKING = ON;\nALTER TABLE t ENABLE CHANGE_TRACKING;\n\
         UPDATE t SET v = 'a2' WHERE id = 1",
        db.name
    ));
    let e = load(&db, &to, WriteMode::Append, "4").unwrap_err();
    assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
    to.run("DELETE FROM _etl_commits");
    assert_eq!(load(&db, &to, WriteMode::Append, "5").unwrap(), 3);
    db.run("UPDATE t SET v = 'a3' WHERE id = 1");
    assert_eq!(load(&db, &to, WriteMode::Append, "6").unwrap(), 1);
    expected.insert(1, row("1", Some("a2"), "0"));
    expected.insert(2, row("1", Some("a3"), "0"));
    assert_eq!(to.rows(&format!("{history} OFFSET 0 ROWS FETCH NEXT 3 ROWS ONLY")), expected[..3]);
    assert_eq!(to.rows(newest), db.rows("SELECT id, v FROM t ORDER BY id"));
}

#[test]
fn a_merge_goes_on_after_the_first_copy() {
    for exists in [false, true] {
        let columns = "id int PRIMARY KEY, v nvarchar(9)";
        let (db, to) = (tracked(columns), Database::new());
        db.run("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        if exists {
            to.run(&format!("CREATE TABLE t ({columns});\nINSERT INTO t VALUES (2, 'old')"));
        }
        for (run, change) in [
            ("1", ""),
            ("2", "INSERT INTO t VALUES (4, 'd')"),
            ("3", "UPDATE t SET v = 'b2' WHERE id = 2;\nDELETE FROM t WHERE id = 3"),
            ("4", ""),
        ] {
            db.run(change);
            load(&db, &to, WriteMode::Merge, run).unwrap();
            let rows = "SELECT * FROM t ORDER BY id";
            assert_eq!(to.rows(rows), db.rows(rows), "run {run}, exists: {exists}");
        }
    }
}

#[test]
fn the_first_copy_is_made_of_changes() {
    let db = tracked("id int PRIMARY KEY, v nvarchar(9), w int");
    db.run(
        "INSERT INTO t SELECT n, N'x', n FROM (SELECT TOP (150000) ROW_NUMBER() OVER \
         (ORDER BY (SELECT 1)) AS n FROM sys.all_columns AS a, sys.all_columns AS b) AS n;\n\
         UPDATE t SET v = CAST(0x00D8 AS nvarchar(9)) WHERE id = 7",
    );
    let source = connector(Role::Source, &db.settings());
    let first = ReadMode::Resume { position: None, max_rows: None };
    open(&source, &["t"], None, first.clone()).unwrap();
    let columns = Some(vec!["v".to_string(), "id".into()]);
    let wanted = ReadSpec { columns, max_rejected: 1, ..spec(4) };
    let plan = plan(&source, 0, wanted).unwrap();
    assert!(plan.changes && plan.partitions.len() > 1);
    let (rows, rejected) = read(&source, 0, &plan).unwrap();
    assert_eq!((rows.len(), rejected.count), (149_999, 1));
    let number = rows[0][3].clone();
    let mut ids = BTreeSet::new();
    for row in &rows {
        assert_eq!(row[2..], [Cell::Bool(false), number.clone()]);
        ids.insert(format!("{:?}", row[1]));
    }
    assert_eq!(ids.len(), rows.len());

    open(&source, &["t"], None, first).unwrap();
    let e = driver::plan(&source, 0, ReadSpec { columns: Some(vec!["v".into()]), ..spec(1) });
    let e = e.unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("\"id\""), "{e}");
    let window = Window { cursor: "id".into(), lower: None, upper: None, include_nulls: false };
    let e = driver::plan(&source, 0, ReadSpec { window: Some(window), ..spec(1) }).unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("window"), "{e}");
}

/// For the server, these are the same key.
#[test]
fn a_key_that_is_only_written_differently() {
    let db = tracked("k nvarchar(9) NOT NULL PRIMARY KEY, v int");
    db.run("INSERT INTO t VALUES ('a', 1), ('b', 1), ('c', 1)");
    let mut state = resume(&db, &None, None).unwrap();
    let mut rows: BTreeMap<String, Cell> = BTreeMap::new();
    let name = |c: &Cell| format!("{c:?}");
    rows.extend(state.rows.iter().map(|r| (name(&r[0]), r[1].clone())));
    let mut follow = |rows: &mut BTreeMap<String, Cell>| {
        state = resume(&db, &state.end.position, None).unwrap();
        state.rows.sort_by_key(|r| if let Cell::Int(n) = r[3] { n } else { panic!() });
        for row in &state.rows {
            match &row[2] {
                Cell::Bool(true) => rows.remove(&name(&row[0])),
                _ => rows.insert(name(&row[0]), row[1].clone()),
            };
        }
        let now = db.rows("SELECT k, v FROM t").into_iter();
        let now: Vec<_> = now
            .map(|r| (name(&Cell::text(r[0].clone().unwrap())), r[1].clone().unwrap()))
            .collect();
        let have: Vec<_> = rows.iter().map(|(k, v)| (k.clone(), name(v))).collect();
        let mut now: Vec<_> = now.into_iter().collect();
        now.sort();
        assert_eq!(have, now);
    };
    for change in [
        "UPDATE t SET k = 'A', v = 2 WHERE k = 'a'",
        "UPDATE t SET k = 'A ', v = 3 WHERE k = 'a'",
        "UPDATE t SET v = 4 WHERE k = 'a'",
        "UPDATE t SET k = 'B' WHERE k = 'b';\nUPDATE t SET k = 'b ' WHERE k = 'b'",
        "DELETE FROM t WHERE k = 'a'",
        "INSERT INTO t VALUES ('a', 5);\nDELETE FROM t WHERE k = 'c';\nINSERT INTO t VALUES ('C', 6)",
        "UPDATE t SET k = 'x' WHERE k = 'C'",
    ] {
        db.run(change);
        follow(&mut rows);
    }
}

/// A read that ends between two changes of such a key only shows the second one afterwards, which
/// names the row as it was called then.
#[test]
fn a_key_that_is_written_differently_and_changes_again() {
    for last in ["DELETE FROM t WHERE k = 'a'", "UPDATE t SET v = 3 WHERE k = 'a'"] {
        let db = tracked("k nvarchar(9) NOT NULL PRIMARY KEY, v int");
        db.run("INSERT INTO t VALUES ('a', 1), ('b', 1)");
        let mut position = start(&db);
        let change = "UPDATE t SET k = 'A' WHERE k = 'a';\nUPDATE t SET v = 2 WHERE k = 'b'";
        db.run(&format!("{change};\n{last}"));
        let mut rows = BTreeSet::from(["a".to_string(), "b".into()]);
        for more in [true, false] {
            let mut got = resume(&db, &position, Some(1)).unwrap();
            assert_eq!(got.end.more, more);
            got.rows.sort_by_key(|r| if let Cell::Int(n) = r[3] { n } else { panic!() });
            for row in &got.rows {
                let Cell::Text(key) = &row[0] else { panic!("{row:?}") };
                match &row[2] {
                    Cell::Bool(true) => rows.remove(key),
                    _ => rows.insert(key.clone()),
                };
            }
            position = got.end.position;
        }
        let now = db.rows("SELECT k FROM t").into_iter().map(|r| r[0].clone().unwrap());
        assert_eq!(rows, now.collect());
    }
}

/// The server plans other ways to put many changes together.
#[test]
fn many_keys_that_are_written_differently_and_change_again() {
    let db = tracked("k varchar(20) NOT NULL PRIMARY KEY, v int");
    let rows = "SELECT TOP (50000) CONCAT('k', ROW_NUMBER() OVER (ORDER BY (SELECT 1))), 1 \
                FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b";
    db.run(&format!("INSERT INTO t {rows}"));
    let position = start(&db);
    db.run(
        "UPDATE t SET k = UPPER(k);\nINSERT INTO t VALUES ('z', 1);\n\
         UPDATE t SET v = 2 WHERE k <> 'z'",
    );
    let got = resume(&db, &position, Some(1)).unwrap();
    let old = |r: &&Row| {
        let Cell::Text(key) = &r[0] else { panic!("{r:?}") };
        r[2] == Cell::Bool(true) && key.starts_with('k')
    };
    assert!(got.end.more);
    assert_eq!((got.rows.len(), got.rows.iter().filter(old).count()), (50_001, 50_000));
    let got = resume(&db, &got.end.position, None).unwrap();
    assert_eq!((got.rows.len(), got.rows.iter().filter(old).count()), (50_000, 0));
}

#[test]
fn whatever_breaks_the_log_is_noticed() {
    let columns = "id int PRIMARY KEY, v int";
    let fill = "INSERT INTO t VALUES (1, 1), (2, 2)";

    // Emptied before anything else was counted, and after.
    for before in ["", ";\nUPDATE t SET v = 3 WHERE id = 1"] {
        for after in ["", ";\nINSERT INTO t VALUES (1, 9)"] {
            let db = Database::new();
            db.run(&format!("CREATE TABLE t ({columns});\n{fill}"));
            db.run("ALTER TABLE t ENABLE CHANGE_TRACKING");
            let position = start(&db);
            db.run(&format!("SELECT 1{before};\nTRUNCATE TABLE t{after}"));
            lost(&db, &position, "TRUNCATE");
            start(&db);
        }
    }

    let db = tracked(columns);
    db.run(fill);
    let position = start(&db);
    db.run(
        "ALTER TABLE t DISABLE CHANGE_TRACKING;\nUPDATE t SET v = 5;\n\
         ALTER TABLE t ENABLE CHANGE_TRACKING",
    );
    lost(&db, &position, "switched off");
    let position = start(&db);
    db.run("ALTER TABLE t DISABLE CHANGE_TRACKING");
    lost(&db, &position, "ENABLE CHANGE_TRACKING");
    db.run(&format!(
        "DROP TABLE t;\nCREATE TABLE t ({columns});\nALTER TABLE t ENABLE CHANGE_TRACKING"
    ));
    lost(&db, &position, "switched off");

    // Another database, although it looks the same.
    let other = tracked(columns);
    other.run(fill);
    start(&other);
    lost(&other, &start(&db), "not the one that was read before");

    lost(&db, &Some(json!({"lsn": "0/16B3748"})), "not one of this connector");
}

/// The server forgets in the background, at times that nobody can choose. Here the position is from
/// before the oldest change that it knows.
#[test]
fn changes_that_the_server_forgot() {
    let db = tracked("id int PRIMARY KEY, v int");
    db.run("INSERT INTO t VALUES (1, 1)");
    db.run("UPDATE t SET v = 2");
    db.run("ALTER TABLE t DISABLE CHANGE_TRACKING;\nALTER TABLE t ENABLE CHANGE_TRACKING");
    let mut position = start(&db);
    assert_eq!(position.as_ref().unwrap()["version"], 2);
    position.as_mut().unwrap()["version"] = 1.into();
    lost(&db, &position, "CHANGE_RETENTION");
}

#[test]
fn columns_that_change() {
    let db = tracked("id int PRIMARY KEY, v int NOT NULL, w nvarchar(5), x decimal(5,2)");
    db.run("INSERT INTO t VALUES (1, 1, 'a', 1), (2, 2, 'b', 2)");
    let mut position = start(&db);
    // Whoever reads on finds nothing else in the rows from before.
    for change in [
        "ALTER TABLE t ADD c int NULL",
        "ALTER TABLE t ALTER COLUMN v bigint NOT NULL",
        "ALTER TABLE t ALTER COLUMN w nvarchar(50)",
        "ALTER TABLE t ALTER COLUMN x decimal(9,3)",
        "ALTER TABLE t DROP COLUMN w",
        "CREATE INDEX i ON t (v);\nALTER INDEX ALL ON t REBUILD",
    ] {
        db.run(change);
        let got = resume(&db, &position, None).unwrap_or_else(|e| panic!("{change}: {e}"));
        assert_eq!(got.rows.len(), 0, "{change}");
        position = got.end.position;
        db.run("UPDATE t SET v = v + 1 WHERE id = 1");
        let got = resume(&db, &position, None).unwrap();
        assert_eq!(got.rows.len(), 1, "{change}");
        position = got.end.position;
    }
    for (change, words) in [
        ("ALTER TABLE t ADD d int NOT NULL DEFAULT 5", "was added"),
        ("ALTER TABLE t ADD e AS v * 2", "was added"),
        ("ALTER TABLE t ALTER COLUMN x decimal(5,1)", "another type"),
        ("EXEC sp_rename 't.c', 'cc', 'COLUMN';\nUPDATE t SET cc = 1 WHERE id = 2", ""),
        ("ALTER TABLE t DROP COLUMN cc;\nALTER TABLE t ADD cc int NOT NULL DEFAULT 1", "was added"),
    ] {
        db.run(change);
        match resume(&db, &position, None) {
            Err(e) if !words.is_empty() => {
                assert_eq!(e.class, ErrorClass::PositionLost, "{change}: {e}");
                assert!(e.message.contains(words), "{change}: {e}");
            }
            Err(e) => panic!("{change}: {e}"),
            Ok(got) => assert_eq!((words, got.rows.len()), ("", 1), "{change}"),
        }
        position = start(&db);
    }
}

/// Everything that a writer did arrives exactly, however the reads and the writes interleave.
#[test]
fn a_writer_is_followed_without_a_gap() {
    let db = tracked("id int PRIMARY KEY, v bigint NOT NULL");
    db.run(
        "INSERT INTO t SELECT TOP (500) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 0 \
            FROM sys.all_columns",
    );
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for seed in 1..=3u32 {
            let (db, stop) = (&db, &stop);
            scope.spawn(move || {
                let mut client = db.client();
                client.run("SET XACT_ABORT ON");
                let mut x = seed;
                while !stop.load(Relaxed) {
                    x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                    let (id, other) = ((x >> 8) % 600, (x >> 17) % 600);
                    let _ = client.try_run(&match x % 5 {
                        0 => format!("DELETE FROM t WHERE id = {id}"),
                        1 => format!("INSERT INTO t VALUES ({id}, {x})"),
                        2 => format!(
                            "BEGIN TRAN; DELETE FROM t WHERE id = {id}; WAITFOR DELAY \
                             '00:00:00.01'; INSERT INTO t VALUES ({id}, 1); COMMIT"
                        ),
                        3 => format!("UPDATE t SET id = {other} WHERE id = {id}"),
                        _ => format!("UPDATE t SET v = v + 1 WHERE id BETWEEN {id} AND {id} + 9"),
                    });
                }
            });
        }
        let _stop = Stop(&stop);
        let mut have = BTreeMap::new();
        let mut position = None;
        let mut changes = 0;
        for round in 0..40 {
            if round == 38 {
                stop.store(true, Relaxed);
                std::thread::sleep(std::time::Duration::from_millis(500));
            }
            let limit = (round % 3 == 0 && round < 38).then_some(10);
            let source = connector(Role::Source, &db.settings());
            let mode = ReadMode::Resume { position, max_rows: limit };
            open(&source, &["t"], None, mode).unwrap();
            let plan = plan(&source, 0, spec(3)).unwrap();
            let rows = read(&source, 0, &plan).unwrap().0;
            position = finish(&source).unwrap().position;
            changes += rows.len();
            for row in rows {
                let Cell::Int(id) = row[0] else { panic!() };
                match row.get(2) {
                    Some(Cell::Bool(true)) => drop(have.remove(&id)),
                    _ => drop(have.insert(id, row[1].clone())),
                }
            }
        }
        let now = driver::read_table(&connector(Role::Source, &db.settings()), "t", 1, 0);
        let now = now.unwrap().rows.into_iter().map(|r| match r[0] {
            Cell::Int(id) => (id, r[1].clone()),
            _ => panic!(),
        });
        assert_eq!(have, now.collect::<BTreeMap<_, _>>());
        assert!(changes > 1000, "{changes}");
    });
}
