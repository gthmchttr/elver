//! What the conformance suite cannot know about reading changes from Postgres' log.

mod support;

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row};
use elver_testkit::errors::kept;
use elver_testkit::Load;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;
use support::*;

/// Stops the writers of a test, also when it fails.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
    }
}

/// Keeps a copy of a table, up to date with its changes alone.
struct Follower {
    config: Value,
    table: String,
    position: Option<Value>,
    rows: BTreeMap<Row, Row>,
    more: bool,
}

impl Follower {
    fn new(db: &Database, table: &str) -> Self {
        Self::with(db.settings(), table)
    }
    fn with(config: Value, table: &str) -> Self {
        Self { config, table: table.into(), position: None, rows: BTreeMap::new(), more: false }
    }

    /// Reads on. Returns the changes, in the order of their sequence numbers.
    fn read(&mut self, max_rows: Option<u64>) -> Result<Vec<Row>> {
        let source = connector(Role::Source, &self.config);
        let mode = ReadMode::Resume { position: self.position.clone(), max_rows };
        open(&source, &[&self.table], None, mode)?;
        let plan = plan(&source, 0, spec(3))?;
        assert!(plan.changes);
        let (mut changes, _) = read(&source, 0, &plan)?;
        let width = plan.schema.fields.len();
        let number = |r: &Row| match r[width + 1] {
            Cell::Int(n) => n,
            _ => panic!("no sequence"),
        };
        changes.sort_by_key(number);
        let place = |k: &String| plan.schema.fields.iter().position(|f| f.name == *k).unwrap();
        let key: Vec<_> = plan.key.iter().map(place).collect();
        for change in &changes {
            let id: Row = key.iter().map(|i| change[*i].clone()).collect();
            if change[width] == Cell::Bool(true) {
                self.rows.remove(&id);
            } else {
                self.rows.insert(id, change[..width].to_vec());
            }
        }
        let end = finish(&source)?;
        (self.position, self.more) = (end.position, end.more);
        self.acknowledge();
        Ok(changes)
    }

    fn acknowledge(&self) {
        let position = self.position.clone().unwrap();
        connector(Role::Source, &self.config).call(Request::Acknowledge { position }).unwrap();
    }

    /// The copy is what a new full read shows.
    fn check(&self, what: &str) {
        let source = connector(Role::Source, &self.config);
        open(&source, &[&self.table], None, ReadMode::Table).unwrap();
        let plan = plan(&source, 0, spec(1)).unwrap();
        let (mut now, _) = read(&source, 0, &plan).unwrap();
        now.sort();
        let mut copy: Vec<Row> = self.rows.values().cloned().collect();
        copy.sort();
        for (copy, now) in copy.iter().zip(&now) {
            assert_eq!(copy, now, "{what}");
        }
        assert_eq!(copy.len(), now.len(), "{what}");
    }
}

fn slots(db: &Database) -> Vec<String> {
    let sql =
        "SELECT slot_name::text FROM pg_replication_slots WHERE database = current_database() \
               ORDER BY 1";
    db.column(sql).into_iter().flatten().collect()
}

#[test]
fn every_type_looks_the_same_as_in_the_first_copy() {
    let db = Database::new();
    db.run(
        "CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE TYPE pair AS (a int, b text); \
         CREATE DOMAIN small AS int CHECK (VALUE < 10); CREATE SCHEMA other; \
         CREATE TYPE other.mood AS ENUM ('x y'); \
         CREATE TABLE t (id uuid PRIMARY KEY, a bool, b int2, c int4, d int8, e float4, f float8, \
             g numeric(10,3), h numeric, i text, j varchar(9), k char(5), l bytea, m date, n time, \
             o timestamp, p timestamptz, q uuid, r json, s jsonb, t mood, u pair, v small, w int[], \
             x text[][], y pair[], z interval, aa inet, ab cidr, ac money, ad oid, ae int4range, \
             af bit(3), ag tsvector, ah xml, ai timetz, aj name, ak \"char\", al point, am regclass, \
             an other.mood, ao other.mood[], ap macaddr, aq numeric(3,-2), ar bytea[], \
             at timestamptz[], au int4multirange, av pg_lsn, aw box[])",
    );
    let row = |id: u32, value: &str| {
        format!(
            "INSERT INTO t SELECT '00000000-0000-0000-0000-{id:012}', true, -1, {id}, 1e18::int8, 0.1, \
             'NaN', 1.5, '{value}', E'a\\\\b\\n\\'', 'x ', 'ab', '\\x00ff', '0044-03-15 BC', \
             '23:59:59.999999', '0001-01-01 00:00 BC', '9999-12-31 23:59:59.999999+00', \
             gen_random_uuid(), '{{\"a\" : 1, \"a\":2}}', '{{\"b\":[1.50]}}', 'ok', '(1,\"x,y\")', 9, \
             '{{1,NULL}}', '{{{{a,\"b\\\"\"}},{{c,NULL}}}}', ARRAY[ROW(1,'q')::pair], \
             '1 mon -2 days 03:04:05.6', '10.0.0.1', '10.0.0.0/8', -1234.56, 4294967295, '[1,5)', \
             B'101', 'fat:1A cat', '<a>&amp;</a>', '01:02:03+05', 'nm', 'c', '(1.5,2)', 'pg_class', \
             'x y', '{{\"x y\",NULL}}', '08:00:2b:01:02:03', 12345, '{{\"\\\\x00ff\"}}', \
             '{{2024-01-01 00:00+02}}', '{{[1,2),[5,)}}', '16/B374D848', '{{(1,1),(0,0)}}'"
        )
    };
    db.run(&row(1, "0.0001"));
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    copy.check("first copy");
    db.run(&row(2, "NaN"));
    db.run(&row(3, "-123456789012345678901234567890.5"));
    db.run("INSERT INTO t (id) VALUES (gen_random_uuid()); UPDATE t SET b = 7, i = '' WHERE c = 1");
    assert_eq!(copy.read(None).unwrap().len(), 4);
    copy.check("changes");
    // Bad values are bad here too.
    db.run("UPDATE t SET o = 'infinity' WHERE c = 1");
    assert_eq!(copy.read(None).unwrap_err().class, ErrorClass::BadRows);
    db.run("UPDATE t SET o = NULL, w = '[0:1]={1,2}' WHERE c = 1");
    assert_eq!(copy.read(None).unwrap_err().class, ErrorClass::BadRows);
}

const LARGE: &str = "(SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 400))";

/// The log only says that a large value did not change.
#[test]
fn large_values_that_did_not_change_are_still_there() {
    for identity in ["DEFAULT", "FULL"] {
        let db = Database::new();
        db.run(&format!(
            "CREATE TABLE t (id int PRIMARY KEY, n int, large text, more int[]); \
             ALTER TABLE t REPLICA IDENTITY {identity}; ALTER TABLE t ALTER large SET STORAGE EXTERNAL; \
             INSERT INTO t SELECT i, 0, {LARGE}, ARRAY(SELECT generate_series(1, 3000)) \
             FROM generate_series(1, 20) i"
        ));
        let mut copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        db.run("UPDATE t SET n = 1 WHERE id <= 5");
        copy.read(None).unwrap();
        copy.check("one update");
        // Several changes of a row in one window, in every order.
        db.run(&format!(
            "UPDATE t SET n = 2 WHERE id = 1; UPDATE t SET n = 3 WHERE id = 1; \
             UPDATE t SET n = 2 WHERE id = 2; UPDATE t SET large = {LARGE} WHERE id = 2; \
             UPDATE t SET large = {LARGE} WHERE id = 3; UPDATE t SET n = 3 WHERE id = 3; \
             UPDATE t SET n = 2 WHERE id = 4; DELETE FROM t WHERE id = 4; \
             UPDATE t SET id = 105, n = 5 WHERE id = 5; UPDATE t SET n = 6 WHERE id = 105; \
             INSERT INTO t VALUES (5, 1, 'small'); \
             UPDATE t SET id = 106 WHERE id = 6; UPDATE t SET id = 6 WHERE id = 106; \
             INSERT INTO t VALUES (30, 1, {LARGE}); UPDATE t SET n = 2 WHERE id = 30"
        ));
        let changes = copy.read(None).unwrap();
        copy.check("many updates");
        if identity == "FULL" {
            // Then every step is in the log.
            assert_eq!(changes.len(), 2 * 3 + 2 + 3 + 1 + 4 + 2, "{changes:?}");
        }
    }
}

/// The key itself may be one of the large values.
#[test]
fn unusual_keys_work() {
    let db = Database::new();
    db.run(&format!(
        "CREATE TABLE t (a text COLLATE \"C\", b char(4), n int, large text, PRIMARY KEY (b, a)); \
         ALTER TABLE t ALTER a SET STORAGE EXTERNAL, ALTER large SET STORAGE EXTERNAL; \
         INSERT INTO t SELECT repeat('k', 2100) || i, 'x' || i, 0, {LARGE} FROM generate_series(1, 9) i; \
         INSERT INTO t VALUES (E'q\"\\\\ ,{{}}\\'', '', 0, {LARGE}); \
         CREATE TABLE u (id int, k int NOT NULL, v text); CREATE UNIQUE INDEX uk ON u (k); \
         ALTER TABLE u REPLICA IDENTITY USING INDEX uk; INSERT INTO u VALUES (1, 1, 'a')"
    ));
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let mut other = Follower::new(&db, "u");
    other.read(None).unwrap();
    db.run(
        "UPDATE t SET n = 1; UPDATE t SET b = 'z' WHERE b = 'x3'; DELETE FROM t WHERE b = 'x4'; \
            UPDATE u SET k = 2; INSERT INTO u VALUES (1, 1, 'b')",
    );
    copy.read(None).unwrap();
    copy.check("t");
    other.read(None).unwrap();
    other.check("u");
}

#[test]
fn partitions_are_one_table() {
    let db = Database::new();
    db.run(
        "CREATE TABLE p (id int, k int, v text, PRIMARY KEY (id, k)) PARTITION BY LIST (k); \
         CREATE TABLE p1 PARTITION OF p FOR VALUES IN (1); \
         CREATE TABLE p2 (v text, k int NOT NULL, id int NOT NULL, PRIMARY KEY (id, k)); \
         ALTER TABLE p ATTACH PARTITION p2 FOR VALUES IN (2); \
         INSERT INTO p SELECT i, 1 + i % 2, i FROM generate_series(1, 100) i",
    );
    let mut copy = Follower::new(&db, "p");
    copy.read(None).unwrap();
    db.run(
        "UPDATE p SET k = 3 - k WHERE id <= 10; DELETE FROM p WHERE id = 50; \
            CREATE TABLE p3 PARTITION OF p FOR VALUES IN (3); INSERT INTO p VALUES (1, 3, 'new'); \
            CREATE TABLE p9 PARTITION OF p FOR VALUES IN (9); INSERT INTO p VALUES (1, 9, ''); \
            DROP TABLE p9",
    );
    copy.read(None).unwrap();
    copy.check("rows that moved, and a new partition");

    // In one transaction, in several, and as partitions of a partition.
    let table = |n: u32, more: &str| {
        format!("CREATE TABLE p{n} (id int NOT NULL, k int NOT NULL, v text, PRIMARY KEY (id, k)) {more};")
    };
    let attach = |n: u32| format!("ALTER TABLE p ATTACH PARTITION p{n} FOR VALUES IN ({n})");
    let insert = |n: u32| format!("INSERT INTO p{n} VALUES (1, {n}, 'before');");
    let nested = "CREATE TABLE p6x PARTITION OF p6 DEFAULT;";
    for steps in [
        vec![table(4, "") + &insert(4) + &attach(4)],
        vec![table(5, ""), insert(5), attach(5)],
        vec![table(6, "PARTITION BY LIST (id)") + nested, insert(6), attach(6)],
    ] {
        for sql in &steps {
            db.run(sql);
        }
        let e = copy.read(None).expect_err(&steps[0]);
        assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
        assert!(e.message.contains("already had rows"), "{e}");
        assert!(slots(&db).is_empty(), "a slot that is no use was kept");
        copy = Follower::new(&db, "p");
        copy.read(None).unwrap();
    }
    // Empty when it was attached.
    db.run(&(table(7, "") + &attach(7) + ";" + &insert(7)));
    copy.read(None).unwrap();
    copy.check("an empty partition was attached");

    let mut copy = Follower::new(&db, "p");
    copy.read(None).unwrap();
    db.run("ALTER TABLE p DETACH PARTITION p1; INSERT INTO p VALUES (770, 2, 'after')");
    let e = copy.read(None).unwrap_err();
    assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
    assert!(e.message.contains("keep_dropped_partitions"), "{e}");
    let before = copy.rows.len();
    copy.config["keep_dropped_partitions"] = json!(true);
    copy.read(None).unwrap();
    assert_eq!(copy.rows.len(), before + 1);
    copy.read(None).unwrap();
}

/// Each change of the table either makes no difference that is not in the log, or is reported.
#[test]
fn changes_of_the_table_are_followed_or_reported() {
    let lost = [
        "TRUNCATE t",
        "TRUNCATE t; INSERT INTO t VALUES (1, 1, 'a')",
        "ALTER TABLE t ADD COLUMN c int DEFAULT 5",
        "ALTER TABLE t ADD COLUMN c int DEFAULT 5; ALTER TABLE t ALTER c DROP DEFAULT",
        "ALTER TABLE t ADD COLUMN c float8 DEFAULT random(); ALTER TABLE t ALTER c DROP DEFAULT",
        "ALTER TABLE t ADD COLUMN c int GENERATED ALWAYS AS (n + 1) STORED",
        "ALTER TABLE t ADD COLUMN c serial",
        "ALTER TABLE t ALTER n TYPE text",
        "ALTER TABLE t ALTER n TYPE bool USING n > 0; ALTER TABLE t ALTER n TYPE int USING n::int",
        "ALTER TABLE t ALTER v TYPE varchar(2) USING left(v, 2)",
        "ALTER TABLE t RENAME v TO w",
        "ALTER TABLE t RENAME v TO w; INSERT INTO t VALUES (50, 1, 'x'); ALTER TABLE t RENAME w TO v",
        "ALTER TABLE t ADD COLUMN c int; UPDATE t SET c = 1 WHERE id = 1; \
         ALTER TABLE t RENAME c TO d",
        "ALTER TABLE t DROP COLUMN v; ALTER TABLE t ADD COLUMN v text",
        "ALTER TABLE t ADD c int; UPDATE t SET c = 1; ALTER TABLE t DROP c; ALTER TABLE t ADD c int",
        "ALTER TABLE t DROP CONSTRAINT t_pkey, ADD PRIMARY KEY (id, n)",
        "ALTER TABLE t RENAME TO u",
        "ALTER TABLE t RENAME TO u; CREATE TABLE t (LIKE u INCLUDING ALL); DROP TABLE u",
        "ALTER PUBLICATION $p DROP TABLE t; DELETE FROM t WHERE id = 1; \
         ALTER PUBLICATION $p ADD TABLE t",
        "ALTER PUBLICATION $p SET (publish = 'insert'); UPDATE t SET n = 9; \
         ALTER PUBLICATION $p SET (publish = 'insert, update, delete, truncate')",
        "ALTER TABLE t RENAME id TO k; INSERT INTO t VALUES (50, 1, 'x')",
        "ALTER TABLE t ALTER n SET NOT NULL; CREATE UNIQUE INDEX other ON t (n); \
         ALTER TABLE t REPLICA IDENTITY USING INDEX other; UPDATE t SET id = 90 WHERE id = 1; \
         ALTER TABLE t REPLICA IDENTITY DEFAULT",
    ];
    let followed = [
        "ALTER TABLE t ADD COLUMN c int; INSERT INTO t VALUES (50, 1, 'x', 5)",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t ADD COLUMN c int; \
         UPDATE t SET c = 7 WHERE id = 3",
        "INSERT INTO t VALUES (51, 1, 'x'); ALTER TABLE t DROP COLUMN n",
        "ALTER TABLE t ALTER v TYPE varchar; INSERT INTO t VALUES (52, 1, 'x')",
        "ALTER TABLE t ALTER n SET NOT NULL; ALTER TABLE t ALTER n SET DEFAULT 4; \
         INSERT INTO t (id) VALUES (53)",
        "ALTER TABLE t ADD CHECK (n > -5); CREATE INDEX ON t (v); UPDATE t SET n = n + 1",
        "VACUUM FULL t; ",
        // Types that only became longer hold the same values.
        "ALTER TABLE t ADD c varchar(5); UPDATE t SET c = 'x'; ALTER TABLE t ALTER c TYPE varchar(9)",
        "ALTER TABLE t ADD c numeric(5, 2); UPDATE t SET c = 1.5; \
         ALTER TABLE t ALTER c TYPE numeric(9, 2)",
        "ALTER TABLE t RENAME TO u; ALTER TABLE u RENAME TO t; DELETE FROM t WHERE id = 2",
        "ALTER TABLE t REPLICA IDENTITY FULL; UPDATE t SET n = 5 WHERE id = 3; \
         UPDATE t SET id = 90 WHERE id = 4",
    ];
    for (n, (sql, followed)) in
        lost.iter().map(|s| (s, false)).chain(followed.iter().map(|s| (s, true))).enumerate()
    {
        let db = Database::new();
        db.run(
            "CREATE TABLE t (id int PRIMARY KEY, n int, v text); \
                INSERT INTO t SELECT i, i, i || 'abc' FROM generate_series(1, 10) i",
        );
        let mut copy = Follower::new(&db, "t");
        copy.read(None).unwrap();
        let publication =
            copy.position.as_ref().unwrap()["publication"].as_str().unwrap().to_string();
        // One statement at a time, as VACUUM wants it, and each in its own transaction.
        let mut client = db.client();
        for sql in sql.replace("$p", &publication).split("; ") {
            client.batch_execute(sql).unwrap_or_else(|e| panic!("{n} {sql}: {}", explain(&e)));
        }
        match copy.read(None) {
            Err(e) => {
                assert!(!followed, "{sql}: {e}");
                assert_eq!(e.class, ErrorClass::PositionLost, "{sql}: {e}");
                assert!(slots(&db).is_empty(), "{sql}: {:?}", slots(&db));
            }
            Ok(_) => {
                assert!(followed, "{sql}: nobody noticed");
                // Columns may have come or gone, which the copy only learns with each row.
                let columns = db
                    .value(
                        "SELECT count(*)::text FROM information_schema.columns \
                                        WHERE table_name = 't'",
                    )
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                if copy.rows.values().all(|r| r.len() == columns) {
                    copy.check(sql);
                }
                // And goes on, also over what was changed just before.
                db.run("INSERT INTO t (id) VALUES (1000)");
                assert_eq!(copy.read(None).unwrap_or_else(|e| panic!("{sql}: {e}")).len(), 1);
            }
        }
    }
}

/// An added column shows up in the position before it shows up in the log.
#[test]
fn a_column_added_while_older_changes_wait_is_followed() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, n int); INSERT INTO t VALUES (1, 1)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    for i in 10..20 {
        db.run(&format!("INSERT INTO t (id) VALUES ({i})"));
    }
    db.run("ALTER TABLE t ADD COLUMN c int; INSERT INTO t VALUES (30, 1, 1)");
    // The first steps end before the column was added, but already know it.
    let mut steps = 0;
    while {
        copy.read(Some(2)).unwrap();
        copy.more
    } {
        steps += 1;
    }
    assert!(steps >= 4, "{steps}");
    assert_eq!(copy.rows.len(), 12);
    assert_eq!(copy.rows[&vec![Cell::Int(30)]], [Cell::Int(30), Cell::Int(1), Cell::Int(1)]);
}

#[test]
fn slots_are_made_kept_and_removed_as_documented() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t SELECT generate_series(1, 1000)");
    let mode = |position| ReadMode::Resume { position, max_rows: None };
    let first = || {
        let source = connector(Role::Source, &db.settings());
        open(&source, &["t"], None, mode(None)).unwrap();
        let plan = plan(&source, 0, spec(2)).unwrap();
        read(&source, 0, &plan).unwrap();
        source
    };
    let until_gone = |expected: usize| {
        for _ in 0..500 {
            if slots(&db).len() == expected {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("{:?}", slots(&db));
    };
    // A copy that dies leaves nothing.
    let source = first();
    assert_eq!(slots(&db).len(), 1);
    source.kill();
    until_gone(0);

    // One that ends, but is never committed, leaves a slot that the next run removes, unless its
    // process still lives and may be about to commit.
    let alive = first();
    finish(&alive).unwrap();
    let dead = first();
    let position = finish(&dead).unwrap().position.unwrap();
    assert!(slots(&db).iter().all(|s| s.ends_with("_new")) && slots(&db).len() == 2);
    dead.kill();
    std::thread::sleep(Duration::from_millis(300));
    let next = first();
    let kept = slots(&db);
    let dead = position["slot"].as_str().unwrap();
    assert!(!kept.iter().any(|s| s.starts_with(dead)), "{kept:?}");
    assert_eq!(kept.iter().filter(|s| s.ends_with("_new")).count(), 1, "{kept:?}");

    // Acknowledged, it gets its final name.
    let position = finish(&next).unwrap().position.unwrap();
    next.call(Request::Acknowledge { position: position.clone() }).unwrap();
    let name = position["slot"].as_str().unwrap().to_string();
    assert!(slots(&db).contains(&name) && !slots(&db).contains(&format!("{name}_new")));

    // Reading does not move it. Acknowledging does, and never back.
    let at = || {
        let sql = format!(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = '{name}'"
        );
        db.value(&sql).unwrap()
    };
    let start = at();
    db.run("INSERT INTO t SELECT generate_series(2000, 3000)");
    let later = connector(Role::Source, &db.settings());
    open(&later, &["t"], None, mode(Some(position.clone()))).unwrap();
    let p = plan(&later, 0, spec(2)).unwrap();
    assert_eq!(read(&later, 0, &p).unwrap().0.len(), 1001);
    let new = finish(&later).unwrap().position.unwrap();
    assert_eq!(at(), start);
    later.call(Request::Acknowledge { position: new }).unwrap();
    let moved = at();
    assert_ne!(moved, start);
    later.call(Request::Acknowledge { position: position.clone() }).unwrap();
    assert_eq!(at(), moved);
    // What was let go of cannot be read again.
    let e = open(&later, &["t"], None, mode(Some(position))).unwrap_err();
    assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
    assert!(slots(&db).contains(&name), "a newer position still needs it");
}

#[test]
fn nothing_is_written_and_nothing_changes_on_a_quiet_server() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (1)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    // Other tests keep this server busy, so at least the changes must stay empty.
    for _ in 0..5 {
        let started = std::time::Instant::now();
        assert!(copy.read(None).unwrap().is_empty());
        assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    }
}

#[test]
fn tables_that_cannot_be_followed_are_refused_before_anything_is_made() {
    let db = Database::new();
    db.run(
        "CREATE TABLE no_key (id int); CREATE UNLOGGED TABLE loose (id int PRIMARY KEY); \
         CREATE TABLE none (id int PRIMARY KEY); ALTER TABLE none REPLICA IDENTITY NOTHING; \
         CREATE VIEW v AS SELECT * FROM no_key; CREATE TABLE late (id int PRIMARY KEY DEFERRABLE); \
         CREATE TABLE full_no_key (id int); ALTER TABLE full_no_key REPLICA IDENTITY FULL; \
         CREATE TABLE g (id int PRIMARY KEY, a int, b int GENERATED ALWAYS AS (a * 2) STORED); \
         INSERT INTO g VALUES (1, 1); CREATE TABLE ok (id int PRIMARY KEY); \
         CREATE FOREIGN DATA WRAPPER away; CREATE SERVER away FOREIGN DATA WRAPPER away; \
         CREATE FOREIGN TABLE far (id int NOT NULL) SERVER away; \
         CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child () INHERITS (parent); \
         CREATE TABLE halves (id int NOT NULL, n int NOT NULL) PARTITION BY RANGE (id); \
         CREATE TABLE half PARTITION OF halves FOR VALUES FROM (0) TO (9); \
         CREATE UNIQUE INDEX by_id ON halves (id); CREATE UNIQUE INDEX by_n ON half (n); \
         ALTER TABLE halves REPLICA IDENTITY USING INDEX by_id; \
         ALTER TABLE half REPLICA IDENTITY USING INDEX by_n; \
         CREATE TABLE mixed (id int NOT NULL) PARTITION BY RANGE (id); \
         CREATE FOREIGN TABLE mixed_far PARTITION OF mixed FOR VALUES FROM (0) TO (9) SERVER away; \
         CREATE TABLE parts (id int PRIMARY KEY) PARTITION BY RANGE (id); \
         CREATE PUBLICATION rooted FOR TABLE parts WITH (publish_via_partition_root); \
         CREATE PUBLICATION partial FOR TABLE ok WITH (publish = 'insert'); \
         CREATE PUBLICATION filtered FOR TABLE ok WHERE (id > 5); \
         CREATE PUBLICATION other FOR TABLE none; CREATE PUBLICATION everything FOR ALL TABLES",
    );
    for (table, words) in [
        ("no_key", "add a primary key"),
        ("loose", "unlogged"),
        ("none", "REPLICA IDENTITY FULL"),
        ("v", "view"),
        ("late", "add a primary key"),
        ("full_no_key", "add a primary key"),
        ("missing", "no table"),
        ("far", "live in another system"),
        ("mixed", "add a primary key"),
        ("parent", "add a primary key"),
        ("halves", "the replica identity of public.half differs"),
    ] {
        let e = Follower::new(&db, table).read(None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words), "{table}: {e}");
    }
    for (publication, words) in [
        ("partial", "SET (publish"),
        ("filtered", "only some rows"),
        ("other", "ADD TABLE"),
        ("nowhere", "no publication"),
    ] {
        let mut config = db.settings();
        config["publication"] = json!(publication);
        let e = Follower::with(config, "ok").read(None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words), "{publication}: {e}");
    }
    let mut config = db.settings();
    config["publication"] = json!("rooted");
    let e = Follower::with(config, "parts").read(None).unwrap_err();
    assert!(e.message.contains("publish_via_partition_root = false"), "{e}");
    assert_eq!(db.value("SELECT count(*)::text FROM pg_publication").unwrap(), "5");
    assert!(slots(&db).is_empty());
    let mut config = db.settings();
    config["publication"] = json!("everything");
    let mut copy = Follower::with(config, "ok");
    copy.read(None).unwrap();
    db.run("INSERT INTO ok VALUES (7); INSERT INTO no_key VALUES (1)");
    copy.read(None).unwrap();
    copy.check("a publication of all tables");
}

/// Whether the log has a computed column depends on the version and on the publication.
#[test]
fn computed_columns_are_followed_or_refused() {
    let db = Database::new();
    let version: u32 = db.value("SHOW server_version_num").unwrap().parse().unwrap();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, a int, b int GENERATED ALWAYS AS (a * 2) STORED); \
         INSERT INTO t VALUES (1, 1); CREATE PUBLICATION mine FOR TABLE t",
    );
    let refused = |copy: &mut Follower| {
        let e = copy.read(None).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains("computed by Postgres"), "{e}");
    };
    let mut copy = Follower::new(&db, "t");
    if version >= 180_000 {
        copy.read(None).unwrap();
        db.run("INSERT INTO t VALUES (2, 5); UPDATE t SET a = 7 WHERE id = 1");
        assert_eq!(copy.read(None).unwrap().len(), 2);
        copy.check("computed values");
        db.run("CREATE TABLE v (id int PRIMARY KEY, a int GENERATED ALWAYS AS (id * 2) VIRTUAL)");
        refused(&mut Follower::new(&db, "v"));
    } else {
        refused(&mut copy);
    }
    let mut config = db.settings();
    config["publication"] = json!("mine");
    refused(&mut Follower::with(config, "t"));
}

#[test]
fn missing_rights_are_explained() {
    let db = Database::new();
    let user = format!("{}_u", db.name);
    db.run(&format!(
        "CREATE TABLE t (id int PRIMARY KEY); CREATE ROLE {user} LOGIN PASSWORD 'x'; \
         GRANT SELECT ON t TO {user}"
    ));
    let mut config = json!({ "url": db.url(), "user": user, "password": "x" });
    let e = Follower::with(config.clone(), "t").read(None).unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("CREATE PUBLICATION"), "{e}");
    db.run("CREATE PUBLICATION p FOR TABLE t");
    config["publication"] = json!("p");
    let e = Follower::with(config.clone(), "t").read(None).unwrap_err();
    assert!(e.class == ErrorClass::Config && e.message.contains("REPLICATION"), "{e}");
    db.run(&format!("ALTER ROLE {user} REPLICATION"));
    let mut copy = Follower::with(config, "t");
    copy.read(None).unwrap();
    db.run("INSERT INTO t VALUES (1)");
    copy.read(None).unwrap();
    copy.check("with just enough rights");
    drop(copy);
    db.run(&format!("DROP OWNED BY {user}; DROP ROLE {user}"));
}

/// A transaction is never split, and its rows come in the order they were written.
#[test]
fn transactions_stay_whole() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, n int); INSERT INTO t VALUES (0, 0)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    // Overlapping transactions, committed in the other order, and one that is given up.
    let (mut a, mut b, mut c) = (db.client(), db.client(), db.client());
    a.batch_execute("BEGIN; INSERT INTO t SELECT i, 1 FROM generate_series(1, 100) i").unwrap();
    b.batch_execute("BEGIN; INSERT INTO t SELECT i, 2 FROM generate_series(101, 200) i").unwrap();
    c.batch_execute("BEGIN; INSERT INTO t SELECT i, 3 FROM generate_series(201, 300) i").unwrap();
    b.batch_execute("SAVEPOINT s; DELETE FROM t; ROLLBACK TO s; COMMIT").unwrap();
    a.batch_execute("UPDATE t SET n = n + 10 WHERE id = 1; COMMIT").unwrap();
    let mut sizes = vec![];
    loop {
        sizes.push(copy.read(Some(1)).unwrap().len());
        if !copy.more {
            break;
        }
    }
    sizes.retain(|n| *n > 0);
    assert_eq!(sizes, [100, 101]);
    c.batch_execute("ROLLBACK").unwrap();
    assert!(copy.read(None).unwrap().is_empty());
    copy.check("after all");
}

/// What is committed while reading begins is either copied or a change, never both or neither.
#[test]
fn changes_begin_exactly_where_the_copy_ends() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (0)");
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for writer in 0..2 {
            let (db, stop) = (&db, &stop);
            scope.spawn(move || {
                let mut client = db.client();
                client.batch_execute("SET synchronous_commit = off").unwrap();
                for i in (1..).take_while(|_| !stop.load(Relaxed)) {
                    let id = i * 2 + writer;
                    client.batch_execute(&format!("INSERT INTO t VALUES ({id})")).unwrap();
                }
            });
        }
        let _stop = Stop(&stop);
        for round in 0..8 {
            let mut copy = Follower::new(&db, "t");
            let copied = copy.read(None).unwrap().len();
            let changed = copy.read(None).unwrap().len();
            assert_eq!(copied + changed, copy.rows.len(), "{round}: rows came twice");
            let last = |odd: i64| {
                let ids = copy.rows.keys().filter_map(|k| match k[0] {
                    Cell::Int(n) if n % 2 == odd => Some(n),
                    _ => None,
                });
                (ids.clone().count(), ids.max().unwrap())
            };
            // 0, 2, 4 and so on, and 3, 5, 7 and so on.
            let ((even, last_even), (odd, last_odd)) = (last(0), last(1));
            assert_eq!(last_even, (even as i64 - 1) * 2, "{round}: rows are missing");
            assert_eq!(last_odd, odd as i64 * 2 + 1, "{round}: rows are missing");
        }
    });
}

fn load(source: &Client, sink: &Client, tables: &[&str], run: &str, lanes: &Lanes) -> Result<bool> {
    let streams: Vec<_> = tables.iter().map(|t| stream(t)).collect();
    let load = Load {
        source,
        sink,
        streams: &streams,
        run_id: run,
        mode: WriteMode::Merge,
        resume: Some(Some(100)),
        partitions: 3,
        max_rejected: 0,
        lanes: lanes.path(),
    };
    load.run().map(|l| l.more)
}

/// Writers change two tables without pause, a pipeline copies them and is killed again and again,
/// source or sink, at any moment. In the end both sides must hold the same.
#[test]
fn a_pipeline_killed_at_random_ends_with_the_same_tables() {
    let (from, to) = (Database::new(), Database::new());
    from.run(&format!(
        "CREATE TABLE a (id int PRIMARY KEY, n int, large text, list int[]); \
         ALTER TABLE a ALTER large SET STORAGE EXTERNAL; \
         CREATE TABLE b (id int, k int, v text, PRIMARY KEY (id, k)) PARTITION BY HASH (k); \
         CREATE TABLE b0 PARTITION OF b FOR VALUES WITH (MODULUS 2, REMAINDER 0); \
         CREATE TABLE b1 PARTITION OF b FOR VALUES WITH (MODULUS 2, REMAINDER 1); \
         INSERT INTO a SELECT i, 0, {LARGE}, ARRAY[i] FROM generate_series(1, 3000) i; \
         INSERT INTO b SELECT i, i, i FROM generate_series(1, 3000) i"
    ));
    let rounds: u64 =
        std::env::var("ELVER_KILL_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(25);
    let stop = AtomicBool::new(false);
    let (mut kills, mut commits) = (0, 0);
    std::thread::scope(|scope| {
        for writer in 0..3u32 {
            let (from, stop) = (&from, &stop);
            scope.spawn(move || {
                let mut client = from.client();
                let mut r = writer * 7919 + 1;
                let mut next = |below: u32| {
                    r = r.wrapping_mul(1_103_515_245).wrapping_add(12345) & 0x7fff_ffff;
                    (r >> 8) % below
                };
                while !stop.load(Relaxed) {
                    let mut sql = String::from("BEGIN;");
                    for _ in 0..1 + next(8) {
                        let (id, other) = (next(3000) + 1, next(3000) + 3001 + writer * 3000);
                        sql += &match next(9) {
                            0 => format!("DELETE FROM a WHERE id = {id};"),
                            1 => format!(
                                "INSERT INTO a VALUES ({id}, 1, {LARGE}, '{{1,2}}') \
                                          ON CONFLICT (id) DO UPDATE SET n = a.n + 1;"
                            ),
                            2 => format!("UPDATE a SET large = {LARGE} WHERE id = {id};"),
                            3 => format!(
                                "UPDATE a SET id = {other} WHERE id = {id} AND NOT EXISTS \
                                          (SELECT FROM a WHERE id = {other});"
                            ),
                            4 | 5 => format!("UPDATE a SET n = n + 1 WHERE id = {id};"),
                            6 => format!("UPDATE b SET k = k + 1, v = v || 'x' WHERE id = {id};"),
                            7 => format!("DELETE FROM b WHERE id = {id};"),
                            _ => format!(
                                "INSERT INTO b VALUES ({id}, 0, 'new') ON CONFLICT DO NOTHING;"
                            ),
                        };
                    }
                    sql += if next(10) == 0 { "ROLLBACK" } else { "COMMIT" };
                    if client.batch_execute(&sql).is_err() {
                        let _ = client.batch_execute("ROLLBACK"); // a deadlock
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
            });
        }
        let _stop = Stop(&stop);
        let lanes = Lanes::new();
        let mut span = Duration::from_millis(400);
        for round in 0..rounds {
            if round == rounds / 5 {
                // So far only first copies were killed. From here on there is something to resume.
                let source = connector(Role::Source, &from.settings());
                let sink = connector(Role::Sink, &to.settings());
                load(&source, &sink, &["a", "b"], "first", &lanes).unwrap();
                let started = std::time::Instant::now();
                load(&source, &sink, &["a", "b"], "second", &lanes).unwrap();
                span = started.elapsed() * 4;
            }
            let source = connector(Role::Source, &from.settings());
            let sink = connector(Role::Sink, &to.settings());
            let done = AtomicBool::new(false);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    // Spread over the length of a run, from the first request to the last.
                    let wait = span * (round * 7919 % 1000) as u32 / 1000;
                    let started = std::time::Instant::now();
                    while started.elapsed() < wait && !done.load(Relaxed) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    if round % 2 == 0 {
                        source.kill()
                    } else {
                        sink.kill()
                    }
                });
                for step in 0..10 {
                    let run = format!("r{round}-{step}");
                    match load(&source, &sink, &["a", "b"], &run, &lanes) {
                        Ok(_) => commits += 1,
                        Err(e) => {
                            let expected = [
                                ErrorClass::Disconnected,
                                ErrorClass::CommitUnknown,
                                ErrorClass::Transient,
                                ErrorClass::Cancelled,
                            ];
                            // The side that lives on sees a broken lane.
                            assert!(
                                expected.contains(&e.class)
                                    || e.message.contains("lane")
                                    || e.message.contains("pipe")
                                    || e.message.contains("trailer")
                                    // Its header never came.
                                    || e.message == "failed to fill whole buffer",
                                "{e:?}"
                            );
                            kills += 1;
                            break;
                        }
                    }
                }
                done.store(true, Relaxed);
            });
        }
    });
    let source = connector(Role::Source, &from.settings());
    let sink = connector(Role::Sink, &to.settings());
    let lanes = Lanes::new();
    let mut step = 0;
    loop {
        match load(&source, &sink, &["a", "b"], &format!("end-{step}"), &lanes) {
            Ok(false) => break,
            Ok(true) => {}
            Err(e) => assert_eq!(e.class, ErrorClass::Transient, "{e}"),
        }
        step += 1;
    }
    println!("{kills} of {rounds} rounds were cut short, {commits} loads committed");
    assert!(kills > rounds / 3 && commits > rounds / 3, "{kills} {commits}");
    for (table, columns) in [("a", "id, n, large, list::text"), ("b", "id, k, v")] {
        let contents = |db: &Database, columns: &str| {
            db.column(&format!(
                "SELECT ({columns})::text FROM (SELECT * FROM {table}) t ORDER BY 1"
            ))
        };
        let target = columns.replace("list::text", "translate(list::text, '[]', '{}')");
        let (expected, got) = (contents(&from, columns), contents(&to, &target));
        assert_eq!(expected.len(), got.len(), "{table}");
        assert!(expected == got, "{table} differs");
    }
    // One slot remains, and none of the runs that died before their first commit.
    let left = slots(&from);
    assert!(left.iter().filter(|s| !s.ends_with("_new")).count() == 1, "{left:?}");
}

#[test]
fn rejected_changes_are_kept_with_the_new_row() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, d date, ok bool, s text); \
         INSERT INTO t VALUES (1, NULL, true, 'old')",
    );
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    db.run("UPDATE t SET d = 'infinity', s = 'new' WHERE id = 1; INSERT INTO t VALUES (2)");
    let source = connector(Role::Source, &copy.config);
    let mode = ReadMode::Resume { position: copy.position.clone(), max_rows: None };
    open(&source, &["t"], None, mode).unwrap();
    let spec = ReadSpec { max_rejected: 9, keep_rejected: true, ..spec(1) };
    let plan = plan(&source, 0, spec).unwrap();
    let (rows, rejected) = read(&source, 0, &plan).unwrap();
    assert_eq!((rows.len(), rejected.count), (1, 1));
    let kept = kept(&source, Lanes::new().path()).unwrap();
    assert_eq!(kept[0].column.as_deref(), Some("d"));
    assert_eq!(kept[0].source.as_deref(), Some("public.t"));
    let raw = r#"{"id":1,"d":"infinity","ok":true,"s":"new"}"#;
    assert_eq!(kept[0].raw.as_deref(), Some(raw));
}

/// The log has only a mark in place of a large value that an update did not touch.
#[test]
fn a_rejected_change_is_kept_with_its_large_values() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, d date, s text); \
         ALTER TABLE t ALTER s SET STORAGE EXTERNAL; \
         INSERT INTO t SELECT i, NULL, repeat('x', 9000) FROM generate_series(1, 2) i",
    );
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    db.run("UPDATE t SET d = 'infinity' WHERE id = 1; UPDATE t SET d = '2024-02-29' WHERE id = 2");
    let source = connector(Role::Source, &copy.config);
    let mode = ReadMode::Resume { position: copy.position.clone(), max_rows: None };
    open(&source, &["t"], None, mode).unwrap();
    let spec = ReadSpec { max_rejected: 9, keep_rejected: true, ..spec(1) };
    let plan = plan(&source, 0, spec).unwrap();
    let (rows, rejected) = read(&source, 0, &plan).unwrap();
    assert_eq!((rows.len(), rejected.count), (1, 1));
    let large = "x".repeat(9000);
    assert_eq!(rows[0][..3], [Cell::Int(2), Cell::Int(19782), Cell::text(&large)]);
    let kept = kept(&source, Lanes::new().path()).unwrap();
    assert_eq!(kept[0].column.as_deref(), Some("d"));
    let raw: Value = serde_json::from_str(kept[0].raw.as_deref().unwrap()).unwrap();
    assert_eq!(raw, json!({"id": 1, "d": "infinity", "s": large}));
}

/// What a pipeline file may ask for, but changes cannot give.
#[test]
fn changes_need_their_key_and_have_no_window() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY, n int); INSERT INTO t VALUES (1, 1)");
    let source = connector(Role::Source, &db.settings());
    open(&source, &["t"], None, ReadMode::Resume { position: None, max_rows: None }).unwrap();
    let window = Window { cursor: "n".into(), lower: None, upper: None, include_nulls: true };
    for (spec, words) in [
        (ReadSpec { window: Some(window), ..spec(1) }, "window of a cursor"),
        (ReadSpec { columns: Some(vec!["n".into()]), ..spec(1) }, "key column \"id\" is needed"),
    ] {
        let e = plan(&source, 0, spec).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words), "{e}");
    }
}

/// A position belongs to one server and one connector. Anything else would skip changes.
#[test]
fn positions_of_others_are_lost() {
    let db = Database::new();
    db.run("CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (1)");
    let mut copy = Follower::new(&db, "t");
    copy.read(None).unwrap();
    let mine = copy.position.clone().unwrap();
    let with = |name: &str, value: Value| {
        assert!(mine.get(name).is_some(), "{mine}");
        let mut other = mine.clone();
        other[name] = value;
        other
    };
    for (position, words) in [
        (json!({"files": ["a.csv"]}), "not written by this connector"),
        (with("system", json!("1")), "another Postgres server"),
    ] {
        copy.position = Some(position);
        let e = copy.read(None).unwrap_err();
        assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
        assert!(e.message.contains(words), "{e}");
    }
}

#[test]
fn infinite_changes_can_be_read_as_empty() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, d date, big text); \
         INSERT INTO t VALUES (1, 'infinity', \
         (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 500) AS i))",
    );
    let mut config = db.settings();
    config["infinite_dates"] = json!("null");
    // The key is a number, which the setting does not touch.
    let mut copy = Follower::with(config, "t");
    copy.read(None).unwrap();
    let empty = |copy: &Follower| copy.rows.values().all(|r| r[1] == Cell::Null);
    assert!(empty(&copy));
    // A whole new row from the log, and one whose large value is looked up.
    db.run("INSERT INTO t VALUES (2, '-infinity'); UPDATE t SET d = '-infinity' WHERE id = 1");
    copy.read(None).unwrap();
    assert_eq!(copy.rows.len(), 2);
    assert!(empty(&copy));
}
