//! Kills the connector, or the server, at random moments while it reads changes and others write,
//! and compares the copy with the tables row by row.
//!
//! `ELVER_KILL_ROUNDS` and `ELVER_KILL_SERVER` are the same as in `kills.rs`.

mod support;

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row};
use mysql::prelude::Queryable;
use mysql::{Conn, OptsBuilder};
use serde_json::Value;
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::sync::RwLock;
use std::time::{Duration, Instant};
use support::*;

/// Short enough for a limit of ten minutes.
const LIMIT: Duration = Duration::from_secs(480);
const TABLES: [&str; 2] = ["a", "b"];
const FOLLOWERS: u64 = 4;
/// Money in table `a`, which transactions only move.
const TOTAL: i64 = 300 * 100;

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// `None` as long as the server cannot be reached.
fn client(database: &str) -> Option<Conn> {
    let (host, port, user, password) = address();
    let options = OptsBuilder::new()
        .ip_or_hostname(Some(host))
        .tcp_port(port)
        .user(Some(user))
        .pass(Some(password))
        .db_name(Some(database))
        .prefer_socket(false)
        .tcp_connect_timeout(Some(Duration::from_secs(2)))
        .init(vec!["SET NAMES utf8mb4, innodb_lock_wait_timeout = 3, lock_wait_timeout = 30"]);
    Conn::new(options).ok()
}

/// One random transaction. An error ends it, and the server undoes it.
fn transaction(db: &mut Conn, random: &mut Random, xid: &str) -> mysql::Result<()> {
    if random.below(60) == 0 {
        // Changes of a table that leave its rows alone.
        let sql = ["CREATE INDEX i ON a (v)", "DROP INDEX i ON a", "ALTER TABLE b ENGINE = InnoDB"];
        return match db.query_drop(sql[random.below(3) as usize]) {
            Err(mysql::Error::MySqlError(e)) if matches!(e.code, 1061 | 1091) => Ok(()),
            other => other,
        };
    }
    let prepared = random.below(15) == 0 && std::env::var("NOXA").is_err();
    db.query_drop(if prepared { format!("XA START '{xid}'") } else { "BEGIN".into() })?;
    for step in 0..=random.below(6) {
        let (x, y) = (random.below(300), random.below(300));
        let text = "x".repeat(random.below(300) as usize);
        let key = random.below(400);
        let which = random.below(8);
        let sql = match which {
            0 | 1 => format!(
                "UPDATE a SET v = v + IF(id = {x}, -1, 1), w = '{text}' \
                 WHERE id IN ({x}, {y}) AND {x} <> {y} ORDER BY id"
            ),
            // A new number for an account.
            2 => format!("UPDATE IGNORE a SET id = {} WHERE id = {x}", y + 300),
            3 => format!("UPDATE IGNORE a SET id = {x} WHERE id = {}", y + 300),
            4 => format!("REPLACE INTO b VALUES ('k{key}', {step}, '{text}')"),
            5 => format!("DELETE FROM b WHERE k = 'k{key}'"),
            6 => format!("UPDATE IGNORE b SET k = 'k{}', n = n + 1 WHERE k = 'k{key}'", x + 100),
            _ => {
                let rows: Vec<_> = (0..random.below(200))
                    .map(|i| format!("('m{}', {i}, '{text}')", random.below(1000)))
                    .collect();
                let rows = if rows.is_empty() { "('m', 0, '')".into() } else { rows.join(",") };
                format!("INSERT IGNORE INTO b VALUES {rows}")
            }
        };
        db.query_drop(sql)?;
        if which < 2 && db.affected_rows() == 1 {
            // Only one of the accounts was there.
            if prepared {
                db.query_drop(format!("XA END '{xid}'"))?;
                return db.query_drop(format!("XA ROLLBACK '{xid}'"));
            }
            return db.query_drop("ROLLBACK");
        }
        if !prepared && random.below(10) == 0 {
            db.query_drop("SAVEPOINT s")?;
            db.query_drop(format!("DELETE FROM b WHERE n = {step}"))?;
            db.query_drop("ROLLBACK TO s")?;
        }
    }
    if prepared {
        db.query_drop(format!("XA END '{xid}'"))?;
        db.query_drop(format!("XA PREPARE '{xid}'"))?;
        std::thread::sleep(Duration::from_millis(random.below(30)));
        return db.query_drop(end(xid));
    }
    db.query_drop(if random.below(8) == 0 { "ROLLBACK" } else { "COMMIT" })
}

/// Always the same for the same transaction, as with those who decide such transactions elsewhere.
fn end(xid: &str) -> String {
    let end = if xid.ends_with(['0', '3', '6']) { "ROLLBACK" } else { "COMMIT" };
    format!("XA {end} '{xid}'")
}

/// Writes until it is told to stop, and lets go of `turn` between transactions.
fn write(database: &str, seed: u64, turn: &RwLock<()>, stop: &AtomicBool, done: &AtomicU64) {
    let mut random = Random(seed);
    let mut db = None;
    let mut n = 0;
    while !stop.load(SeqCst) {
        let _turn = turn.read().unwrap();
        let Some(open) = db.as_mut() else {
            db = client(database);
            std::thread::sleep(Duration::from_millis(20));
            continue;
        };
        n += 1;
        match transaction(open, &mut random, &format!("{database}-{seed}-{n}")) {
            Ok(()) => done.fetch_add(1, SeqCst),
            // Prepared ones are decided by `settle`.
            Err(_) => {
                db = None;
                continue;
            }
        };
        if random.below(20) == 0 {
            std::thread::sleep(Duration::from_millis(random.below(20)));
        }
    }
}

/// Decides what was prepared by somebody who was cut off. Only while nobody writes.
fn settle(database: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        assert!(Instant::now() < deadline, "prepared transactions cannot be decided");
        let Some(mut db) = client(database) else { continue };
        let Ok(rows) = db.query::<(i64, i64, i64, String), _>("XA RECOVER") else { continue };
        let ours: Vec<_> = rows.into_iter().filter(|r| r.3.starts_with(database)).collect();
        if ours.is_empty() {
            return;
        }
        for (.., xid) in ours {
            // Still held by a connection that the server has not given up on.
            let _ = db.query_drop(end(&xid));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Default)]
struct Hits {
    copies: AtomicU32,
    changes: AtomicU32,
    reads: AtomicU32,
    rows: AtomicU64,
    checks: AtomicU32,
}

/// A copy of both tables, which only moves on together with its position.
struct Follower<'a> {
    database: &'a str,
    config: Value,
    position: Option<Value>,
    rows: [BTreeMap<Row, Row>; 2],
    took: Duration,
    hits: &'a Hits,
}

impl Follower<'_> {
    /// One read. Returns whether there is more.
    fn read(&mut self, source: &Client, max_rows: Option<u64>) -> Result<bool> {
        let mode = ReadMode::Resume { position: self.position.clone(), max_rows };
        open(source, &TABLES, None, mode)?;
        let mut all = vec![];
        for i in 0..2 {
            let plan = plan(source, i, spec(2))?;
            let (mut changes, _) = read(source, i, &plan)?;
            let width = plan.schema.fields.len();
            let number =
                |r: &Row| if let Cell::Int(n) = r[width + 1] { n } else { panic!("{r:?}") };
            changes.sort_by_key(number);
            all.push((width, changes));
        }
        let end = finish(source)?;
        for (rows, (width, changes)) in self.rows.iter_mut().zip(all) {
            if self.position.is_none() {
                rows.clear();
            }
            self.hits.rows.fetch_add(changes.len() as u64, SeqCst);
            for mut change in changes {
                let is_deleted = change[width] == Cell::Bool(true);
                change.truncate(width);
                let key = change[..1].to_vec();
                match is_deleted {
                    true => rows.remove(&key),
                    false => rows.insert(key, change),
                };
            }
        }
        self.position = end.position;
        self.hits.reads.fetch_add(1, SeqCst);
        // Never half a transaction.
        let money = self.rows[0].values().map(|r| if let Cell::Int(v) = r[1] { v } else { 0 });
        assert_eq!(money.sum::<i64>(), TOTAL, "a transaction was not read whole");
        Ok(end.more)
    }

    /// One read that is cut at a random moment, if `kill` says so.
    fn step(&mut self, random: &mut Random, kill: bool) {
        let before = self.position.is_none();
        let Ok(source) = try_connector(Role::Source, &self.config) else { return };
        let max_rows = [None, Some(1), Some(100), Some(5000)][random.below(4) as usize];
        let delay = random.below(self.took.as_micros() as u64 * 11 / 10 + 100);
        let start = Instant::now();
        let result = std::thread::scope(|scope| {
            if kill {
                scope.spawn(|| {
                    std::thread::sleep(Duration::from_micros(delay));
                    source.kill();
                });
            }
            self.read(&source, max_rows)
        });
        match result {
            Ok(_) => self.took = start.elapsed().min(Duration::from_secs(1)),
            Err(e) => {
                let explained = e.class == ErrorClass::Transient || e.message.contains("connector");
                assert!(explained, "{e}");
                let hit = if before { &self.hits.copies } else { &self.hits.changes };
                hit.fetch_add(1, SeqCst);
            }
        }
    }

    /// Reads to the end, while nobody writes, and compares.
    fn check(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            assert!(Instant::now() < deadline, "the end of the log is not reached");
            let Ok(source) = try_connector(Role::Source, &self.config) else { continue };
            match self.read(&source, Some(20_000)) {
                Ok(false) => break,
                Ok(true) => {}
                Err(e) => assert!(e.class == ErrorClass::Transient, "{e}"),
            }
        }
        let waiting = &self.position.as_ref().expect("it was read")["prepared"];
        assert!(waiting.is_null(), "{waiting} was decided or lost long ago");
        let Some(mut db) = client(self.database) else { return };
        for (table, copy) in TABLES.iter().zip(&self.rows) {
            let Ok(now) = rows(&mut db, &format!("SELECT * FROM {table}")) else { return };
            let text = |c: &Cell| match c {
                Cell::Int(v) => Some(v.to_string()),
                Cell::Text(v) => Some(v.clone()),
                Cell::Null => None,
                other => panic!("{other:?}"),
            };
            let mut copy: Vec<Vec<_>> =
                copy.values().map(|r| r.iter().map(text).collect()).collect();
            let mut now = now;
            copy.sort();
            now.sort();
            assert_eq!(copy.len(), now.len(), "rows of {table}");
            for (copy, now) in copy.iter().zip(&now) {
                assert_eq!(copy, now, "{table}");
            }
        }
        self.hits.checks.fetch_add(1, SeqCst);
    }
}

fn docker(arguments: &[&str]) {
    let done = Command::new("docker").args(arguments).output().unwrap();
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
}

#[test]
fn changes_survive_kills() {
    let rounds: u32 = std::env::var("ELVER_KILL_ROUNDS").map_or(10, |n| n.parse().unwrap());
    let container = std::env::var("ELVER_KILL_SERVER").ok();
    let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    let seed = started.as_nanos() as u64 | 1;
    println!("seed {seed}");
    let db = Database::new();
    db.run(
        "CREATE TABLE a (id int PRIMARY KEY, v int NOT NULL, w varchar(300));\n\
         CREATE TABLE b (k varchar(20) PRIMARY KEY, n int, v text)",
    );
    let accounts: Vec<_> = (0..300).map(|i| format!("({i}, 100, '')")).collect();
    db.run(&format!("INSERT INTO a VALUES {}", accounts.join(",")));

    let (turn, stop, written) = (RwLock::new(()), AtomicBool::new(false), AtomicU64::new(0));
    let (hits, killed) = (Hits::default(), AtomicU32::new(0));
    let deadline = Instant::now() + LIMIT;
    /// Also when a test fails.
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    std::thread::scope(|scope| {
        for writer in 0..3 {
            let (db, turn, stop, written) = (&db, &turn, &stop, &written);
            let seed = seed.wrapping_mul(2 * writer + 3) | 1;
            scope.spawn(move || write(&db.name, seed, turn, stop, written));
        }
        for n in 0..FOLLOWERS {
            let (db, hits, turn, stop) = (&db, &hits, &turn, &stop);
            let (container, killed) = (&container, &killed);
            scope.spawn(move || {
                let _stop = Stop(stop);
                let mut random = Random(seed.wrapping_mul(2 * n + 101) | 1);
                let mut copy = Follower {
                    database: &db.name,
                    config: db.settings(),
                    position: None,
                    rows: Default::default(),
                    took: Duration::from_millis(200),
                    hits,
                };
                let mut step = 0;
                while !stop.load(SeqCst) {
                    step += 1;
                    let kill = container.is_none() && random.below(3) > 0;
                    copy.step(&mut random, kill);
                    if container.is_none() {
                        // Kills that came too late do not count.
                        killed.store(hits.copies.load(SeqCst) + hits.changes.load(SeqCst), SeqCst);
                    }
                    if step % 25 == 0 {
                        let _alone = turn.write().unwrap();
                        settle(&db.name);
                        copy.check();
                        // Another first copy.
                        if random.below(2) == 0 {
                            copy.position = None;
                        }
                    }
                    let is_late = Instant::now() > deadline;
                    if container.is_none() && (killed.load(SeqCst) >= rounds || is_late) {
                        break;
                    }
                }
                let _alone = turn.write().unwrap();
                settle(&db.name);
                copy.check();
            });
        }
        if let Some(container) = &container {
            let _stop = Stop(&stop);
            let mut random = Random(seed.wrapping_mul(7) | 1);
            while killed.load(SeqCst) < rounds && Instant::now() < deadline && !stop.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(500 + random.below(1500)));
                docker(&["kill", container]);
                docker(&["start", container]);
                killed.fetch_add(1, SeqCst);
                // Until somebody got through again.
                let reads = hits.reads.load(SeqCst);
                let limit = Instant::now() + Duration::from_secs(60);
                while hits.reads.load(SeqCst) < reads + 2 && !stop.load(SeqCst) {
                    assert!(Instant::now() < limit, "nobody gets through any more");
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
    });
    let [copies, changes, reads, checks] =
        [&hits.copies, &hits.changes, &hits.reads, &hits.checks].map(|n| n.load(SeqCst));
    println!(
        "{} kills, which hit {copies} first copies and {changes} reads of changes; {reads} reads \
         went well with {} rows, of {} transactions; {checks} comparisons",
        killed.load(SeqCst),
        hits.rows.load(SeqCst),
        written.load(SeqCst),
    );
    assert!(copies + changes > rounds / 4 && checks > 0, "too few were hit");
}
