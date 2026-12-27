//! Kills the connector, or the server, at random moments of loads on every path into a table, and
//! compares the rows with those that an unbroken load would have left.
//!
//! `ELVER_KILL_ROUNDS` says how often each path is hit. `ELVER_KILL_SERVER` names the container of
//! the test server, which is then killed instead of the connector.

mod support;

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::stream_load;
use elver_testkit::peer::Feed;
use elver_testkit::{lock, lookup};
use mysql::prelude::Queryable;
use mysql::{Conn, OptsBuilder};
use serde_json::json;
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use support::*;
use WriteMode::{Append, Merge, Replace};

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// What a target is before the first load.
#[derive(Clone, Copy, PartialEq)]
enum Before {
    /// Every load makes a new one.
    New,
    Plain,
    /// It cannot be swapped with another.
    Fixed,
}

struct Path {
    name: &'static str,
    mode: WriteMode,
    targets: &'static [Before],
    chunks: u32,
}

const PATHS: &[Path] = {
    use Before::*;
    const fn path(
        name: &'static str,
        mode: WriteMode,
        targets: &'static [Before],
        chunks: u32,
    ) -> Path {
        Path { name, mode, targets, chunks }
    }
    &[
        path("append", Append, &[Plain], 1),
        path("append, new table", Append, &[New], 1),
        path("append, two tables", Append, &[Plain, Plain], 1),
        path("append, one of two new", Append, &[Plain, New], 1),
        path("append, chunks", Append, &[Plain], 3),
        path("replace", Replace, &[Plain], 1),
        path("replace, two tables", Replace, &[Plain, Plain], 1),
        path("replace, in place", Replace, &[Fixed], 1),
        path("replace, one of two in place", Replace, &[Plain, Fixed], 1),
        path("replace, chunks", Replace, &[Plain], 3),
        path("merge", Merge, &[Plain], 1),
        path("merge, new table", Merge, &[New], 1),
        path("merge, chunks", Merge, &[Plain, Plain], 3),
    ]
};

type Rows = BTreeMap<i64, String>;

/// How often a path was hit, and where.
#[derive(Default)]
struct Hits {
    loading: AtomicU32,
    committing: AtomicU32,
    /// Of those hits while committing, the ones that turned out to be committed.
    committed: AtomicU32,
    runs: AtomicU32,
}

struct Worker<'a> {
    path: &'a Path,
    random: Random,
    hits: &'a Hits,
    /// `None` if the connector is killed.
    server: Option<&'a Server>,
    bit: u64,
    database: String,
    databases: u32,
    /// What each target must hold.
    model: Vec<Rows>,
    /// How long the last loads and commits took.
    times: [Duration; 2],
}

/// Where all paths meet before the server is killed.
#[derive(Default)]
struct Server {
    /// A bit for each path that waits.
    waiting: AtomicU64,
    rounds: AtomicU32,
    /// When the next kill is due.
    due: Mutex<Option<Instant>>,
    stop: AtomicBool,
    /// Loads as small and as many as possible, without waiting for each other.
    storm: bool,
}

impl Server {
    /// Starts a load so that the kill hits it somewhere, if it takes that long.
    fn wait(&self, bit: u64, before: Duration) {
        let round = self.rounds.load(SeqCst);
        self.waiting.fetch_or(bit, SeqCst);
        if self.storm {
            return;
        }
        while self.rounds.load(SeqCst) == round {
            if self.stop.load(SeqCst) {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let due = self.due.lock().unwrap().expect("it was just set");
        std::thread::sleep(due.saturating_duration_since(Instant::now()).saturating_sub(before));
    }

    fn kill(&self, container: &str, rounds: u32, all: u64, failed: impl Fn() -> bool) {
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        let deadline = Instant::now() + LIMIT;
        for _ in 0..rounds {
            while self.waiting.load(SeqCst) != all && !failed() {
                std::thread::sleep(Duration::from_millis(5));
            }
            if failed() || Instant::now() > deadline {
                break;
            }
            if self.storm {
                std::thread::sleep(Duration::from_millis(random.below(500)));
            }
            self.waiting.store(0, SeqCst);
            let due = Instant::now() + Duration::from_secs(1);
            *self.due.lock().unwrap() = Some(due);
            self.rounds.fetch_add(1, SeqCst);
            if !self.storm {
                // Docker takes a while.
                std::thread::sleep(due - Instant::now() - Duration::from_millis(70));
            }
            docker(&["kill", container]);
            docker(&["start", container]);
        }
        self.stop.store(true, SeqCst);
    }
}

/// Short enough for a limit of ten minutes.
const LIMIT: Duration = Duration::from_secs(500);

/// `None` as long as the server cannot be reached.
fn client() -> Option<Conn> {
    let (host, port, user, password) = address();
    let set = "SET NAMES utf8mb4, sql_mode = 'ANSI_QUOTES', lock_wait_timeout = 30";
    let options = OptsBuilder::new()
        .ip_or_hostname(Some(host))
        .tcp_port(port)
        .user(Some(user))
        .pass(Some(password))
        .prefer_socket(false)
        .tcp_connect_timeout(Some(Duration::from_secs(2)))
        .init(vec![set]);
    Conn::new(options).ok()
}

/// Runs statements until all of them worked at once.
fn insist(mut statements: impl FnMut() -> Vec<String>) {
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut last = String::new();
    while Instant::now() < deadline {
        if let Some(mut client) = client() {
            match statements().iter().try_for_each(|s| client.query_drop(s)) {
                Ok(()) => return,
                Err(e) => last = e.to_string(),
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("the server did not come back: {last}");
}

/// Errors that a broken connection explains. Anything else is a mistake.
fn explained(e: &Error) -> bool {
    matches!(e.class, ErrorClass::Transient | ErrorClass::CommitUnknown)
        || e.message.contains("connector")
}

impl Worker<'_> {
    fn name(&self, target: usize, run: u32) -> String {
        match self.path.targets[target] {
            Before::New => format!("t{target}_{run}"),
            _ => format!("t{target}"),
        }
    }

    fn reset(&mut self) {
        let old = std::mem::take(&mut self.database);
        let targets = self.path.targets.iter().enumerate();
        let targets: Vec<_> = targets.filter(|(_, b)| **b != Before::New).collect();
        self.model = vec![Rows::new(); self.path.targets.len()];
        for (i, _) in &targets {
            self.model[*i] = [(-1, "old".into()), (3, "old".into())].into();
        }
        let key = if self.path.mode == Merge { "PRIMARY KEY" } else { "" };
        insist(|| {
            // MySQL does not take the name of one that was half made when it was killed.
            self.databases += 1;
            let db = format!("elver_kills_{}_{}_{}", std::process::id(), self.bit, self.databases);
            let mut all = vec![format!("CREATE DATABASE {db}")];
            for (i, before) in &targets {
                all.push(format!("CREATE TABLE {db}.t{i} (id bigint {key}, v longtext)"));
                all.push(format!("INSERT INTO {db}.t{i} VALUES (-1, 'old'), (3, 'old')"));
                if **before == Before::Fixed {
                    all.push(format!(
                        "CREATE TRIGGER {db}.g{i} BEFORE INSERT ON {db}.t{i} \
                         FOR EACH ROW SET new.v = new.v"
                    ));
                }
            }
            self.database = db;
            all
        });
        drop_database(&old);
    }

    /// The rows of one load: for each chunk and target.
    fn rows(&mut self, run: u32) -> Vec<Vec<Rows>> {
        let mode = self.path.mode;
        let mut next = i64::from(run) * 100_000 + 10;
        // The server is not killed as precisely, so that takes larger loads.
        let (least, most) = match self.server {
            Some(server) if server.storm => (1, 5),
            Some(_) => (10_000, 15_000),
            None => (1, 1500),
        };
        let mut one = |random: &mut Random| {
            let rows = least + random.below(most - least);
            let row = |random: &mut Random| {
                next += 1;
                let id = if mode == Merge { random.below(2 * most) as i64 } else { next };
                (id, format!("run {run}, {id}: {}", "x".repeat(random.below(200) as usize)))
            };
            let mut row = row;
            (0..rows).map(|_| row(random)).collect::<Rows>()
        };
        let targets = self.path.targets.len();
        (0..self.path.chunks)
            .map(|_| (0..targets).map(|_| one(&mut self.random)).collect())
            .collect()
    }

    /// What must be there after so many chunks of a load.
    fn after(&self, chunks: &[Vec<Rows>], done: usize) -> Vec<Rows> {
        let mut now: Vec<_> = self.model.clone();
        for (i, rows) in now.iter_mut().enumerate() {
            if self.path.targets[i] == Before::New {
                rows.clear();
            }
            if self.path.mode == Replace {
                // The others wait for the last chunk.
                if done < chunks.len() {
                    continue;
                }
                rows.clear();
            }
            chunks[..done].iter().for_each(|c| rows.extend(c[i].clone()));
        }
        now
    }

    /// `false` if the server went away.
    fn compare(&self, run: u32, expected: &[Rows], what: &str) -> bool {
        let Some(mut client) = client() else { return false };
        for (i, expected) in expected.iter().enumerate() {
            let name = self.name(i, run);
            let sql = format!("SELECT id, v FROM {}.{name} ORDER BY id", self.database);
            let found = match client.query::<(i64, String), _>(sql) {
                Ok(found) => found,
                // No such table.
                Err(mysql::Error::MySqlError(e)) if e.code == 1146 => {
                    assert!(self.path.targets[i] == Before::New, "{what}: {name} is gone");
                    vec![]
                }
                Err(_) => return false,
            };
            let same = found.iter().map(|(k, v)| (k, v)).eq(expected);
            let ids = |mut ids: Vec<i64>| {
                ids.truncate(5);
                ids
            };
            assert!(
                same,
                "{what}: {name} has {} rows instead of {}; {:?} instead of {:?}",
                found.len(),
                expected.len(),
                ids(found.iter().map(|r| r.0).collect()),
                ids(expected.keys().copied().collect()),
            );
        }
        true
    }

    /// One load, repeated as the runner does until it is done.
    fn run(&mut self, run: u32) {
        let chunks = self.rows(run);
        let id = format!("run-{run}");
        let deadline = Instant::now() + Duration::from_secs(180);
        // The chunks that were there when a commit was hit.
        let mut hit_in_commit = None;
        // One hit per load.
        let mut kill = true;
        loop {
            assert!(Instant::now() < deadline, "{}: does not get done", self.path.name);
            let bulk = if self.random.below(4) == 0 { "insert" } else { "auto" };
            let config = json!({ "url": format!("{}/{}", server(), self.database), "bulk": bulk });
            let sink = match try_connector(Role::Sink, &config) {
                Ok(sink) => sink,
                Err(e) => panic!("{e}"),
            };
            let names: Vec<_> = (0..self.path.targets.len()).map(|i| self.name(i, run)).collect();
            let streams: Vec<_> = names.iter().map(|n| stream(n)).collect();
            let found = lock(&sink, &streams, &id).and_then(|status| {
                let mut done = 0;
                while done < chunks.len() && lookup(&sink, &id, done as u32)?.is_some() {
                    done += 1;
                }
                Ok((status, done))
            });
            let (status, done) = match found {
                Ok(found) => found,
                Err(e) => {
                    assert!(explained(&e), "{}: {e}", self.path.name);
                    std::thread::sleep(Duration::from_millis(50));
                    continue;
                }
            };
            let what = format!("{}, {id}, {done} chunks done, {bulk}", self.path.name);
            if !self.compare(run, &self.after(&chunks, done), &what) {
                continue;
            }
            if let Some(before) = hit_in_commit.take() {
                self.hits.committed.fetch_add(u32::from(done > before), SeqCst);
            }
            if done == chunks.len() {
                self.model = self.after(&chunks, done);
                self.hits.runs.fetch_add(1, SeqCst);
                return;
            }
            let (committing, committed) = (AtomicBool::new(false), AtomicU32::new(0));
            // Half of the kills are for the short time of the commit.
            let late = self.random.below(2) == 0;
            let most = self.times[usize::from(late)].as_micros() as u64 * 11 / 10 + 100;
            let delay = Duration::from_micros(self.random.below(most));
            if let Some(server) = self.server.filter(|_| kill) {
                let before = if late { self.times[0].saturating_sub(delay) } else { delay };
                server.wait(self.bit, before);
            }
            let start = Instant::now();
            let ended = AtomicBool::new(false);
            let result = std::thread::scope(|scope| {
                if kill && self.server.is_none() {
                    scope.spawn(|| {
                        while late && !committing.load(SeqCst) && !ended.load(SeqCst) {
                            std::thread::sleep(Duration::from_micros(20));
                        }
                        std::thread::sleep(delay);
                        sink.kill();
                    });
                }
                let result = self.load(
                    &sink,
                    &names,
                    &status,
                    &chunks[done..],
                    done as u32,
                    (&committing, &committed),
                );
                ended.store(true, SeqCst);
                result
            });
            match result {
                Ok(took) => {
                    self.times = [start.elapsed(), took];
                    kill = false;
                }
                Err(e) => {
                    assert!(explained(&e), "{what}: {e}");
                    kill = false;
                    // Those of this attempt that went well count as seen.
                    let hit = if committing.load(SeqCst) {
                        hit_in_commit = Some(done + committed.load(SeqCst) as usize);
                        &self.hits.committing
                    } else {
                        &self.hits.loading
                    };
                    hit.fetch_add(1, SeqCst);
                }
            }
        }
    }

    /// The rest of a load. Tells how long the last commit took.
    fn load(
        &self,
        sink: &Client,
        names: &[String],
        status: &[TargetStatus],
        chunks: &[Vec<Rows>],
        first: u32,
        (committing, committed): (&AtomicBool, &AtomicU32),
    ) -> Result<Duration> {
        let lanes = Lanes::new();
        let key: &[&str] = if self.path.mode == Merge { &["id"] } else { &[] };
        let columns = [("id", ColumnType::Int64), ("v", ColumnType::Text)];
        let tables: Vec<_> = names.iter().map(|n| TableDef::new(n, &columns, key)).collect();
        let loads = tables.iter().zip(status).map(|(t, s)| stream_load(t, self.path.mode, s));
        sink.call(Request::Prepare { streams: loads.collect::<Result<_>>()? })?;
        let mut took = Duration::ZERO;
        for (n, chunk) in chunks.iter().enumerate() {
            let number = first + n as u32;
            let mut streams = vec![];
            for (i, rows) in chunk.iter().enumerate() {
                let rows: Vec<Row> =
                    rows.iter().map(|(id, v)| vec![Cell::Int(*id), Cell::text(v)]).collect();
                // Two lanes at once.
                let (one, two) = rows.split_at(rows.len() / 3);
                let lane = |partition: u32, rows: &[Row]| -> Result<()> {
                    let lane = lanes.next();
                    sink.call(Request::BindLane { lane: lane.clone() })?;
                    let slot = Slot { stream: i as u32, partition, chunk: number };
                    let waiting = sink.send(Request::WriteLane { lane: lane.clone(), slot })?;
                    let fed = Feed::connect(&lane, &tables[i].schema).and_then(|mut feed| {
                        feed.send(rows)?;
                        feed.finish()
                    });
                    waiting.wait()?;
                    fed.map(drop)
                };
                lane(0, one)?;
                lane(1, two)?;
                let state = json!({ "chunk": number });
                streams.push(StreamCommit { staged_rows: rows.len() as u64, state });
            }
            committing.store(true, SeqCst);
            let start = Instant::now();
            let last = number + 1 == self.path.chunks;
            sink.call(Request::Commit(CommitSpec { chunk: number, last, streams }))?;
            took = start.elapsed();
            committing.store(false, SeqCst);
            committed.fetch_add(1, SeqCst);
        }
        Ok(took)
    }

    /// Nothing is left behind once the next run has had the lock.
    fn finish(&self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            assert!(Instant::now() < deadline, "{}: cannot clean up", self.path.name);
            let config = json!({ "url": format!("{}/{}", server(), self.database) });
            let sink = connector(Role::Sink, &config);
            let streams: Vec<_> =
                (0..self.path.targets.len()).map(|i| stream(&format!("t{i}"))).collect();
            if lock(&sink, &streams, "last").is_ok() && self.path.targets[0] != Before::New {
                let sql = format!(
                    "SELECT count(*) FROM information_schema.tables \
                     WHERE table_schema = '{}' AND LEFT(table_name, 7) = '_elver_'",
                    self.database
                );
                if let Some(left) = client().and_then(|mut c| c.query_first::<u32, _>(sql).ok()) {
                    assert!(left.unwrap() <= 1, "{}: {left:?} tables are left", self.path.name);
                    return;
                }
            } else if self.path.targets[0] == Before::New {
                return;
            }
        }
    }
}

/// As far as that works.
fn drop_database(name: &str) {
    if let Some(mut client) = client().filter(|_| !name.is_empty()) {
        let _ = client.query_drop(format!("DROP DATABASE IF EXISTS {name}"));
    }
}

fn docker(arguments: &[&str]) {
    let done = Command::new("docker").args(arguments).output().unwrap();
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
}

fn rounds() -> u32 {
    std::env::var("ELVER_KILL_ROUNDS").map_or(5, |n| n.parse().unwrap())
}

#[test]
fn every_path_survives_kills() {
    let container = std::env::var("ELVER_KILL_SERVER").ok();
    let hits = series(&PATHS.iter().collect::<Vec<_>>(), container.as_deref(), false);
    assert!(hits.iter().all(|hit| *hit > rounds() / 4), "a path was not hit");
}

/// Many swaps at once, so that the server dies in the middle of some.
#[test]
fn renames_survive_kills_of_the_server() {
    let Ok(container) = std::env::var("ELVER_KILL_SERVER") else { return };
    let swaps = ["append, new table", "replace", "replace, two tables", "merge, new table"];
    let paths: Vec<_> = PATHS.iter().filter(|p| swaps.contains(&p.name)).collect();
    series(&paths.repeat(4), Some(&container), true);
}

/// Loads on all of these paths at once. Tells how often each was hit.
fn series(paths: &[&Path], container: Option<&str>, storm: bool) -> Vec<u32> {
    let rounds = rounds();
    let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    let seed = started.as_nanos() as u64 | 1;
    println!("seed {seed}");
    let deadline = Instant::now() + LIMIT;
    let hits: Vec<_> = paths.iter().map(|_| Hits::default()).collect();
    let server = Server { storm, ..Server::default() };
    let hit = |h: &Hits| h.loading.load(SeqCst) + h.committing.load(SeqCst);
    std::thread::scope(|scope| {
        let mut workers = vec![];
        for (i, (path, hits)) in paths.iter().zip(&hits).enumerate() {
            let server = container.map(|_| &server);
            workers.push(scope.spawn(move || {
                let mut worker = Worker {
                    path,
                    random: Random(seed.wrapping_mul(2 * i as u64 + 1) | 1),
                    hits,
                    server,
                    bit: 1 << i,
                    database: String::new(),
                    databases: 0,
                    model: vec![],
                    times: [Duration::from_millis(100); 2],
                };
                let mut run = 0;
                while match server {
                    Some(server) => !server.stop.load(SeqCst),
                    None => hit(hits) < rounds && Instant::now() < deadline,
                } {
                    // So that comparing stays quick.
                    if run % 8 == 0 {
                        worker.reset();
                    }
                    worker.run(run);
                    run += 1;
                }
                worker.finish();
                drop_database(&worker.database);
            }));
        }
        if let Some(container) = container {
            let all = (1 << paths.len()) - 1;
            server.kill(container, rounds, all, || workers.iter().any(|w| w.is_finished()));
        }
    });
    for (path, h) in paths.iter().zip(&hits) {
        let [loading, committing, committed, runs] =
            [&h.loading, &h.committing, &h.committed, &h.runs].map(|n| n.load(SeqCst));
        println!(
            "{:<30} hit {:>4}: {loading} loading, {committing} committing ({committed} of them \
             committed); {runs} loads",
            path.name,
            hit(h),
        );
    }
    hits.iter().map(hit).collect()
}
