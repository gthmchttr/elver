//! The local database: a record of what happened. Losing it never makes a load wrong, because the
//! destination keeps its own state and receipts.

use crate::failure::{Changed, Failure};
use elver_protocol::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const VERSION: i64 = 1;
/// How many runs of each pipeline are remembered.
const RUNS: u32 = 200;
const SCHEMA: &str = "
CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    pipeline TEXT NOT NULL,
    status TEXT NOT NULL,       -- running, succeeded, failed, cancelled, interrupted,
                                -- following, stopped
    started_at INTEGER NOT NULL, -- milliseconds since 1970
    finished_at INTEGER,
    error TEXT                  -- only if it failed as a whole
);
CREATE INDEX runs_by_pipeline ON runs (pipeline, started_at);
CREATE TABLE streams (
    run_id TEXT NOT NULL REFERENCES runs,
    target TEXT NOT NULL,
    source TEXT NOT NULL,
    read_mode TEXT NOT NULL,
    write_mode TEXT NOT NULL,
    status TEXT NOT NULL,       -- loaded, up_to_date, nothing_new (but rows wait), failed
    rows INTEGER NOT NULL,
    rejected INTEGER NOT NULL,
    commits INTEGER NOT NULL,
    retries INTEGER NOT NULL,
    error TEXT,
    changed TEXT,               -- as JSON
    next TEXT,
    PRIMARY KEY (run_id, target)
);
-- Written before each commit and settled after it, so none is ever forgotten.
CREATE TABLE commits (
    session TEXT NOT NULL,      -- what the destination calls the run
    chunk INTEGER NOT NULL,
    target TEXT NOT NULL,
    pipeline TEXT NOT NULL,
    run_id TEXT NOT NULL,
    status TEXT NOT NULL,       -- pending, committed, not_committed, unknown
    rows INTEGER NOT NULL,
    last INTEGER NOT NULL,      -- no more chunks follow
    state TEXT NOT NULL,        -- cursor or position, as stored in the destination
    at INTEGER NOT NULL,
    PRIMARY KEY (session, chunk, target)
);
CREATE INDEX commits_by_target ON commits (pipeline, target, status);
";

pub struct Store {
    db: Connection,
    dir: PathBuf,
}

/// Held for a whole run. The system frees it if the process dies.
pub(crate) struct PipelineLock(File);

impl Drop for PipelineLock {
    fn drop(&mut self) {
        // Closing the file is not enough: a process that another thread is just starting briefly
        // holds a copy of it.
        let _ = self.0.unlock();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRecord {
    pub id: String,
    pub pipeline: String,
    /// `running`, `succeeded`, `failed`, `cancelled`, or `interrupted` if it was killed. A run that
    /// follows has a record for each round that did something. Its newest is `following`, which has
    /// not done anything yet, and `stopped` once it was asked to stop.
    pub status: String,
    /// Milliseconds since 1970.
    pub started_at: i64,
    /// While `following`, when it last looked for something new.
    pub finished_at: Option<i64>,
    /// Why it failed as a whole, or what is in the way while `following`. Failures of single
    /// streams are in [`StreamRecord`].
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecord {
    pub target: String,
    pub source: String,
    pub read: String,
    pub write: String,
    pub status: String,
    pub rows: u64,
    pub rejected: u64,
    pub commits: u64,
    pub retries: u64,
    pub error: Option<String>,
    pub changed: Option<Changed>,
    pub next: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRecord {
    pub session: String,
    pub chunk: u32,
    pub target: String,
    pub run_id: String,
    pub status: String,
    pub rows: u64,
    /// Cursor or position, as JSON.
    pub state: String,
    pub at: i64,
}

/// How a commit ended, as far as anyone will ever know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Committed,
    NotCommitted,
    /// The target commits [at most once](elver_protocol::TargetStatus::at_most_once).
    Unknown,
}

impl Outcome {
    pub fn known(committed: bool) -> Self {
        if committed {
            Self::Committed
        } else {
            Self::NotCommitted
        }
    }
}

pub(crate) struct NewCommit<'a> {
    pub session: &'a str,
    pub chunk: u32,
    pub last: bool,
    pub pipeline: &'a str,
    pub run_id: &'a str,
    /// Target, rows and state.
    pub targets: Vec<(String, u64, String)>,
}

fn failed(what: &str) -> impl Fn(rusqlite::Error) -> Error + '_ {
    move |e| Error::fatal(format!("local database: {what}: {e}"))
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

impl Store {
    /// Opens or creates the database at `path`. Several processes may use it at once.
    pub fn open(path: &Path) -> Result<Self> {
        let dir = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        std::fs::create_dir_all(dir)
            .map_err(|e| Error::from(e).context(format!("creating {}", dir.display())))?;
        let open = || {
            let mut db = Connection::open(path)?;
            db.busy_timeout(Duration::from_secs(15))?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if version == 0 {
                tx.execute_batch(SCHEMA)?;
                tx.pragma_update(None, "user_version", VERSION)?;
            }
            tx.commit()?;
            Ok((db, version))
        };
        let shown = path.display();
        let (db, version) = open().map_err(|e: rusqlite::Error| {
            Error::config(format!(
                "cannot use the local database {shown}: {e}. If it is damaged, delete it: only \
                 the history is lost, and the next run is still correct"
            ))
        })?;
        if version != 0 && version != VERSION {
            return Err(Error::config(format!(
                "the local database {shown} was made by another version of Elver (format \
                 {version}, not {VERSION}). Delete it, or use another: only the history is lost"
            )));
        }
        Ok(Self { db, dir: dir.into() })
    }

    fn lock_path(&self, pipeline: &str) -> PathBuf {
        let safe = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
        let name: String = pipeline
            .chars()
            .map(|c| if safe(c) { c.to_string() } else { format!("%{:x}.", c as u32) })
            .collect();
        self.dir.join(format!("{name}.lock"))
    }

    pub(crate) fn lock(&self, pipeline: &str) -> Result<PipelineLock> {
        let path = self.lock_path(pipeline);
        let context = |e: std::io::Error| Error::from(e).context(format!("locking {path:?}"));
        let file = File::create(&path).map_err(context)?;
        let until = Instant::now() + Duration::from_millis(200);
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(PipelineLock(file)),
                // Someone may only be looking whether it runs, which takes no time.
                Err(TryLockError::WouldBlock) if Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(TryLockError::WouldBlock) => {
                    let why = format!("pipeline {pipeline:?} is already running");
                    return Err(Error::config(why));
                }
                Err(TryLockError::Error(e)) => return Err(context(e)),
            }
        }
    }

    fn is_running(&self, pipeline: &str) -> bool {
        // Shared, so that several may look at once.
        let held = |f: File| matches!(f.try_lock_shared(), Err(TryLockError::WouldBlock));
        File::open(self.lock_path(pipeline)).is_ok_and(held)
    }

    /// Every pipeline that ever ran, the latest first.
    pub fn pipelines(&self) -> Result<Vec<String>> {
        let run = || {
            let mut q = self.db.prepare(
                "SELECT pipeline FROM runs GROUP BY pipeline ORDER BY max(started_at) DESC",
            )?;
            let names = q.query_map([], |r| r.get(0))?;
            names.collect::<rusqlite::Result<_>>()
        };
        run().map_err(failed("reading runs"))
    }

    /// Forgets old runs and their commits, but nothing that a later run or [`Self::latest_commits`]
    /// asks for: commits without a known outcome, and the newest of each target. Needs the
    /// pipeline's lock.
    pub(crate) fn prune(&mut self, pipeline: &str) -> Result<()> {
        let old = "(SELECT id FROM runs WHERE pipeline = ?1 \
                   ORDER BY started_at DESC, rowid DESC LIMIT -1 OFFSET ?2)";
        // By the order they were written in, since clocks may jump.
        let newest = "(SELECT max(rowid) FROM commits WHERE pipeline = ?1 AND \
                      status = 'committed' GROUP BY target)";
        // One that follows may commit for months without anything new.
        let rounds = "(SELECT id FROM runs WHERE pipeline = ?1 AND status = 'following')";
        let mut run = || {
            let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                &format!(
                    "DELETE FROM commits WHERE pipeline = ?1 AND status != 'pending' \
                     AND (run_id IN {old} OR run_id IN {rounds}) AND rowid NOT IN {newest}"
                ),
                params![pipeline, RUNS],
            )?;
            // States can be large, and only the newest is ever shown.
            tx.execute(
                &format!(
                    "UPDATE commits SET state = 'null' WHERE pipeline = ?1 AND state != 'null' \
                     AND status != 'pending' AND rowid NOT IN {newest}"
                ),
                params![pipeline],
            )?;
            tx.execute(
                &format!("DELETE FROM streams WHERE run_id IN {old}"),
                params![pipeline, RUNS],
            )?;
            tx.execute(&format!("DELETE FROM runs WHERE id IN {old}"), params![pipeline, RUNS])?;
            tx.commit()
        };
        run().map_err(failed("forgetting old runs"))
    }

    /// Needs the pipeline's lock, which proves that no earlier run is still going.
    pub(crate) fn start_run(&self, run_id: &str, pipeline: &str) -> Result<()> {
        let run = || {
            self.db.execute(
                "UPDATE runs SET status = 'interrupted' WHERE pipeline = ? AND status IN \
                 ('running', 'following')",
                [pipeline],
            )?;
            self.db.execute(
                "INSERT INTO runs VALUES (?, ?, 'running', ?, NULL, NULL)",
                params![run_id, pipeline, now()],
            )
        };
        run().map(drop).map_err(failed("recording the start"))
    }

    /// A run that follows has looked, and there was nothing new. `trouble` is what kept it from
    /// looking.
    pub(crate) fn looked(&self, run_id: &str, trouble: Option<&str>) -> Result<()> {
        self.finish_run(run_id, "following", trouble)
    }

    pub(crate) fn finish_run(&self, run_id: &str, status: &str, error: Option<&str>) -> Result<()> {
        let sql = "UPDATE runs SET status = ?, finished_at = ?, error = ? WHERE id = ?";
        let done = self.db.execute(sql, params![status, now(), error, run_id]);
        done.map(drop).map_err(failed("recording the end"))
    }

    pub(crate) fn finish_stream(&self, run_id: &str, s: &StreamRecord) -> Result<()> {
        let changed = s.changed.as_ref().map(|c| serde_json::to_string(c).expect("serializable"));
        let done = self.db.execute(
            "INSERT OR REPLACE INTO streams VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                run_id,
                s.target,
                s.source,
                s.read,
                s.write,
                s.status,
                s.rows as i64,
                s.rejected as i64,
                s.commits as i64,
                s.retries as i64,
                s.error,
                changed,
                s.next
            ],
        );
        done.map(drop).map_err(failed("recording a stream"))
    }

    pub(crate) fn begin_commit(&mut self, c: &NewCommit) -> Result<()> {
        let mut run = || {
            let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for (target, rows, state) in &c.targets {
                tx.execute(
                    "INSERT INTO commits VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?)",
                    params![
                        c.session,
                        c.chunk,
                        target,
                        c.pipeline,
                        c.run_id,
                        *rows as i64,
                        c.last,
                        state,
                        now()
                    ],
                )?;
            }
            tx.commit()
        };
        run().map_err(failed("recording a commit"))
    }

    pub(crate) fn settle(&self, session: &str, chunk: u32, how: Outcome) -> Result<()> {
        let status = match how {
            Outcome::Committed => "committed",
            Outcome::NotCommitted => "not_committed",
            Outcome::Unknown => "unknown",
        };
        let sql = "UPDATE commits SET status = ?, at = ? WHERE session = ? AND chunk = ?";
        let done = self.db.execute(sql, params![status, now(), session, chunk]);
        done.map(drop).map_err(failed("recording a commit"))
    }

    /// Commits whose outcome was never recorded, with their targets.
    pub(crate) fn pending(&self, pipeline: &str) -> Result<Vec<(String, u32, Vec<String>)>> {
        let run = || {
            let mut q = self.db.prepare(
                "SELECT session, chunk, target FROM commits
                 WHERE pipeline = ? AND status = 'pending' ORDER BY session, chunk, target",
            )?;
            let mut out: Vec<(String, u32, Vec<String>)> = vec![];
            let mut rows = q.query([pipeline])?;
            while let Some(r) = rows.next()? {
                let (session, chunk, target) = (r.get(0)?, r.get(1)?, r.get(2)?);
                match out.last_mut() {
                    Some(c) if c.0 == session && c.1 == chunk => c.2.push(target),
                    _ => out.push((session, chunk, vec![target])),
                }
            }
            Ok(out)
        };
        run().map_err(failed("reading commits"))
    }

    /// The session of the newest commit, if more chunks should have followed. Only a hint: the
    /// destination decides whether it can be continued.
    pub(crate) fn unfinished(&self, pipeline: &str, target: &str) -> Result<Option<String>> {
        let sql = "SELECT session, last FROM commits WHERE pipeline = ? AND target = ? AND \
                   status != 'not_committed' ORDER BY rowid DESC LIMIT 1";
        let read = |r: &rusqlite::Row| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?));
        let newest = self.db.query_row(sql, [pipeline, target], read).optional();
        let newest = newest.map_err(failed("reading commits"))?;
        Ok(newest.filter(|(_, last)| !last).map(|(session, _)| session))
    }

    pub(crate) fn loaded_before(&self, pipeline: &str, target: &str) -> Result<bool> {
        let sql = "SELECT 1 FROM commits WHERE pipeline = ? AND target = ? AND \
                   status = 'committed' LIMIT 1";
        let found = self.db.query_row(sql, [pipeline, target], |_| Ok(())).optional();
        found.map(|f| f.is_some()).map_err(failed("reading commits"))
    }

    /// Other pipelines that loaded a target of this name, the latest first. It need not be in the
    /// same destination.
    pub(crate) fn other_loaders(&self, pipeline: &str, target: &str) -> Result<Vec<String>> {
        let run = || {
            let mut q = self.db.prepare(
                "SELECT pipeline FROM commits WHERE target = ? AND pipeline != ? AND \
                 status = 'committed' GROUP BY pipeline ORDER BY max(rowid) DESC",
            )?;
            let names = q.query_map([target, pipeline], |r| r.get(0))?;
            names.collect::<rusqlite::Result<_>>()
        };
        run().map_err(failed("reading commits"))
    }

    /// The newest runs of a pipeline, latest first.
    pub fn runs(&self, pipeline: &str, limit: u32) -> Result<Vec<RunRecord>> {
        let runs = self.recorded(pipeline, limit)?;
        let live = |r: &RunRecord| ["running", "following"].contains(&&*r.status);
        if !runs.iter().any(live) || self.is_running(pipeline) {
            return Ok(runs);
        }
        // Read again, because it may have ended in between. It would have said so before letting go
        // of the lock, so now whatever still claims to run was killed.
        let mut runs = self.recorded(pipeline, limit)?;
        for run in runs.iter_mut().filter(|r| live(r)) {
            run.status = "interrupted".into();
        }
        Ok(runs)
    }

    fn recorded(&self, pipeline: &str, limit: u32) -> Result<Vec<RunRecord>> {
        let run = || {
            let mut q = self.db.prepare(
                "SELECT id, pipeline, status, started_at, finished_at, error FROM runs
                 WHERE pipeline = ? ORDER BY started_at DESC, rowid DESC LIMIT ?",
            )?;
            let rows = q.query_map(params![pipeline, limit], |r| {
                Ok(RunRecord {
                    id: r.get(0)?,
                    pipeline: r.get(1)?,
                    status: r.get(2)?,
                    started_at: r.get(3)?,
                    finished_at: r.get(4)?,
                    error: r.get(5)?,
                })
            })?;
            rows.collect::<rusqlite::Result<_>>()
        };
        run().map_err(failed("reading runs"))
    }

    pub fn streams(&self, run_id: &str) -> Result<Vec<StreamRecord>> {
        let run = || {
            let mut q = self.db.prepare(
                "SELECT target, source, read_mode, write_mode, status, rows, rejected, commits,
                        retries, error, changed, next FROM streams WHERE run_id = ? ORDER BY rowid",
            )?;
            let rows = q.query_map([run_id], |r| {
                let changed: Option<String> = r.get(10)?;
                Ok(StreamRecord {
                    target: r.get(0)?,
                    source: r.get(1)?,
                    read: r.get(2)?,
                    write: r.get(3)?,
                    status: r.get(4)?,
                    rows: r.get::<_, i64>(5)? as u64,
                    rejected: r.get::<_, i64>(6)? as u64,
                    commits: r.get::<_, i64>(7)? as u64,
                    retries: r.get::<_, i64>(8)? as u64,
                    error: r.get(9)?,
                    changed: changed.and_then(|c| serde_json::from_str(&c).ok()),
                    next: r.get(11)?,
                })
            })?;
            rows.collect::<rusqlite::Result<_>>()
        };
        run().map_err(failed("reading streams"))
    }

    /// The newest commit known for each target, which says how far it is loaded.
    pub fn latest_commits(&self, pipeline: &str) -> Result<Vec<CommitRecord>> {
        let run = || {
            let mut q = self.db.prepare(
                "SELECT session, chunk, target, run_id, status, rows, state, at FROM commits
                 WHERE rowid IN (SELECT max(rowid) FROM commits
                                 WHERE pipeline = ? AND status = 'committed' GROUP BY target)
                 ORDER BY target",
            )?;
            let rows = q.query_map([pipeline], |r| {
                Ok(CommitRecord {
                    session: r.get(0)?,
                    chunk: r.get(1)?,
                    target: r.get(2)?,
                    run_id: r.get(3)?,
                    status: r.get(4)?,
                    rows: r.get::<_, i64>(5)? as u64,
                    state: r.get(6)?,
                    at: r.get(7)?,
                })
            })?;
            rows.collect::<rusqlite::Result<_>>()
        };
        run().map_err(failed("reading commits"))
    }
}

impl StreamRecord {
    pub(crate) fn failed(mut self, f: &Failure) -> Self {
        self.status = "failed".into();
        self.error = Some(f.what.clone());
        self.changed = Some(f.changed.clone());
        self.next = Some(f.next.clone());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_format_is_refused_and_a_damaged_file_explained() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        drop(Store::open(&path).unwrap());
        drop(Store::open(&path).unwrap());
        Connection::open(&path).unwrap().pragma_update(None, "user_version", 7).unwrap();
        let e = Store::open(&path).err().unwrap();
        assert!(e.message.contains("another version"), "{e}");
        std::fs::write(&path, "this is no database, and long enough to have a header".repeat(9))
            .unwrap();
        let e = Store::open(&path).err().unwrap();
        assert!(e.message.contains("delete it"), "{e}");
    }

    #[test]
    fn one_run_per_pipeline_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("state.db")).unwrap();
        let held = store.lock("a/b").unwrap();
        assert!(store.lock("a/b").err().unwrap().message.contains("already running"));
        store.lock("a b").unwrap();
        drop(held);
        store.lock("a/b").unwrap();
    }

    #[test]
    fn a_run_that_was_killed_is_told_from_one_that_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("state.db")).unwrap();
        let status = || store.runs("p", 9).unwrap()[0].status.clone();
        let held = store.lock("p").unwrap();
        store.start_run("1", "p").unwrap();
        assert_eq!(status(), "running");
        drop(held); // As the system does for a killed process.
        assert_eq!(status(), "interrupted");
        store.finish_run("1", "succeeded", None).unwrap();
        assert_eq!(status(), "succeeded");

        // Looking all the time does not get in the way of a new run.
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                let store = Store::open(&dir.path().join("state.db")).unwrap();
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    store.is_running("p");
                }
            });
            let locked: Vec<_> = (0..100).map(|_| store.lock("p").map(drop)).collect();
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            assert!(locked.iter().all(Result::is_ok));
        });
        store.start_run("2", "q").unwrap();
        assert_eq!(store.pipelines().unwrap(), ["q", "p"]);
    }

    #[test]
    fn old_runs_are_forgotten_but_nothing_that_is_needed() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("state.db")).unwrap();
        let mut commit = |pipeline: &str, run: &str, target: &str, last, done| {
            let targets = vec![(target.to_string(), 1, "{}".into())];
            let c = NewCommit { session: run, chunk: 0, last, pipeline, run_id: run, targets };
            store.begin_commit(&c).unwrap();
            if let Some(done) = done {
                store.settle(run, 0, Outcome::known(done)).unwrap();
            }
        };
        commit("p", "old", "often", true, Some(true));
        commit("p", "older", "once", true, Some(true));
        commit("p", "part", "unfinished", false, Some(true));
        commit("p", "doubt", "lost", true, None);
        commit("p", "after", "lost", true, Some(true));
        commit("p", "undone", "often", true, Some(false));
        commit("q", "other", "often", true, Some(true));
        (0..RUNS).for_each(|n| commit("p", &format!("r{n}"), "often", true, Some(true)));
        for (run, pipeline) in
            ["old", "older", "part", "doubt", "after", "undone"].map(|r| (r, "p"))
        {
            store.start_run(run, pipeline).unwrap();
        }
        store.start_run("other", "q").unwrap();
        (0..RUNS).for_each(|n| store.start_run(&format!("r{n}"), "p").unwrap());
        // All within a millisecond or not: the order they were written in decides.
        store.db.execute("UPDATE runs SET started_at = 1", []).unwrap();
        store.prune("p").unwrap();

        let runs = store.runs("p", 9999).unwrap();
        assert_eq!((runs.len(), runs.last().unwrap().id.as_str()), (RUNS as usize, "r0"));
        assert_eq!(store.runs("q", 9).unwrap().len(), 1);
        assert_eq!(store.latest_commits("p").unwrap().len(), 4);
        assert!(store.latest_commits("p").unwrap().iter().all(|c| c.state == "{}"));
        let states = "SELECT count(*) FROM commits WHERE state = '{}'";
        // Of p, the newest of each target and one without a known outcome. Nothing of q changed.
        assert_eq!(store.db.query_row(states, [], |r| r.get::<_, u32>(0)).unwrap(), 6);
        assert!(store.loaded_before("p", "once").unwrap());
        assert_eq!(store.unfinished("p", "unfinished").unwrap().as_deref(), Some("part"));
        assert_eq!(store.pending("p").unwrap()[0].0, "doubt");
        let all: u32 =
            store.db.query_row("SELECT count(*) FROM commits", [], |r| r.get(0)).unwrap();
        assert_eq!(all, RUNS + 5);

        // One that follows commits without an end, and its old commits are not needed.
        store.start_run("follows", "p").unwrap();
        for chunk in 0..9 {
            let targets = vec![("often".to_string(), 1, "{}".into())];
            let (session, pipeline, run_id) = ("follows", "p", "follows");
            let c = NewCommit { session, chunk, last: true, pipeline, run_id, targets };
            store.begin_commit(&c).unwrap();
            store.settle(session, chunk, Outcome::known(true)).unwrap();
        }
        store.looked("follows", None).unwrap();
        store.prune("p").unwrap();
        let mine = "SELECT count(*) FROM commits WHERE run_id = 'follows'";
        assert_eq!(store.db.query_row(mine, [], |r| r.get::<_, u32>(0)).unwrap(), 1);
        assert_eq!(store.pending("p").unwrap()[0].0, "doubt");
    }

    #[test]
    fn many_processes_may_write_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        std::thread::scope(|s| {
            for n in 0..8 {
                let path = &path;
                s.spawn(move || {
                    let mut store = Store::open(path).unwrap();
                    let name = format!("p{n}");
                    store.start_run(&name, &name).unwrap();
                    for chunk in 0..20 {
                        let targets = vec![("t".into(), 1, "{}".into())];
                        let (session, pipeline, run_id) = (&*name, &*name, &*name);
                        let c = NewCommit { session, chunk, last: true, pipeline, run_id, targets };
                        store.begin_commit(&c).unwrap();
                        store.settle(&name, chunk, Outcome::known(chunk < 19)).unwrap();
                    }
                    assert_eq!(store.latest_commits(&name).unwrap()[0].chunk, 18);
                });
            }
        });
    }
}
