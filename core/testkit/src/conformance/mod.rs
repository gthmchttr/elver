//! The judge of whether a connector is correct.
//!
//! A connector project implements [`Harness`] and calls [`run`] from its own integration test:
//!
//! ```ignore
//! conformance::run(&MyHarness, &Options::default()).assert();
//! ```
//!
//! Every [`Feature`] the connector does not declare as a limit is tested from outside, through the
//! real protocol, with test peers from this crate on the other side of the lanes. The harness
//! prepares the source and reads the target with the system's own tools, so the connector never
//! grades itself. Failures are reproducible with the printed seed.

mod behaviour;
mod drive;
mod failure;
mod sink;
mod source;
mod values;

use crate::data::{Cell, Row, TableDef};
use elver_protocol::{Capabilities, ColumnType, ConnectorInfo, Error, Feature, Result, Role};
use serde_json::Value;
use std::collections::BTreeSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// What a connector project supplies so the suite can test it.
pub trait Harness: Sync {
    /// Starts the connector program. The suite takes over stdin, stdout and stderr.
    fn command(&self) -> Command;
    /// Starts it for one sandbox, for a connector that needs something of the sandbox
    /// at spawn, such as the user's stdin or stdout on an extra descriptor. The hello
    /// has no sandbox and uses [`command`](Self::command).
    fn command_for(&self, sandbox: &dyn Sandbox) -> Command {
        let mut command = self.command();
        sandbox.prepare_command(&mut command);
        command
    }
    /// Why this sink keeps nothing between runs, if it does not: stdout, for one,
    /// holds no schema, state or receipt to read back, and a commit to it can be
    /// seen part way. Checks that assume a destination that remembers are then
    /// reported as not tested, with this reason, rather than passed or failed.
    fn ephemeral_sink(&self) -> Option<String> {
        None
    }
    /// A fresh database or directory that nothing else uses. `dir` is new, empty and deleted
    /// afterwards; a server connector can create a database instead and drop it with the sandbox.
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>>;
    /// Why the system cannot store this value at all, such as NaN in a database without it. It is
    /// left out of source tests, a sink must refuse it, and the report lists the reason.
    fn cannot_hold(&self, _role: Role, _ty: &ColumnType, _value: &Cell) -> Option<String> {
        None
    }
    /// How the source presents a seeded value, for systems with fewer types than Elver. The type
    /// must depend only on `ty`. Every difference from the input is listed in the report.
    fn reads_as(&self, ty: &ColumnType, value: &Cell) -> (ColumnType, Cell) {
        (ty.clone(), value.clone())
    }
}

/// One change to a source table. Rows are complete; a delete only needs its key columns to match.
#[derive(Debug, Clone)]
pub enum Change {
    Insert(Row),
    Update(Row),
    Delete(Row),
    /// An update that changes the key.
    Rekey {
        from: Row,
        to: Row,
    },
}

impl Change {
    /// The row that is to be removed and the one that is to be added.
    pub fn parts(&self) -> (Option<&Row>, Option<&Row>) {
        match self {
            Self::Insert(row) => (None, Some(row)),
            Self::Update(row) => (Some(row), Some(row)),
            Self::Delete(row) => (Some(row), None),
            Self::Rekey { from, to } => (Some(from), Some(to)),
        }
    }
}

/// What a sandbox could do about a situation it was asked to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Staged {
    Done,
    /// It can never happen in this system, for this reason. The report shows it.
    Impossible(String),
}

/// One isolated database. All access goes around the connector, with the system's own tools.
pub trait Sandbox: Sync {
    /// Adds what a connector process for this sandbox needs at spawn, such as the
    /// user's stdin or stdout on an extra descriptor.
    fn prepare_command(&self, _command: &mut Command) {}
    /// Settings for the connector as a source, pointing at this sandbox.
    fn source_settings(&self) -> Value;
    fn sink_settings(&self) -> Value;
    /// Creates a source table holding these rows. Only called for sources.
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()>;
    /// Changes a source table, in order, committed when this returns.
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()>;
    /// The visible rows of a target, in any order, with cells in `columns`' order and types.
    /// `None` if there is no such target. It must fail if the target lacks one of the columns or
    /// has others. May be called while the sink is committing.
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>>;
    /// Whether a source can go on reading what was there when it began after it changed. Otherwise
    /// it has to fail, and the run is tried again.
    fn keeps_old_content(&self) -> bool {
        true
    }
    /// Adds a row the source cannot represent (text in a number column, a torn line).
    fn corrupt(&self, table: &TableDef) -> Result<Staged>;
    /// Makes positions handed out before this call unusable: trim the log, expire the token.
    /// Only called if the connector supports `resume`.
    fn lose_position(&self, table: &TableDef) -> Result<Staged>;
}

#[derive(Debug, Clone)]
pub struct Options {
    /// Kills per crash test. The release gate uses 1,000.
    pub rounds: u32,
    pub seed: u64,
    /// Run only checks whose name contains one of these.
    pub only: Vec<String>,
}

impl Default for Options {
    /// `ELVER_CONFORMANCE_ROUNDS` and `ELVER_CONFORMANCE_SEED` override the defaults.
    fn default() -> Self {
        let env = |name| std::env::var(name).ok().and_then(|v| v.parse().ok());
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        Self {
            rounds: env("ELVER_CONFORMANCE_ROUNDS").unwrap_or(12) as u32,
            seed: env("ELVER_CONFORMANCE_SEED").unwrap_or(now.as_nanos() as u64),
            only: vec![],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    Failed(String),
    /// The connector declares the system cannot do this, for this reason.
    Limit(String),
    /// The situation cannot arise in this system, on the harness's word.
    NotTested(String),
}

#[derive(Debug, Clone)]
pub struct Check {
    pub feature: Feature,
    pub name: &'static str,
    pub outcome: Outcome,
}

#[derive(Debug, Default)]
pub struct Report {
    pub connector: String,
    pub seed: u64,
    pub rounds: u32,
    pub checks: Vec<Check>,
    /// Values left out or presented differently, on the harness's word.
    pub notes: BTreeSet<String>,
}

fn feature_name(f: Feature) -> String {
    serde_json::to_value(f).ok().and_then(|v| v.as_str().map(String::from)).unwrap_or_default()
}

impl Report {
    pub fn failures(&self) -> Vec<&Check> {
        self.checks.iter().filter(|c| matches!(c.outcome, Outcome::Failed(_))).collect()
    }
    pub fn passed(&self) -> bool {
        !self.checks.is_empty() && self.failures().is_empty()
    }
    /// Prints the report and panics unless everything passed.
    pub fn assert(&self) {
        println!("{self}");
        assert!(self.passed(), "conformance failed (seed {}):\n{self}", self.seed);
    }
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { connector, seed, rounds, .. } = self;
        writeln!(f, "Conformance of {connector} (seed {seed}, {rounds} crash rounds)")?;
        for feature in Feature::ALL {
            let mine: Vec<_> = self.checks.iter().filter(|c| c.feature == feature).collect();
            let count =
                |pick: fn(&Outcome) -> bool| mine.iter().filter(|c| pick(&c.outcome)).count();
            let passed = count(|o| *o == Outcome::Passed);
            let failed = count(|o| matches!(o, Outcome::Failed(_)));
            let limit = mine.iter().find_map(|c| match &c.outcome {
                Outcome::Limit(why) => Some(why),
                _ => None,
            });
            let result = match limit {
                _ if failed > 0 => format!("FAILED {failed} of {}", mine.len()),
                Some(why) if passed == 0 => format!("limit: {why}"),
                _ if passed > 0 => format!("passed ({passed} checks)"),
                _ => "not tested".into(),
            };
            writeln!(f, "  {:<16}{result}", feature_name(feature))?;
        }
        for c in &self.checks {
            match &c.outcome {
                Outcome::Failed(why) => {
                    writeln!(f, "FAILED  {} / {}: {why}", feature_name(c.feature), c.name)?
                }
                Outcome::NotTested(why) => {
                    writeln!(f, "NOT TESTED  {} / {}: {why}", feature_name(c.feature), c.name)?
                }
                _ => {}
            }
        }
        self.notes.iter().try_for_each(|n| writeln!(f, "note: {n}"))
    }
}

pub(crate) enum Done {
    Checked,
    NotTested(String),
}
pub(crate) type CheckResult = Result<Done>;

pub(crate) struct Case {
    pub name: &'static str,
    /// The first is the feature reported; a limit on any of them skips the check.
    pub needs: &'static [Feature],
    pub run: fn(&Ctx) -> CheckResult,
}

/// Everything one check works with.
pub(crate) struct Ctx<'a> {
    pub harness: &'a dyn Harness,
    pub sandbox: Box<dyn Sandbox>,
    pub info: &'a ConnectorInfo,
    /// Private to this check: lane sockets and connector logs.
    pub dir: PathBuf,
    /// Set in the environment of every process started, to find survivors.
    pub mark: String,
    pub options: &'a Options,
    pub notes: &'a Mutex<BTreeSet<String>>,
}

impl Ctx<'_> {
    pub fn caps(&self) -> &Capabilities {
        &self.info.capabilities
    }
    pub fn has(&self, feature: Feature) -> bool {
        self.caps().require(feature).is_ok()
    }
    pub fn note(&self, note: String) {
        self.notes.lock().unwrap().insert(note);
    }
}

pub(crate) const MARK: &str = "ELVER_CONFORMANCE_MARK";

macro_rules! ensure {
    ($condition:expr, $($message:tt)+) => {
        if !$condition {
            return Err(elver_protocol::Error::fatal(format!($($message)+)));
        }
    };
}
pub(crate) use ensure;

/// Processes started by a check that are still alive. Only Linux can tell; elsewhere none are found.
fn survivors(mark: &str) -> Vec<u32> {
    let Ok(all) = std::fs::read_dir("/proc") else { return vec![] };
    let wanted = format!("{MARK}={mark}");
    all.filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
        .filter(|pid| {
            let env = std::fs::read(format!("/proc/{pid}/environ")).unwrap_or_default();
            env.split(|b| *b == 0).any(|v| v == wanted.as_bytes())
        })
        .collect()
}

fn run_case(
    case: &Case,
    harness: &dyn Harness,
    info: &ConnectorInfo,
    options: &Options,
    notes: &Mutex<BTreeSet<String>>,
) -> Outcome {
    let limits = &info.capabilities.limits;
    if let Some(l) = case.needs.iter().find_map(|f| limits.iter().find(|l| l.feature == *f)) {
        return Outcome::Limit(l.reason.clone());
    }
    // Short, because socket paths are limited to about 100 bytes.
    let dir = match tempfile::Builder::new().prefix("elv").tempdir() {
        Ok(dir) => dir,
        Err(e) => return Outcome::Failed(format!("cannot make a temporary directory: {e}")),
    };
    // Suites that run side by side may share a seed, so each check counts as well.
    static CHECKS: AtomicUsize = AtomicUsize::new(0);
    let mark = format!("{}-{}", std::process::id(), CHECKS.fetch_add(1, Relaxed));
    let result = catch_unwind(AssertUnwindSafe(|| {
        let data = dir.path().join("data");
        std::fs::create_dir(&data)?;
        let sandbox = harness.sandbox(&data)?;
        let ctx = Ctx {
            harness,
            sandbox,
            info,
            dir: dir.path().into(),
            mark: mark.clone(),
            options,
            notes,
        };
        (case.run)(&ctx)
    }));
    let result = result.unwrap_or_else(|panic| {
        let what = panic.downcast_ref::<String>().map(String::as_str);
        let what = what.or_else(|| panic.downcast_ref::<&str>().copied()).unwrap_or("panic");
        Err(Error::fatal(format!("the suite or harness panicked: {what}")))
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    // Twice, because a process that is just starting a program shows no environment for a moment.
    let (mut alive, mut none) = (vec![], 0);
    while none < 2 && Instant::now() < deadline {
        alive = survivors(&mark);
        none = if alive.is_empty() { none + 1 } else { 0 };
        std::thread::sleep(Duration::from_millis(20));
    }
    match result {
        Err(e) => Outcome::Failed(e.message),
        Ok(_) if !alive.is_empty() => Outcome::Failed(format!("left processes running: {alive:?}")),
        Ok(Done::Checked) => Outcome::Passed,
        Ok(Done::NotTested(why)) => Outcome::NotTested(why),
    }
}

/// Tests the connector and reports per feature. It never panics on a bad connector; call
/// [`Report::assert`] for that.
pub fn run(harness: &dyn Harness, options: &Options) -> Report {
    println!("conformance seed: {} (set ELVER_CONFORMANCE_SEED to repeat)", options.seed);
    let mut report = Report { seed: options.seed, rounds: options.rounds, ..Report::default() };
    let info = match drive::hello(harness) {
        Ok(info) => info,
        Err(e) => {
            let outcome = Outcome::Failed(e.message);
            report.checks.push(Check { feature: Feature::Source, name: "starts", outcome });
            return report;
        }
    };
    report.connector = format!("{} {}", info.name, info.version);
    for limit in &info.capabilities.limits {
        let reason = limit.reason.to_lowercase();
        let excuse = ["implement", "not yet", "todo", "not supported yet", "unfinished"];
        if reason.trim().is_empty() || excuse.iter().any(|e| reason.contains(e)) {
            let why = format!("{:?} is not a reason the system cannot do it", limit.reason);
            let outcome = Outcome::Failed(why);
            report.checks.push(Check { feature: limit.feature, name: "limit reason", outcome });
        }
    }

    let mut cases = [source::CASES, sink::CASES, failure::CASES, behaviour::CASES].concat_cases();
    cases.retain(|c| options.only.is_empty() || options.only.iter().any(|o| c.name.contains(o)));
    let notes = Mutex::default();
    let next = AtomicUsize::new(0);
    let results = Mutex::new(vec![]);
    // Checks are independent: each has its own sandbox and processes.
    let threads = std::thread::available_parallelism().map_or(2, usize::from).clamp(2, 8);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| loop {
                let index = next.fetch_add(1, Relaxed);
                let Some(case) = cases.get(index) else { break };
                let outcome = run_case(case, harness, &info, options, &notes);
                results.lock().unwrap().push((index, outcome));
            });
        }
    });
    let mut results = results.into_inner().unwrap();
    results.sort_by_key(|r| r.0);
    for (index, outcome) in results {
        let case = &cases[index];
        report.checks.push(Check { feature: case.needs[0], name: case.name, outcome });
    }
    report.notes = notes.into_inner().unwrap();
    report
}

trait ConcatCases {
    fn concat_cases(&self) -> Vec<&'static Case>;
}
impl ConcatCases for [&'static [Case]] {
    fn concat_cases(&self) -> Vec<&'static Case> {
        self.iter().flat_map(|group| group.iter()).collect()
    }
}
