//! Plans and runs pipelines, and keeps their state.
//!
//! [`Runner::plan`] decides how every stream is loaded and says why; [`Runner::run`] does it. The
//! destination holds the truth about what was loaded, in the same commit as the data. The local
//! database ([`Store`]) is a record of what happened.

pub mod cursor;
mod failure;
mod lanes;
mod load;
mod memory;
mod plan;
mod process;
mod rounds;
pub mod stdio;
mod store;

pub use failure::{Changed, Failure};
pub use lanes::LaneDir;
pub use plan::{refusals, Choice, Plan, StreamPlan, Unit, ALL};
pub use process::{Cancel, Connector, Patience};
pub use store::{CommitRecord, RunRecord, Store, StreamRecord};

use elver_config::{Names, Pipeline, Read};
use elver_protocol::*;
use load::{Run, Tally};
use plan::{choice, label};
use process::Pair;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use stdio::{Input, Stdio};
use store::PipelineLock;

/// Finds the program for a connector's short name.
pub type Find = Box<dyn Fn(&str) -> Result<Command> + Send + Sync>;

pub struct Runner {
    pub find: Find,
    /// Path of the local database. Created if missing.
    pub state: PathBuf,
    pub tuning: Tuning,
    stdio: Stdio,
    /// This is not a single run.
    follows: bool,
}

/// Not in the pipeline file, because the defaults should suit everyone.
#[derive(Debug, Clone)]
pub struct Tuning {
    /// Failures in a row, without a commit in between, before a stream is given up.
    pub retries: u32,
    /// Before the first retry. Doubles each time.
    pub backoff: Duration,
    /// Rows to aim for in each commit of a large load.
    pub chunk_rows: u64,
    /// From which size `auto` uses several commits.
    pub large_bytes: u64,
    /// How far merges look back on a timestamp cursor, to catch rows committed late.
    pub lookback: Duration,
    /// How long a run that follows keeps the same connector processes, so that memory that a library
    /// does not give back cannot add up.
    pub renewal: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            retries: 5,
            backoff: Duration::from_secs(1),
            chunk_rows: 5_000_000,
            large_bytes: 10_000_000_000,
            lookback: cursor::LOOKBACK,
            renewal: Duration::from_secs(60 * 60),
        }
    }
}

/// What is happening, as it happens. `stream` names the target, or all targets of a group.
#[derive(Debug, Clone)]
pub enum Event {
    Planned(Plan),
    /// Sent again for every attempt.
    Started {
        stream: String,
        from: String,
    },
    /// Rows moved since the last commit.
    Progress {
        stream: String,
        rows: u64,
    },
    /// `chunk` counts from one.
    Committed {
        stream: String,
        chunk: u32,
        rows: u64,
    },
    /// A connector could not start, or not reach its system, and nothing is planned yet.
    Reconnecting {
        error: String,
        wait: Duration,
    },
    Retrying {
        stream: String,
        error: String,
        wait: Duration,
    },
    Warning {
        stream: String,
        message: String,
    },
    /// Of a run that follows, only for streams with something new.
    Finished(StreamReport),
    /// A run that follows has ended a round, with these streams that had something new.
    Round(Report),
    /// The same, but there was nothing.
    NothingNew,
}

#[derive(Debug, Clone)]
pub struct Report {
    pub run_id: String,
    pub streams: Vec<StreamReport>,
}

impl Report {
    pub fn succeeded(&self) -> bool {
        self.streams.iter().all(|s| s.failure.is_none())
    }
}

#[derive(Debug, Clone)]
pub struct StreamReport {
    pub source: String,
    pub target: String,
    /// Committed by this run.
    pub rows: u64,
    pub rejected: Rejected,
    /// Where the rejected rows are saved.
    pub errors: Option<String>,
    /// The next run will not read them again.
    pub reads_on: bool,
    /// Zero if there was nothing new.
    pub commits: u32,
    pub retries: u32,
    pub waiting: Option<Box<Waiting>>,
    pub failure: Option<Failure>,
}

/// Append leaves out the rows with the cursor's newest value until a newer one appears, because
/// more of them may still arrive. This load stopped before them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    pub column: String,
    pub value: CursorValue,
    /// Otherwise all of them may already be loaded, and only the source could tell.
    pub certain: bool,
    /// How to load them without waiting.
    pub next: &'static str,
}

impl Runner {
    /// Looks for `elver-connector-<name>` in `PATH`.
    pub fn new(state: impl Into<PathBuf>) -> Self {
        let find = |name: &str| {
            let safe = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
            if name.is_empty() || !name.chars().all(safe) {
                return Err(Error::config(format!("{name:?} is not a connector name")));
            }
            Ok(Command::new(format!("elver-connector-{name}")))
        };
        Self {
            find: Box::new(find),
            state: state.into(),
            tuning: Tuning::default(),
            stdio: Stdio::default(),
            follows: false,
        }
    }

    /// Decides everything a run would do, without moving data. Returns all problems at once.
    pub fn plan(
        &self,
        pipeline: &Pipeline,
        cancel: &Cancel,
        events: &mut dyn FnMut(Event),
    ) -> Result<Plan, Vec<Failure>> {
        let store = Store::open(&self.state).map_err(whole)?;
        let (plan, pair) = self.prepare(pipeline, &store, cancel, events, Input::Look)?;
        pair.close();
        Ok(plan)
    }

    /// Loads every stream. A stream that fails does not keep the others from loading.
    ///
    /// `Err` means that nothing was even tried.
    pub fn run(
        &self,
        pipeline: &Pipeline,
        cancel: &Cancel,
        events: &mut dyn FnMut(Event),
    ) -> Result<Report, Vec<Failure>> {
        let (store, _lock, id) = self.begin(pipeline, events)?;
        let ready = LaneDir::new().map_err(whole).and_then(|lanes| {
            Ok((lanes, self.prepare(pipeline, &store, cancel, events, Input::Take)?))
        });
        let (lanes, (plan, pair)) = match ready {
            Ok(ready) => ready,
            Err(problems) => {
                let status = if cancel.is_set() { "cancelled" } else { "failed" };
                let text: Vec<_> = problems.iter().map(Failure::to_string).collect();
                // The problems matter more than a failure to record them.
                let _ = store.finish_run(&id, status, Some(&text.join("\n")));
                return Err(problems);
            }
        };
        events(Event::Planned(plan.clone()));

        let mut run = Run {
            runner: self,
            pipeline,
            plan: &plan,
            id: &id,
            store,
            cancel,
            events,
            pair: Some(pair),
            apart: None,
            lanes: lanes.path(),
            counter: 0,
            moved: 0,
            memory: None,
            turn_ends: None,
        };
        let mut streams = vec![];
        for unit in &plan.units {
            let (tally, result) = run.unit(unit);
            for (i, s) in unit.streams.iter().enumerate() {
                let report = report(s, &tally, i, result.as_ref().err());
                run.finish(s, &report);
                streams.push(report);
            }
        }
        run.apart = None;
        if let Some(pair) = run.pair.take() {
            pair.close();
        }
        let report = Report { run_id: id.clone(), streams };
        let status = match (report.succeeded(), cancel.is_set()) {
            (true, _) => "succeeded",
            (_, true) => "cancelled",
            _ => "failed",
        };
        run.end(status);
        Ok(report)
    }

    /// Records a run, which no other of this pipeline may be beside.
    fn begin(
        &self,
        pipeline: &Pipeline,
        events: &mut dyn FnMut(Event),
    ) -> Result<(Store, PipelineLock, String), Vec<Failure>> {
        let mut store = Store::open(&self.state).map_err(whole)?;
        let lock = store.lock(&pipeline.name).map_err(|e| {
            let next = "wait for the other run to end, or stop it";
            whole(e).into_iter().map(|f| f.next(next)).collect::<Vec<_>>()
        })?;
        let id = new_id().map_err(whole)?;
        store.start_run(&id, &pipeline.name).map_err(whole)?;
        if let Err(e) = store.prune(&pipeline.name) {
            events(Event::Warning { stream: pipeline.name.clone(), message: e.message });
        }
        Ok((store, lock, id))
    }

    fn prepare(
        &self,
        pipeline: &Pipeline,
        store: &Store,
        cancel: &Cancel,
        events: &mut dyn FnMut(Event),
        input: Input,
    ) -> Result<(Plan, Pair), Vec<Failure>> {
        let mut tries = 0;
        loop {
            let problems = match self.try_prepare(pipeline, store, cancel, input) {
                Ok(ready) => return Ok(ready),
                Err(problems) => problems,
            };
            let passing =
                |f: &Failure| matches!(f.class, ErrorClass::Transient | ErrorClass::Disconnected);
            let wait = self.tuning.backoff.saturating_mul(1 << tries.min(6));
            tries += 1;
            if !problems.iter().all(passing) || tries > self.tuning.retries || cancel.is_set() {
                return Err(problems);
            }
            let errors: Vec<_> = problems.iter().map(|f| f.what.as_str()).collect();
            events(Event::Reconnecting { error: errors.join("; "), wait });
            if cancel.sleep(wait).is_err() {
                return Err(problems);
            }
        }
    }

    fn try_prepare(
        &self,
        pipeline: &Pipeline,
        store: &Store,
        cancel: &Cancel,
        input: Input,
    ) -> Result<(Plan, Pair), Vec<Failure>> {
        let patience = Patience::UntilCancelled(cancel.clone());
        let ready = |connector: Connector, role, names: &Names| {
            self.stdio.hand_over(&connector, role, pipeline, input, &patience)?;
            connector.configure(role, pipeline, names, &patience)?;
            connector.call(Request::Check, &patience)?;
            Ok(connector)
        };
        // The names in the destination depend on both.
        let (tell, told) = std::sync::mpsc::channel::<Capabilities>();
        // Side by side, so problems of both are known at once and nobody waits twice.
        let (source, sink) = std::thread::scope(|s| {
            let source = s.spawn(|| {
                // Dropped if it does not start.
                let tell = tell;
                let source = Connector::of(self, Role::Source, pipeline, &patience)?;
                let _ = tell.send(source.capabilities().clone());
                ready(source, Role::Source, &Names::default())
            });
            let sink = Connector::of(self, Role::Sink, pipeline, &patience).and_then(|sink| {
                let names = told.recv().map(|source| Names::new(&source, sink.capabilities()));
                ready(sink, Role::Sink, &names.unwrap_or_default())
            });
            (source.join().expect("does not panic"), sink)
        });
        let pair = match (source, sink) {
            (Ok(source), Ok(sink)) => Pair { source, sink },
            (Ok(source), Err(e)) => return Err(whole(source.in_the_way(e))),
            (Err(e), Ok(sink)) => return Err(whole(sink.in_the_way(e))),
            (Err(a), Err(b)) => {
                return Err([a, b].map(|e| Failure::early(None, e)).into());
            }
        };
        pipeline.storage_is_used([pair.source.info(), pair.sink.info()]).map_err(whole)?;
        self.plan_with(pipeline, store, pair, &|_| false, &patience)
    }

    /// Asks what the source holds now, and looks at the targets of units that are not `known`.
    fn plan_with(
        &self,
        pipeline: &Pipeline,
        store: &Store,
        pair: Pair,
        known: &dyn Fn(&Unit) -> bool,
        patience: &Patience,
    ) -> Result<(Plan, Pair), Vec<Failure>> {
        let found = match pair.source.call(Request::Discover, patience).map_err(whole)? {
            Response::Streams { streams } => streams,
            other => return pair.source.unexpected(&other).map_err(whole),
        };
        let mut plan =
            plan::plan(pipeline, pair.source.info(), pair.sink.info(), &found, &self.tuning)?;
        if self.follows {
            rounds::goes_on(&plan, pair.source.capabilities())?;
        }

        let mut problems = vec![];
        for unit in plan.units.iter_mut().filter(|u| !known(u)) {
            if let Err(e) = look_at_targets(pipeline, store, &pair, unit, self.follows, patience) {
                problems.push(Failure::early(Some(&unit.label()), e));
            }
        }
        if problems.is_empty() {
            Ok((plan, pair))
        } else {
            Err(problems)
        }
    }
}

/// Finds out where each stream continues and what its target needs. The protocol only shows a
/// target to whoever holds its lock; that is let go when the next one is taken or the sink exits.
fn look_at_targets(
    pipeline: &Pipeline,
    store: &Store,
    pair: &Pair,
    unit: &mut Unit,
    follows: bool,
    patience: &Patience,
) -> Result<()> {
    // Any other name would clear away an unfinished replace.
    let part = unit.divide_by.is_some();
    let part = part.then(|| load::unfinished_session(store, &pipeline.name, unit)).flatten();
    let session = part.map_or_else(|| Ok(format!("plan-{}", new_id()?)), Ok::<_, Error>)?;
    let ask = |request| pair.sink.call(request, patience);
    let locked = load::former_names(store, pipeline, unit, ask)
        .and_then(|former| Ok((former, ask(load::lock_request(&pipeline.name, unit, &session))?)));
    let (former, targets) = match locked {
        Ok((former, Response::Locked { streams })) if streams.len() == unit.targets().count() => {
            load::errors_are_ours(unit, &streams)?;
            (former, streams)
        }
        Ok((_, other)) => return pair.sink.unexpected(&other),
        Err(e) if e.class == ErrorClass::Transient => {
            let why = format!("not known yet, because the target is busy: {}", e.message);
            unit.streams.iter_mut().for_each(|s| s.choices.push(choice("start", "unknown", &why)));
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    if targets.iter().any(|t| t.at_most_once) {
        if follows {
            return Err(rounds::no_record());
        }
        once(unit)?;
    }
    let mut starts = load::starts(store, pipeline, unit, &targets, &former)?;
    let part = load::unfinished(pipeline, unit, &session, &targets);
    let alters = unit.streams.iter().zip(&targets).map(|(s, target)| {
        load::alter(&s.schema, target, s.write).map_err(|e| load::of_target(unit, s, e))
    });
    let alters = alters.collect::<Result<Vec<_>>>()?;
    for (s, target) in unit.streams.iter_mut().zip(&targets) {
        let connector = &pipeline.source.connector;
        s.last_filter = memory::last_filter(&pipeline.name, connector, s, target);
    }
    for ((s, start), alter) in unit.streams.iter_mut().zip(&mut starts).zip(alters) {
        if part.is_some() {
            start.why = load::CONTINUED.into();
        }
        let from = if part.is_some() || start.reached.is_some() {
            "continue"
        } else {
            "from the beginning"
        };
        if let Some(last) = &s.last_filter {
            let last = last.as_ref().map_or("read all rows".into(), |f| format!("had {f:?}"));
            match s.choices.iter_mut().find(|c| c.what == "where") {
                Some(c) => c.why += &format!(". The last load {last}"),
                None => s.choices.push(choice("where", "none", &format!("the last load {last}"))),
            }
        }
        s.choices.push(choice("start", from, &start.why));
        if !alter.is_empty() {
            pair.sink.capabilities().require(Feature::Alter).map_err(|e| pair.sink.blame(e))?;
        }
        s.alter = Some(alter);
    }
    Ok(())
}

/// What a unit must be like if a target commits [at most once](TargetStatus::at_most_once).
fn once(unit: &mut Unit) -> Result<()> {
    if unit.streams.iter().any(|s| s.errors.is_some()) {
        return Err(load::unsaved());
    }
    if unit.streams.iter().any(|s| s.read != Read::Full) {
        return Err(Error::config(
            "this destination keeps no record of what was loaded, so no run can continue where \
             the last one stopped; set `read: full`",
        ));
    }
    if unit.large {
        return Err(Error::config(
            "this destination takes a load in one commit, because what was sent cannot be taken \
             back; leave out `profile: large`",
        ));
    }
    let why = "this destination keeps no record of what was sent. If it is not known how the \
               commit ended, the run says so and does not send the rows again";
    unit.streams.iter_mut().for_each(|s| s.choices.push(choice("commit", "tried once", why)));
    Ok(())
}

impl Run<'_> {
    fn finish(&mut self, s: &StreamPlan, report: &StreamReport) {
        let word = |what| s.choices.iter().find(|c| c.what == what).map(|c| c.chosen.clone());
        let record = StreamRecord {
            target: report.target.clone(),
            source: report.source.clone(),
            read: word("read").unwrap_or_default(),
            write: word("write").unwrap_or_default(),
            status: match (report.commits, &report.waiting) {
                (0, None) => "up_to_date",
                (0, Some(_)) => "nothing_new",
                _ => "loaded",
            }
            .into(),
            rows: report.rows,
            rejected: report.rejected.count,
            commits: report.commits.into(),
            retries: report.retries.into(),
            error: None,
            changed: None,
            next: None,
        };
        let record = match &report.failure {
            Some(f) => record.failed(f),
            None => record,
        };
        let done = self.store.finish_stream(self.id, &record);
        self.record(done);
        (self.events)(Event::Finished(report.clone()));
    }

    fn end(&mut self, status: &str) {
        let done = self.store.finish_run(self.id, status, None);
        self.record(done);
    }
}

fn report(s: &StreamPlan, tally: &Tally, i: usize, failure: Option<&Failure>) -> StreamReport {
    StreamReport {
        source: label(&s.source),
        target: label(&s.target),
        rows: tally.rows[i],
        rejected: tally.rejected[i].clone(),
        errors: s.errors.as_ref().map(label),
        reads_on: s.read != Read::Full,
        commits: tally.commits,
        retries: tally.retries,
        waiting: tally.waiting[i].clone().map(Box::new),
        failure: failure.cloned(),
    }
}

fn whole(e: Error) -> Vec<Failure> {
    vec![Failure::early(None, e)]
}

/// Unique even if the local database is lost, since the destination remembers these.
fn new_id() -> Result<String> {
    use std::io::Read;
    let mut random = [0u8; 6];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
    let random: String = random.iter().map(|b| format!("{b:02x}")).collect();
    let at = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis());
    Ok(format!("{at:x}-{random}"))
}
