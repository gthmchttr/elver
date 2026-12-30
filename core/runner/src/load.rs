//! Loads one unit: one stream, or several that commit together.
//!
//! Every attempt begins by locking the target and reading how far it is loaded, so it never matters
//! how the attempt before it ended.

use crate::cursor::{self, Step};
use crate::failure::{advice, Changed, Failure};
use crate::memory::{self, start, Part, Reached, Saved, Start};
use crate::plan::{label, load_at_once, Plan, StreamPlan, Unit};
use crate::process::{Cancel, Connector, Pair, Patience};
use crate::rounds::{no_record, Memory};
use crate::store::{NewCommit, Outcome, Store};
use crate::{Event, Runner, Waiting};
use elver_config::{Limit, Pipeline, Read};
use elver_protocol::*;
use std::collections::{HashMap, VecDeque};
use std::fmt::Write;
use std::path::Path;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::time::{Duration, Instant};

const PROGRESS: Duration = Duration::from_millis(500);
/// How long the other side of a broken lane gets to say what happened.
const OTHER_SIDE: Duration = Duration::from_millis(300);
/// How long finding out about a commit may delay a cancelled run.
const AFTER_CANCEL: Duration = Duration::from_secs(1);
const SAMPLES: usize = 10;

/// What a whole run shares.
pub(crate) struct Run<'a> {
    pub runner: &'a Runner,
    pub pipeline: &'a Pipeline,
    pub plan: &'a Plan,
    pub id: &'a str,
    pub store: Store,
    pub cancel: &'a Cancel,
    pub events: &'a mut dyn FnMut(Event),
    pub pair: Option<Pair>,
    /// A second sink process for bad rows, if the first cannot commit them with the data.
    pub apart: Option<Connector>,
    /// Private directory for lane sockets.
    pub lanes: &'a Path,
    /// Numbers sessions and lanes.
    pub counter: u64,
    /// Rows the current sink process moved in lanes that are done.
    pub moved: u64,
    /// Of earlier rounds, if it follows.
    pub memory: Option<Memory>,
    /// When a stream with more to load lets the others have their turn.
    pub turn_ends: Option<Instant>,
}

/// What one unit has achieved, over all attempts.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    pub rows: Vec<u64>,
    pub rejected: Vec<Rejected>,
    /// Rows and bad rows of each stream that earlier runs committed for the same replace.
    before: Vec<(u64, u64)>,
    pub commits: u32,
    /// How many of them brought nothing new.
    pub repeats: u32,
    /// Its turn ended before everything was loaded.
    pub more: bool,
    pub retries: u32,
    /// Only known once everything else is loaded.
    pub waiting: Vec<Option<Waiting>>,
    /// Set if a commit's outcome could not be found out.
    unknown: Option<String>,
    /// Set if only some targets of a group were committed.
    partial: bool,
    /// How the last commit with an unknown outcome was resolved.
    resolved: Option<String>,
    /// The session of an unfinished replace, which only the same name can continue.
    part: Option<String>,
    /// How often such a load began at the beginning.
    begun: u32,
    /// The local database has been asked for one.
    asked: bool,
    /// Under which other names the targets were loaded, once that was looked up.
    former: Option<Vec<Option<String>>>,
    /// The sink would not continue a replace it said it had begun.
    refused: bool,
}

enum End {
    Done,
    /// There is more, but it needs a new session.
    Again,
}

/// What one chunk moved, per stream.
struct Moved {
    /// Of the streams, then of the targets for bad rows that commit with them.
    rows: Vec<u64>,
    rejected: Vec<Rejected>,
    /// There are bad rows to save.
    saves: bool,
}

impl Moved {
    fn nothing(&self) -> bool {
        self.rows.iter().all(|n| *n == 0) && !self.saves
    }
    /// Rows that need not be read again, which a bad row must unless it is saved.
    fn done(&self, unit: &Unit) -> Vec<u64> {
        let each = unit.streams.iter().zip(&self.rows).zip(&self.rejected);
        each.map(|((s, rows), r)| rows + if s.errors.is_some() { r.count } else { 0 }).collect()
    }
}

impl Run<'_> {
    fn patience(&self) -> Patience {
        Patience::UntilCancelled(self.cancel.clone())
    }
    fn next_session(&mut self) -> String {
        let n = self.next_id();
        format!("{}-{n}", self.id)
    }
    fn next_id(&mut self) -> u64 {
        self.counter += 1;
        self.counter
    }
    pub fn warn(&mut self, stream: String, message: impl Into<String>) {
        let message = message.into();
        if self.memory.as_mut().is_none_or(|m| m.is_news(&stream, &message)) {
            (self.events)(Event::Warning { stream, message });
        }
    }
    /// The local database is only a record, so trouble with it must not undo or repeat a load.
    pub fn record(&mut self, done: Result<()>) {
        if let Err(e) = done {
            self.warn(self.plan.pipeline.clone(), e.message);
        }
    }

    pub fn pair(&mut self) -> Result<&Pair> {
        if self.pair.is_none() {
            let patience = self.patience();
            let start = |role| {
                Connector::configured(self.runner, role, self.pipeline, &self.plan.names, &patience)
            };
            let source = start(Role::Source)?;
            let sink = start(Role::Sink)?;
            self.moved = 0;
            self.pair = Some(Pair { source, sink });
        }
        Ok(self.pair.as_ref().expect("just started"))
    }
    fn source(&self, request: Request) -> Result<Response> {
        self.pair.as_ref().expect("started").source.call(request, &self.patience())
    }
    fn sink(&self, request: Request) -> Result<Response> {
        self.pair.as_ref().expect("started").sink.call(request, &self.patience())
    }

    /// Retries what is worth retrying until the unit is loaded.
    pub fn unit(&mut self, unit: &Unit) -> (Tally, Result<(), Failure>) {
        let n = unit.streams.len();
        let mut tally = Tally {
            rows: vec![0; n],
            rejected: vec![Rejected::default(); n],
            before: vec![(0, 0); n],
            waiting: vec![None; n],
            ..Tally::default()
        };
        let mut failures = 0;
        loop {
            let commits = tally.commits;
            let e = match self.attempt(unit, &mut tally) {
                Ok(End::Done) => return (tally, Ok(())),
                Ok(End::Again) => {
                    failures = 0;
                    continue;
                }
                Err(e) => e,
            };
            // Whatever state these processes are in, the next attempt gets new ones.
            self.apart = None;
            let e = match self.pair.take() {
                Some(pair) => {
                    let e = pair.explain(e);
                    pair.stop();
                    e
                }
                None => e,
            };
            if std::mem::take(&mut tally.refused) {
                tally.part = None;
                let why = format!("{}. The load starts again from the beginning", e.message);
                self.warn(unit.label(), why);
                continue;
            }
            // Only failures in a row count: a large load may survive any number of them.
            failures = if tally.commits > commits { 1 } else { failures + 1 };
            let again = matches!(e.class, ErrorClass::Transient | ErrorClass::Disconnected);
            if !again || failures > self.runner.tuning.retries || self.cancel.is_set() {
                let f = failure(unit, &tally, e, self.cancel.is_set());
                return (tally, Err(f));
            }
            tally.retries += 1;
            let wait = self.runner.tuning.backoff.saturating_mul(1 << (failures - 1).min(6));
            let stream = unit.label();
            (self.events)(Event::Retrying { stream, error: e.message.clone(), wait });
            if self.cancel.sleep(wait).is_err() {
                let f = failure(unit, &tally, e, true);
                return (tally, Err(f));
            }
        }
    }

    fn lock(
        &mut self,
        unit: &Unit,
        session: Option<String>,
    ) -> Result<(String, Vec<TargetStatus>)> {
        let session = session.unwrap_or_else(|| self.next_session());
        self.pair()?;
        let request = lock_request(&self.plan.pipeline, unit, &session);
        match self.sink(request)? {
            Response::Locked { streams } if streams.len() == unit.targets().count() => {
                errors_are_ours(unit, &streams)?;
                Ok((session, streams))
            }
            other => pair_sink(self.pair.as_ref()).unexpected(&other),
        }
    }

    fn attempt(&mut self, unit: &Unit, tally: &mut Tally) -> Result<End> {
        self.cancel.check()?;
        self.pair()?;
        if unit.divide_by.is_some() && !tally.asked {
            tally.part = unfinished_session(&self.store, &self.plan.pipeline, unit);
        }
        if tally.former.is_none() {
            tally.former = Some(former_names(&self.store, self.pipeline, unit, |r| self.sink(r))?);
        }
        let (mut session, mut targets) = self.lock(unit, tally.part.clone())?;
        tally.asked = true;
        let at_most_once = targets.iter().any(|t| t.at_most_once);
        // It may have been too busy to say so when the round was planned.
        if at_most_once && self.runner.follows {
            return Err(no_record());
        }
        self.settle_old(unit, tally, at_most_once)?;
        let part = unfinished(self.pipeline, unit, &session, &targets);
        if part.is_none() && unit.divide_by.is_some() {
            // Commits that are lost again are no progress, so they must not allow retries forever.
            tally.begun += 1;
            if tally.begun > self.runner.tuning.retries + 1 {
                let why = "the parts of this replace were lost too often to go on";
                return Err(pair_sink(self.pair.as_ref()).blame(Error::fatal(why)));
            }
            // Whatever an earlier session collected is not part of this load.
            tally.rows.fill(0);
            tally.rejected.fill(Rejected::default());
            tally.before.fill((0, 0));
            if tally.part.take().is_some() {
                (session, targets) = self.lock(unit, None)?;
            }
        }
        let starts = starts(
            &self.store,
            self.pipeline,
            unit,
            &targets,
            tally.former.as_deref().unwrap_or_default(),
        )?;
        for (s, start) in unit.streams.iter().zip(&starts) {
            let from = if part.is_some() { CONTINUED.into() } else { start.why.clone() };
            let stream = label(&s.target);
            (self.events)(Event::Started { stream, from });
        }
        let mut load = Load { unit, session, targets, loads: vec![], first: 0, chunk: 0, part };
        if let Some(part) = &load.part {
            load.first = part.last.chunk + 1;
            load.chunk = load.first;
            // What this run did itself is counted already.
            tally.before[0] = (
                part.rows.saturating_sub(tally.rows[0]),
                part.rejected.saturating_sub(tally.rejected[0].count),
            );
        }
        if unit.streams[0].read == Read::Resume {
            self.resume(&mut load, tally, &starts)
        } else {
            self.table(&mut load, tally, &starts)
        }
    }

    /// Runs that died between a commit and writing it down left commits marked as pending. Their
    /// outcome does not matter for this load, but the record should be right, and a group that was
    /// only partly committed must be noticed.
    fn settle_old(&mut self, unit: &Unit, tally: &mut Tally, at_most_once: bool) -> Result<()> {
        let mut ours: Vec<_> = unit.targets().map(label).collect();
        ours.sort();
        let pending = match self.store.pending(&self.plan.pipeline) {
            Ok(pending) => pending,
            Err(e) => {
                self.record(Err(e));
                return Ok(());
            }
        };
        for (session, chunk, _) in pending.into_iter().filter(|p| p.2 == ours) {
            if at_most_once {
                // Nobody will ever know, so there is no point in asking again with every run.
                let settled = self.store.settle(&session, chunk, Outcome::Unknown);
                self.record(settled);
                continue;
            }
            match self.sink(Request::LookupCommit { run_id: session.clone(), chunk }) {
                Ok(Response::Lookup { receipts }) => {
                    let settled =
                        self.store.settle(&session, chunk, Outcome::known(receipts.is_some()));
                    self.record(settled);
                }
                Ok(other) => return pair_sink(self.pair.as_ref()).unexpected(&other),
                Err(e) => {
                    tally.partial = e.class == ErrorClass::Fatal && ours.len() > 1;
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// Reads rows as they are now: whole tables, or windows of a cursor.
    fn table(&mut self, load: &mut Load, tally: &mut Tally, starts: &[Start]) -> Result<End> {
        let unit = load.unit;
        let tuning = &self.runner.tuning;
        let mut loaded: Vec<Option<Bound>> = starts.iter().map(Start::cursor).collect();
        if let Some(part) = &load.part {
            loaded = vec![part.loaded.clone()];
        }
        let seen = self.open(unit, ReadMode::Table)?;
        let mut steps = vec![];
        for ((s, loaded), seen) in unit.streams.iter().zip(&loaded).zip(&seen) {
            let step = match (&s.read, seen) {
                (Read::Cursor { column }, Some(seen)) => {
                    let merge = s.write == WriteMode::Merge;
                    let step = cursor::next(column, merge, loaded.as_ref(), seen, tuning.lookback);
                    let step = step.map_err(|e| e.context(label(&s.source)))?;
                    if let Some(warning) = &step.warning {
                        self.warn(label(&s.target), warning.clone());
                    }
                    Some(step)
                }
                (Read::Cursor { column }, None) => {
                    let why = format!("reported no newest value for cursor {column:?}");
                    return Err(pair_source(self.pair.as_ref()).blame(Error::fatal(why)));
                }
                _ => match (&unit.divide_by, seen) {
                    (Some(key), Some(seen)) => {
                        Some(cursor::rest_of_table(key, loaded.as_ref(), seen))
                    }
                    _ => None,
                },
            };
            steps.push(step);
        }
        // An empty result still creates a target that is missing, but otherwise changes nothing.
        let exists = unit.streams.iter().all(|s| s.read != Read::Full)
            && load.targets.iter().all(|t| t.schema.is_some());
        if exists && steps.iter().all(|s| s.as_ref().is_some_and(|s| s.idle)) {
            tally.waiting = self.waiting(&steps, &vec![0; steps.len()]);
            return Ok(End::Done);
        }
        // A merge reads the newest rows again even if nothing has a newer value.
        let same = |(s, loaded): (&Option<Step>, &Option<Bound>)| {
            s.as_ref().is_some_and(|s| s.idle || s.upto == *loaded)
        };
        let again = exists && steps.iter().zip(&loaded).all(same);
        if again && self.memory.as_ref().is_some_and(|m| m.is_quiet(unit, &seen)) {
            return Ok(End::Done);
        }

        let wanted = tuning.chunk_rows.max(1);
        let mut width = match &steps[..] {
            [Some(step)] if unit.large => step.span().map(|span| {
                let chunks = unit.streams[0].est_rows.map_or(16, |rows| rows.div_ceil(wanted));
                (span / i128::from(chunks.max(1))).max(1)
            }),
            _ => None,
        };
        loop {
            let piece = width.and_then(|w| steps[0].as_mut()?.split(w));
            let last = piece.is_none();
            if let (true, true, Some(rest)) = (last, unit.divide_by.is_some(), &mut steps[0]) {
                cursor::to_the_end(rest);
            }
            let now: Vec<Option<Step>> = if last { steps.clone() } else { vec![piece] };
            if load.chunk > load.first {
                // Rows changed since then have a cursor above the first view's newest value, so the
                // next run gets them.
                let seen = self.open(unit, ReadMode::Table)?;
                let nulls = |s: &Option<CursorBounds>| s.as_ref().is_some_and(|s| s.has_nulls);
                if unit.streams[0].write == WriteMode::Append && seen.iter().any(nulls) {
                    return Err(Error::config(
                        "rows without a cursor value appeared while loading. Give them one, or \
                         merge by key instead",
                    ));
                }
            }
            let windows = now.iter().map(|s| s.as_ref().map(|s| s.window.clone())).collect();
            let Some(moved) = self.fill(load, windows, tally)? else {
                // A replace cannot go on with other columns, so it starts again.
                tally.part = None;
                return Ok(End::Again);
            };
            self.source(Request::FinishRead)?;
            if exists && last && load.chunk == load.first && moved.nothing() {
                tally.waiting = self.waiting(&now, &moved.rows);
                tally.reject(&moved);
                if let Some(memory) = self.memory.as_mut().filter(|_| again) {
                    memory.read_again(unit, seen);
                }
                return Ok(End::Done);
            }
            if last {
                some_are_good(unit, tally, &moved)?;
            }
            let done = moved.done(unit);
            for ((loaded, step), rows) in loaded.iter_mut().zip(&now).zip(&done) {
                if let Some(step) = step {
                    *loaded = step.after(loaded.as_ref(), *rows);
                }
            }
            let reached = unit.streams.iter().zip(&loaded).map(|(s, loaded)| match &s.read {
                Read::Cursor { column } => {
                    Reached::Cursor { column: column.clone(), loaded: loaded.clone() }
                }
                _ if !last => {
                    let key = s.key[0].clone();
                    let schema = load.loads[0].schema.clone();
                    let (rows, rejected) = tally.total(0, &moved);
                    Reached::Part { key, loaded: loaded.clone(), schema, rows, rejected }
                }
                _ => Reached::Full,
            });
            let same_session = self.commit(load, tally, &moved, last, reached.collect())?;
            if last {
                tally.waiting = self.waiting(&now, &done);
                if let Some(memory) = self.memory.as_mut().filter(|_| again) {
                    tally.repeats = tally.commits;
                    memory.read_again(unit, seen);
                }
                return Ok(End::Done);
            }
            if !same_session {
                return Ok(End::Again);
            }
            width = width.map(|w| cursor::next_width(w, moved.rows[0], wanted));
            load.chunk += 1;
        }
    }

    /// What an append leaves for later, given the last window of each stream and its rows.
    fn waiting(&self, steps: &[Option<Step>], rows: &[u64]) -> Vec<Option<Waiting>> {
        let merge = pair_sink(self.pair.as_ref()).capabilities().require(Feature::Merge).is_ok();
        let each = steps.iter().zip(rows).map(|(step, rows)| {
            let step = step.as_ref()?;
            let (value, certain) = step.waiting(*rows)?;
            let (column, value) = (step.window.cursor.clone(), value.clone());
            Some(Waiting { column, value, certain, next: load_at_once(merge) })
        });
        each.collect()
    }

    /// Reads whatever is new since a position, until there is no more.
    fn resume(&mut self, load: &mut Load, tally: &mut Tally, starts: &[Start]) -> Result<End> {
        let unit = load.unit;
        let position = |s: &Start| match &s.reached {
            Some(Reached::Resume { position }) => Some(position.clone()),
            _ => None,
        };
        let committed = position(&starts[0]);
        if let Some(position) = &committed {
            // The run that committed it may have died before saying so.
            if self.memory.as_ref().is_none_or(|m| !m.has_told(unit, position)) {
                self.source(Request::Acknowledge { position: position.clone() })?;
                self.told(unit, position);
            }
        }
        let ahead = self.memory.as_ref().and_then(|m| m.ahead(unit, committed.as_ref()?));
        let mut position = ahead.or(committed.clone());
        let chunks = pair_sink(self.pair.as_ref()).capabilities().require(Feature::Chunks).is_ok();
        let max_rows = unit.large.then_some(self.runner.tuning.chunk_rows.max(1));
        let exists = load.targets.iter().all(|t| t.schema.is_some());
        loop {
            self.open(unit, ReadMode::Resume { position: position.clone(), max_rows })?;
            let windows = vec![None; unit.streams.len()];
            let Some(moved) = self.fill(load, windows, tally)? else { return Ok(End::Again) };
            let end = match self.source(Request::FinishRead)? {
                Response::ReadFinished(end) => end,
                other => return pair_source(self.pair.as_ref()).unexpected(&other),
            };
            let Some(reached) = end.position else {
                let e = Error::fatal("finished a resumed read without a position");
                return Err(pair_source(self.pair.as_ref()).blame(e));
            };
            let empty = moved.nothing();
            let stuck = empty && position.as_ref() == Some(&reached);
            if stuck && end.more {
                let e = Error::fatal("says there is more, but its position does not move");
                return Err(pair_source(self.pair.as_ref()).blame(e));
            }
            if stuck && exists && load.chunk == 0 {
                tally.reject(&moved);
                return Ok(End::Done);
            }
            // Bad rows count as something, and a target that must change is changed now.
            let nothing = empty
                && !end.more
                && exists
                && moved.rejected.iter().all(|r| r.count == 0)
                && load.loads.iter().all(|l| l.alter.is_empty());
            if let (true, 0, Some(memory), Some(committed)) =
                (nothing, load.chunk, &mut self.memory, &committed)
            {
                if memory.goes_ahead(unit, committed, &reached) {
                    return Ok(End::Done);
                }
            }
            let saved = Reached::Resume { position: reached.clone() };
            tally.more = end.more;
            let more = end.more && self.turn_ends.is_none_or(|end| Instant::now() < end);
            // Without chunks, every commit is a session of its own.
            let last = !more || !chunks;
            let saved = vec![saved; unit.streams.len()];
            let same_session = self.commit(load, tally, &moved, last, saved)?;
            tally.repeats += u32::from(nothing);
            let told = self.source(Request::Acknowledge { position: reached.clone() });
            match told {
                Ok(_) => self.told(unit, &reached),
                Err(_) if self.cancel.is_set() => {}
                Err(e) => {
                    let why = format!("{}. The next run tells the source again", e.message);
                    self.warn(unit.label(), why);
                }
            }
            if !more {
                return Ok(End::Done);
            }
            if last || !same_session {
                return Ok(End::Again);
            }
            position = Some(reached);
            load.chunk += 1;
        }
    }

    fn told(&mut self, unit: &Unit, position: &serde_json::Value) {
        if let Some(memory) = &mut self.memory {
            memory.told(unit, position);
        }
    }

    fn open(&mut self, unit: &Unit, mode: ReadMode) -> Result<Vec<Option<CursorBounds>>> {
        let open = |s: &StreamPlan| StreamOpen {
            stream: s.source.clone(),
            cursor: match &s.read {
                Read::Cursor { column } => Some(column.clone()),
                _ => unit.divide_by.clone(),
            },
            repeats: s.write == WriteMode::Merge,
        };
        let streams = unit.streams.iter().map(open).collect();
        match self.source(Request::OpenRead(OpenSpec { streams, mode }))? {
            Response::ReadOpened(o) if o.cursors.len() == unit.streams.len() => Ok(o.cursors),
            other => pair_source(self.pair.as_ref()).unexpected(&other),
        }
    }

    /// Moves one chunk into staging. `None` if the schema changed since the last chunk, which needs
    /// a new session because the target has changed as well.
    fn fill(
        &mut self,
        load: &mut Load,
        windows: Vec<Option<Window>>,
        tally: &Tally,
    ) -> Result<Option<Moved>> {
        let (mut loads, mut queue) = (vec![], VecDeque::new());
        for ((stream, s), window) in (0..).zip(&load.unit.streams).zip(windows) {
            let i = stream as usize;
            // Of a percentage, one lane sees too little to judge.
            let left = match s.max_rejected {
                Limit::Rows(n) => {
                    n.saturating_sub(tally.before[i].1).saturating_sub(tally.rejected[i].count)
                }
                Limit::Percent(_) | Limit::All => u64::MAX,
            };
            let target = &load.targets[i];
            let spec = ReadSpec {
                columns: s.columns.clone(),
                window,
                target_partitions: self.plan.lanes,
                max_rejected: left,
                required: required(s, target),
                keep_rejected: s.errors.is_some(),
            };
            let plan = match self.source(Request::PlanRead { stream, spec })? {
                Response::ReadPlan(plan) => plan,
                other => return pair_source(self.pair.as_ref()).unexpected(&other),
            };
            let next = stream_load(s, &plan, target, load.unit.large)
                .map_err(|e| of_target(load.unit, s, e))?;
            let sink = pair_sink(self.pair.as_ref());
            next.check(sink.capabilities()).map_err(|e| sink.blame(e))?;
            loads.push(next);
            queue.extend(plan.partitions.into_iter().map(|p| (stream, p)));
        }
        if load.part.as_ref().is_some_and(|part| loads[0].schema != part.schema) {
            return Ok(None);
        }
        for (e, target) in load.unit.errors.iter().zip(&load.targets[load.unit.streams.len()..]) {
            loads.push(errors_load(e.write, target)?);
        }
        if load.loads.is_empty() {
            self.sink(Request::Prepare { streams: loads.clone() })?;
            load.loads = loads;
        } else if !std::iter::zip(&load.loads, &loads).all(|(a, b)| same_load(a, b)) {
            return Ok(None);
        }
        let mut moved = self.lanes(load, queue)?;
        // Each partition was allowed the whole number, so only now is the total known.
        for (i, s) in load.unit.streams.iter().enumerate() {
            let (rows, rejected) = tally.total(i, &moved);
            if s.max_rejected.exceeded(rejected, rows + rejected) {
                let such = moved.rejected[i].samples.join("; ");
                return Err(of_target(load.unit, s, too_many(s.max_rejected, &such)));
            }
        }
        moved.saves = load
            .unit
            .streams
            .iter()
            .zip(&moved.rejected)
            .any(|(s, r)| s.errors.is_some() && r.count > 0);
        for (k, e) in load.unit.errors.iter().enumerate() {
            let mut rows = 0;
            if moved.rejected[e.of].count > 0 {
                let stream = (load.unit.streams.len() + k) as u32;
                let slot = Slot { stream, partition: 0, chunk: load.chunk };
                let id = self.next_id();
                rows = self.send_rejected(id, pair_sink(self.pair.as_ref()), e.of, slot)?;
                self.moved += rows;
            }
            moved.rows.push(rows);
        }
        Ok(Some(moved))
    }

    /// Moves the bad rows of one stream into staging.
    fn send_rejected(&self, id: u64, sink: &Connector, stream: usize, slot: Slot) -> Result<u64> {
        let lane = LaneSpec::new(self.lanes, &id.to_string())?;
        let patience = self.patience();
        sink.call(Request::BindLane { lane: lane.clone() }, &patience)?;
        let source = pair_source(self.pair.as_ref());
        let write = sink.send(Request::WriteLane { lane: lane.clone(), slot })?;
        let (stream, run_id) = (stream as u32, self.id.to_string());
        let read = Request::ReadRejected { stream, lane: lane.clone(), run_id };
        let read = source.send(read)?;
        let read = patience.wait(|t| read.wait_timeout(t))?.map_err(|e| source.blame(e));
        let written = match (&read, patience.wait(|t| write.wait_timeout(t))) {
            // One that broke off is not the one to blame.
            (Err(e), _) if e.class != ErrorClass::LaneBroken => return Err(e.clone()),
            (_, written) => written?.map_err(|e| sink.blame(e))?,
        };
        let _ = std::fs::remove_file(&lane.path);
        match (read?, written) {
            (Response::Read { rows, .. }, Response::Written(w)) if w.rows == rows => Ok(rows),
            _ => Err(Error::fatal("bad rows were lost on their way to the destination")),
        }
    }

    /// Saves bad rows through a sink that commits only one target at a time. This comes before the
    /// data: a crash in between may save a bad row twice, but never loses one.
    fn save_apart(&mut self, load: &Load, moved: &Moved) -> Result<()> {
        for (i, s) in load.unit.streams.iter().enumerate() {
            let Some(target) = s.errors.as_ref().filter(|_| load.unit.errors.is_empty()) else {
                continue;
            };
            let (count, replace) = (moved.rejected[i].count, s.write == WriteMode::Replace);
            if count == 0 && !replace {
                continue;
            }
            let saved = self.save_one(load, i, target, count, replace);
            saved.map_err(|e| {
                // The data has not been touched, whatever became of these.
                let class = match e.class {
                    ErrorClass::CommitUnknown | ErrorClass::Disconnected => ErrorClass::Transient,
                    class => class,
                };
                let e = Error { class, ..e };
                e.context(format!("saving bad rows in {}", label(target)))
            })?;
        }
        Ok(())
    }

    fn save_one(
        &mut self,
        load: &Load,
        i: usize,
        target: &StreamId,
        count: u64,
        replace: bool,
    ) -> Result<()> {
        let patience = self.patience();
        let sink = match self.apart.take() {
            Some(sink) => sink,
            None => Connector::configured(
                self.runner,
                Role::Errors,
                self.pipeline,
                &self.plan.names,
                &patience,
            )?,
        };
        // Never the same twice: the next attempt may come to this commit with other rows.
        let run_id = format!("{}-e{i}-{}", load.session, load.chunk);
        let pipeline = self.plan.pipeline.clone();
        let streams = vec![target.clone()];
        let request = Request::LockTarget { pipeline, streams, run_id, at_most_once: true };
        let status = match sink.call(request, &patience)? {
            Response::Locked { mut streams } if streams.len() == 1 => streams.remove(0),
            other => return sink.unexpected(&other),
        };
        errors_ours(target, &status)?;
        if status.at_most_once {
            return Err(unsaved());
        }
        // Without any, there is nothing to make a file for, unless an old one must be emptied.
        if count > 0 || status.schema.is_some() {
            // The planner makes sure that a replace has just one commit.
            let write = if replace { WriteMode::Replace } else { WriteMode::Append };
            let streams = vec![errors_load(write, &status)?];
            sink.call(Request::Prepare { streams }, &patience)?;
            let mut rows = 0;
            if count > 0 {
                let (id, slot) = (self.next_id(), Slot { stream: 0, partition: 0, chunk: 0 });
                rows = self.send_rejected(id, &sink, i, slot)?;
            }
            let streams = vec![StreamCommit { staged_rows: rows, state: errors_state() }];
            sink.call(Request::Commit(CommitSpec { chunk: 0, last: true, streams }), &patience)?;
        }
        self.apart = Some(sink);
        Ok(())
    }

    /// Runs lanes side by side until every partition was moved, or the first failure.
    fn lanes(&mut self, load: &Load, mut queue: VecDeque<(u32, Partition)>) -> Result<Moved> {
        #[derive(Default)]
        struct Lane {
            stream: usize,
            path: std::path::PathBuf,
            read: Option<u64>,
            written: Option<u64>,
        }
        let n = load.unit.streams.len();
        let mut moved =
            Moved { rows: vec![0; n], rejected: vec![Rejected::default(); n], saves: false };
        let (tx, rx) = channel::<(u64, bool, Result<Response>)>();
        let mut running = HashMap::<u64, Lane>::new();
        let before = self.moved;
        let mut progress = (Instant::now(), None::<client::InFlight>);
        loop {
            while running.len() < self.plan.lanes as usize {
                let Some((stream, partition)) = queue.pop_front() else { break };
                let id = self.next_id();
                let spec = LaneSpec::new(self.lanes, &id.to_string())?;
                self.sink(Request::BindLane { lane: spec.clone() })?;
                let slot = Slot { stream, partition: partition.index, chunk: load.chunk };
                let pair = self.pair.as_ref().expect("started");
                let write = pair.sink.send(Request::WriteLane { lane: spec.clone(), slot })?;
                let read = Request::ReadPartition { stream, partition, lane: spec.clone() };
                let read = pair.source.send(read)?;
                for (is_read, waiting) in [(true, read), (false, write)] {
                    let tx = tx.clone();
                    // Ends when the connector answers or dies, so it cannot leak.
                    std::thread::spawn(move || drop(tx.send((id, is_read, waiting.wait()))));
                }
                let lane = Lane { stream: stream as usize, path: spec.path, ..Lane::default() };
                running.insert(id, lane);
            }
            if running.is_empty() {
                break;
            }
            let reply = match rx.recv_timeout(crate::process::POLL) {
                Ok(reply) => Some(reply),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => unreachable!("a sender is kept"),
            };
            self.cancel.check()?;
            self.report(load.unit, before, &mut progress);
            let Some((id, is_read, reply)) = reply else { continue };
            let lane = running.get_mut(&id).expect("a lane answers twice");
            match reply {
                Ok(Response::Read { rows, rejected }) if is_read => {
                    lane.read = Some(rows);
                    add(&mut moved.rejected[lane.stream], &rejected);
                }
                Ok(Response::Written(w)) if !is_read => lane.written = Some(w.rows),
                Ok(other) => {
                    let pair = self.pair.as_ref();
                    let from = if is_read { pair_source(pair) } else { pair_sink(pair) };
                    return from.unexpected(&other);
                }
                Err(e) => {
                    let limit = load.unit.streams[lane.stream].max_rejected;
                    let e = match e.class {
                        ErrorClass::BadRows if limit != Limit::NONE => too_many(limit, &e.message),
                        _ => e,
                    };
                    let blame = |is_read, e| {
                        let pair = self.pair.as_ref();
                        if is_read { pair_source(pair) } else { pair_sink(pair) }.blame(e)
                    };
                    let mut worst = (cause(&e), blame(is_read, e));
                    // One side's failure breaks the lane for the other, and either may be first.
                    let until = Instant::now() + OTHER_SIDE;
                    while worst.0 > 0 {
                        let left = until.saturating_duration_since(Instant::now());
                        match rx.recv_timeout(left) {
                            Ok((_, is_read, Err(e))) if cause(&e) < worst.0 => {
                                worst = (cause(&e), blame(is_read, e));
                            }
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                    return Err(worst.1);
                }
            }
            if let (Some(read), Some(written)) = (lane.read, lane.written) {
                if read != written {
                    let why = format!("{read} rows were read but {written} staged");
                    return Err(Error::fatal(why));
                }
                moved.rows[lane.stream] += written;
                self.moved += written;
                let _ = std::fs::remove_file(&lane.path);
                running.remove(&id);
            }
        }
        Ok(moved)
    }

    /// Asks the sink now and then how many rows it has moved, never waiting for the answer.
    fn report(
        &mut self,
        unit: &Unit,
        before: u64,
        state: &mut (Instant, Option<client::InFlight>),
    ) {
        let (asked, waiting) = state;
        let answer = waiting.as_ref().and_then(|w| w.wait_timeout(Duration::ZERO));
        if let Some(answer) = answer {
            *waiting = None;
            if let Ok(Response::Progress { rows }) = answer {
                // Counted by the process, which also did earlier chunks and streams.
                let rows = rows.saturating_sub(before);
                (self.events)(Event::Progress { stream: unit.label(), rows });
            }
        } else if waiting.is_none() && asked.elapsed() >= PROGRESS {
            *asked = Instant::now();
            *waiting = pair_sink(self.pair.as_ref()).send(Request::Progress).ok();
        }
    }
}

const NO_RECORD: &str =
    "this destination keeps no record of what was sent, so it is not tried again";

/// One session: from taking the lock until the last commit under it.
struct Load<'a> {
    unit: &'a Unit,
    session: String,
    targets: Vec<TargetStatus>,
    /// What the sink was prepared for.
    loads: Vec<StreamLoad>,
    /// Where this process began. Above zero only when continuing a replace.
    first: u32,
    chunk: u32,
    part: Option<Part>,
}

pub(crate) const CONTINUED: &str = "an unfinished load goes on after its last commit";

/// Only a hint, so trouble with the local database means starting again.
pub(crate) fn unfinished_session(store: &Store, pipeline: &str, unit: &Unit) -> Option<String> {
    store.unfinished(pipeline, &label(&unit.streams[0].target)).ok().flatten()
}

pub(crate) fn unfinished(
    pipeline: &Pipeline,
    unit: &Unit,
    session: &str,
    targets: &[TargetStatus],
) -> Option<Part> {
    unit.divide_by.as_ref()?;
    let connector = &pipeline.source.connector;
    memory::unfinished(&pipeline.name, connector, &unit.streams[0], session, &targets[0])
}

impl Run<'_> {
    /// Commits one chunk. `false` if that took a new sink process, so this session is over.
    fn commit(
        &mut self,
        load: &Load,
        tally: &mut Tally,
        moved: &Moved,
        last: bool,
        reached: Vec<Reached>,
    ) -> Result<bool> {
        self.cancel.check()?;
        self.save_apart(load, moved)?;
        let connector = &self.pipeline.source.connector;
        let saved = load.unit.streams.iter().zip(reached).zip(&moved.rows);
        let mut streams: Vec<_> = saved
            .map(|((s, reached), rows)| {
                let saved = Saved::new(&self.plan.pipeline, connector, s, reached);
                let state = serde_json::to_value(saved).expect("serializable");
                StreamCommit { staged_rows: *rows, state }
            })
            .collect();
        let errors = moved.rows.iter().skip(load.unit.streams.len());
        streams.extend(errors.map(|n| StreamCommit { staged_rows: *n, state: errors_state() }));
        let targets = load.unit.targets().zip(&streams);
        let targets =
            targets.map(|(s, c)| (label(s), c.staged_rows, c.state.to_string())).collect();
        let (session, chunk) = (load.session.as_str(), load.chunk);
        let pipeline = &self.plan.pipeline;
        let new = NewCommit { session, chunk, last, pipeline, run_id: self.id, targets };
        let begun = self.store.begin_commit(&new);
        self.record(begun);

        let spec = CommitSpec { chunk, last, streams };
        let expected = spec.receipts(session);
        let sink = pair_sink(self.pair.as_ref());
        // Even a cancelled run waits a moment, as not knowing would be worse.
        let patience = Patience::AfterCancel(self.cancel.clone(), AFTER_CANCEL);
        let doubt = match sink.call(Request::Commit(spec), &patience) {
            Ok(Response::Committed { receipts }) if receipts == expected => None,
            Ok(_) => Some(format!("{} answered with a wrong receipt", sink.name)),
            Err(e) => match e.class {
                ErrorClass::CommitUnknown | ErrorClass::Disconnected => Some(e.message),
                ErrorClass::Cancelled => Some("cancelled while committing".into()),
                // Any other class promises that nothing changed.
                _ => {
                    let settled = self.store.settle(session, chunk, Outcome::NotCommitted);
                    self.record(settled);
                    // Another run may have cleared what was collected so far.
                    tally.refused =
                        chunk > 0 && chunk == load.first && e.class == ErrorClass::Fatal;
                    return Err(e);
                }
            },
        };
        let direct = doubt.is_none();
        if let (Some(doubt), true) = (&doubt, load.targets.iter().any(|t| t.at_most_once)) {
            let settled = self.store.settle(session, chunk, Outcome::Unknown);
            self.record(settled);
            tally.unknown = Some(NO_RECORD.into());
            return Err(Error::new(ErrorClass::CommitUnknown, doubt));
        }
        if let Some(doubt) = doubt {
            let landed = match self.look_up(load, &expected, &patience) {
                Ok(landed) => landed,
                Err(e) => {
                    if e.class == ErrorClass::Fatal && expected.len() > 1 {
                        tally.partial = true;
                        return Err(e.context(doubt));
                    }
                    tally.unknown = Some(format!("looking up the receipt failed: {e}"));
                    return Err(Error::new(ErrorClass::CommitUnknown, doubt));
                }
            };
            let settled = self.store.settle(session, chunk, Outcome::known(landed));
            self.record(settled);
            if !landed {
                tally.resolved = Some(
                    "a commit ended without an answer, but the destination holds no receipt for it"
                        .into(),
                );
                let why = format!("{doubt}. The commit had not taken effect");
                return Err(Error::new(ErrorClass::Disconnected, why));
            }
            let how = "a commit ended without an answer, but its receipt is in the destination";
            tally.resolved = Some(how.into());
            self.warn(load.unit.label(), format!("{doubt}: {how}, so it counts"));
        } else {
            let settled = self.store.settle(session, chunk, Outcome::Committed);
            self.record(settled);
        }
        tally.part = (load.unit.divide_by.is_some() && !last).then(|| load.session.clone());
        tally.commits += 1;
        tally.rows.iter_mut().zip(&moved.rows).for_each(|(sum, rows)| *sum += rows);
        tally.reject(moved);
        let rows = moved.rows.iter().take(load.unit.streams.len()).sum();
        let stream = load.unit.label();
        (self.events)(Event::Committed { stream, chunk: tally.commits, rows });
        Ok(direct)
    }

    /// Was this chunk committed? Asks a new process, which can only take the lock once whatever
    /// the old one started is over.
    fn look_up(
        &mut self,
        load: &Load,
        expected: &[CommitReceipt],
        patience: &Patience,
    ) -> Result<bool> {
        let Some(Pair { source, sink }) = self.pair.take() else { unreachable!("started") };
        drop(sink); // Kills it.
        let mut failures = 0;
        loop {
            // Under the same name, or an unfinished replace would be cleared away.
            let session = load.session.clone();
            let ask = || {
                let sink = Connector::configured(
                    self.runner,
                    Role::Sink,
                    self.pipeline,
                    &self.plan.names,
                    patience,
                )?;
                sink.call(lock_request(&self.plan.pipeline, load.unit, &session), patience)?;
                let (run_id, chunk) = (load.session.clone(), load.chunk);
                match sink.call(Request::LookupCommit { run_id, chunk }, patience)? {
                    Response::Lookup { receipts: None } => Ok((sink, false)),
                    Response::Lookup { receipts: Some(r) } if r == expected => Ok((sink, true)),
                    other => sink.unexpected(&other),
                }
            };
            match ask() {
                Ok((sink, landed)) => {
                    self.moved = 0;
                    self.pair = Some(Pair { source, sink });
                    return Ok(landed);
                }
                Err(e) => {
                    let again = matches!(e.class, ErrorClass::Transient | ErrorClass::Disconnected);
                    failures += 1;
                    if !again || failures > self.runner.tuning.retries {
                        return Err(e);
                    }
                    let wait =
                        self.runner.tuning.backoff.saturating_mul(1 << (failures - 1).min(6));
                    let (stream, error) = (load.unit.label(), e.message);
                    (self.events)(Event::Retrying { stream, error, wait });
                    let until = Instant::now() + wait;
                    patience.wait(|t| {
                        std::thread::sleep(t);
                        (Instant::now() >= until).then_some(())
                    })?;
                }
            }
        }
    }
}

impl Start {
    fn cursor(&self) -> Option<Bound> {
        match &self.reached {
            Some(Reached::Cursor { loaded, .. }) => loaded.clone(),
            _ => None,
        }
    }
}

impl Tally {
    /// Rows and bad rows of a stream, from the beginning of its load up to and with `moved`.
    fn total(&self, i: usize, moved: &Moved) -> (u64, u64) {
        let (rows, rejected) = self.before[i];
        (
            rows + self.rows[i] + moved.rows[i],
            rejected + self.rejected[i].count + moved.rejected[i].count,
        )
    }
    fn reject(&mut self, moved: &Moved) {
        self.rejected.iter_mut().zip(&moved.rejected).for_each(|(sum, r)| add(sum, r));
    }
}

fn add(sum: &mut Rejected, r: &Rejected) {
    sum.count += r.count;
    let room = SAMPLES.saturating_sub(sum.samples.len());
    sum.samples.extend(r.samples.iter().take(room).cloned());
}

fn pair_source(pair: Option<&Pair>) -> &Connector {
    &pair.expect("started").source
}
fn pair_sink(pair: Option<&Pair>) -> &Connector {
    &pair.expect("started").sink
}

pub(crate) fn lock_request(pipeline: &str, unit: &Unit, session: &str) -> Request {
    let streams = unit.targets().cloned().collect();
    Request::LockTarget {
        pipeline: pipeline.into(),
        streams,
        run_id: session.into(),
        at_most_once: true,
    }
}

/// For each stream of a unit, another pipeline name under which the same stream was loaded into the
/// same target. The local database only knows which names to ask for; the destination answers. Must
/// come before the pipeline's own lock, which the last of these replaces.
pub(crate) fn former_names(
    store: &Store,
    pipeline: &Pipeline,
    unit: &Unit,
    ask: impl Fn(Request) -> Result<Response>,
) -> Result<Vec<Option<String>>> {
    let mut former = vec![None; unit.streams.len()];
    for (i, s) in unit.streams.iter().enumerate().filter(|(_, s)| s.read != Read::Full) {
        let target = label(&s.target);
        if store.loaded_before(&pipeline.name, &target).unwrap_or(false) {
            continue;
        }
        for name in store.other_loaders(&pipeline.name, &target).unwrap_or_default() {
            let session = format!("look-{}", crate::new_id()?);
            let Response::Locked { streams } = ask(lock_request(&name, unit, &session))? else {
                continue;
            };
            let last = streams.get(i).and_then(|t| t.last_commit.as_ref());
            if memory::same_stream(&name, &pipeline.source.connector, s, last) {
                former[i] = Some(name);
                break;
            }
        }
    }
    Ok(former)
}

/// Says which target of a group an error is about. Alone, it is what the failure names anyway.
pub(crate) fn of_target(unit: &Unit, s: &StreamPlan, e: Error) -> Error {
    if unit.streams.len() > 1 {
        e.context(label(&s.target))
    } else {
        e
    }
}

/// Where each stream continues, according to its target.
pub(crate) fn starts(
    store: &Store,
    pipeline: &Pipeline,
    unit: &Unit,
    targets: &[TargetStatus],
    former: &[Option<String>],
) -> Result<Vec<Start>> {
    let mut starts = vec![];
    for (i, (s, target)) in unit.streams.iter().zip(targets).enumerate() {
        let name = label(&s.target);
        // An unreadable record is treated like a lost one.
        let before = store.loaded_before(&pipeline.name, &name).unwrap_or(false);
        let start = start(
            &pipeline.name,
            &pipeline.source.connector,
            s,
            target,
            before,
            former.get(i).and_then(Option::as_deref),
        );
        starts.push(start.map_err(|e| of_target(unit, s, e))?);
    }
    let resumed = unit.streams[0].read == Read::Resume;
    if resumed && starts.iter().any(|s| s.reached != starts[0].reached) {
        // There is one position for all of them.
        if unit.streams.iter().any(|s| s.write == WriteMode::Append) {
            return Err(Error::config(
                "streams that are loaded together stopped at different positions, and appending \
                 again could duplicate rows. Drop all their targets to start over",
            ));
        }
        let why = "everything is read again, because the streams stopped at different positions";
        starts.fill(Start { reached: None, why: why.into() });
    }
    Ok(starts)
}

fn too_many(limit: Limit, such: &str) -> Error {
    let why = format!("more than the {limit} bad rows allowed, such as: {such}");
    Error::new(ErrorClass::BadRows, why)
}

/// A whole table without a single good row is a mistake somewhere, and must not empty the target.
fn some_are_good(unit: &Unit, tally: &Tally, moved: &Moved) -> Result<()> {
    for (i, s) in unit.streams.iter().enumerate() {
        let (rows, rejected) = tally.total(i, moved);
        let whole = s.read == Read::Full && s.max_rejected != Limit::All;
        if whole && rows == 0 && rejected > 0 {
            let such = [&tally.rejected[i], &moved.rejected[i]];
            let such: Vec<_> = such.iter().flat_map(|r| &r.samples).take(3).cloned().collect();
            let why = format!("every row is bad, such as: {}", such.join("; "));
            return Err(of_target(unit, s, Error::new(ErrorClass::BadRows, why)));
        }
    }
    Ok(())
}

/// Columns that need a value whatever the source says: users may have forbidden nulls in their own
/// table, and a merge cannot find a row without its key.
pub(crate) fn required(s: &StreamPlan, target: &TargetStatus) -> Vec<String> {
    if s.write == WriteMode::Replace {
        return vec![];
    }
    let target = target.schema.iter().flat_map(|t| &t.fields).filter(|f| !f.nullable);
    let key = s.key.iter().filter(|_| s.write == WriteMode::Merge);
    target.map(|f| &f.name).chain(key).cloned().collect()
}

fn errors_state() -> serde_json::Value {
    serde_json::json!({ "elver": 1, "errors": true })
}

/// They are committed before the data and again if that is tried again, which takes receipts.
pub(crate) fn unsaved() -> Error {
    Error::config(
        "bad rows cannot be saved here, because this destination keeps no record of what was \
         loaded; leave out `errors`, and allow some with `max_rejected`",
    )
}

/// Never writes bad rows into a table that is something else.
fn errors_ours(id: &StreamId, target: &TargetStatus) -> Result<()> {
    let Some(schema) = &target.schema else { return Ok(()) };
    let has = |f: &Field| schema.fields.iter().any(|t| t.name == f.name);
    if errors_schema().fields.iter().all(has) {
        return Ok(());
    }
    Err(Error::config(format!(
        "bad rows would go to {}, which exists and holds something else; give them another name \
         with `errors`",
        label(id)
    )))
}

pub(crate) fn errors_are_ours(unit: &Unit, targets: &[TargetStatus]) -> Result<()> {
    let targets = targets.iter().skip(unit.streams.len());
    unit.errors.iter().zip(targets).try_for_each(|(e, t)| errors_ours(&e.target, t))
}

fn errors_load(mode: WriteMode, target: &TargetStatus) -> Result<StreamLoad> {
    let schema = errors_schema();
    let key = if mode == WriteMode::Merge { vec![errors::ID.into()] } else { vec![] };
    Ok(StreamLoad {
        alter: alter(&schema, target, mode)?,
        schema,
        mode,
        key,
        changes: false,
        dedup_cursor: None,
        errors: true,
        chunks: false,
    })
}

/// What an existing target needs before rows of this schema fit. Only a replace, whose table is
/// made anew, may allow nulls: elsewhere [`required`] keeps them away.
pub(crate) fn alter(
    schema: &Schema,
    target: &TargetStatus,
    mode: WriteMode,
) -> Result<Vec<SchemaChange>> {
    match &target.schema {
        Some(existing) => {
            for f in &schema.fields {
                let same = |t: &&Field| t.name.to_lowercase() == f.name.to_lowercase();
                let exact = existing.fields.iter().any(|t| t.name == f.name);
                if let (false, Some(t)) = (exact, existing.fields.iter().find(same)) {
                    let why = format!(
                        "column {:?} of the source and {:?} of the target differ only in case, \
                         which many databases ignore",
                        f.name, t.name
                    );
                    return Err(Error::new(ErrorClass::Schema, why));
                }
            }
            // A history of changes has two extra columns, which no source knows about.
            let ours = |f: &&Field| f.name != DELETED && f.name != SEQUENCE;
            let fields = existing.fields.iter().filter(ours).cloned().collect();
            let mut changes = schema.changes_for(&Schema { fields })?;
            if mode != WriteMode::Replace {
                changes.retain(|c| !matches!(c, SchemaChange::AllowNull { .. }));
            }
            Ok(changes)
        }
        None => Ok(vec![]),
    }
}

fn stream_load(
    s: &StreamPlan,
    plan: &elver_protocol::StreamPlan,
    target: &TargetStatus,
    chunks: bool,
) -> Result<StreamLoad> {
    if let Some(columns) = &s.columns {
        if let Some(f) = plan.schema.fields.iter().find(|f| !columns.contains(&f.name)) {
            let why = format!("the source returned column {:?}, which was not asked for", f.name);
            return Err(Error::fatal(why));
        }
    }
    let key = if plan.changes {
        let same = s.key.len() == plan.key.len() && s.key.iter().all(|k| plan.key.contains(k));
        if s.own_key && !same {
            return Err(Error::config(format!(
                "`key` is {:?}, but the source identifies its changes by {:?}",
                s.key, plan.key
            )));
        }
        plan.key.clone()
    } else {
        s.key.clone()
    };
    let mut fitting = plan.schema.clone();
    if plan.changes && s.write == WriteMode::Append {
        // Deletes are kept as rows holding nothing but their key.
        fitting.fields.iter_mut().for_each(|f| f.nullable |= !key.contains(&f.name));
    }
    let dedup_cursor = match &s.read {
        Read::Cursor { column } if s.write == WriteMode::Merge => {
            plan.schema.fields.iter().any(|f| f.name == *column).then(|| column.clone())
        }
        _ => None,
    };
    Ok(StreamLoad {
        alter: alter(&fitting, target, s.write)?,
        schema: plan.schema.clone(),
        mode: s.write,
        key,
        changes: plan.changes,
        dedup_cursor,
        errors: false,
        chunks,
    })
}

fn same_load(a: &StreamLoad, b: &StreamLoad) -> bool {
    a.schema == b.schema && a.key == b.key && a.changes == b.changes
}

/// How close an error is to the root cause; lower is closer. When a lane breaks, both sides
/// complain, and one of them only noticed it.
fn cause(e: &Error) -> u8 {
    match e.class {
        ErrorClass::Disconnected => 1,
        ErrorClass::Fatal => 2,
        ErrorClass::LaneBroken => 3,
        ErrorClass::Cancelled => 4,
        _ => 0,
    }
}

fn failure(unit: &Unit, tally: &Tally, e: Error, cancelled: bool) -> Failure {
    let class = if cancelled { ErrorClass::Cancelled } else { e.class };
    let again = |s: &StreamPlan| s.read == Read::Full && s.write == WriteMode::Append;
    let (changed, next) = if let Some(why) = &tally.unknown {
        let next = if why == NO_RECORD {
            "check what arrived before running again, because every run sends all rows"
        } else if unit.streams.iter().any(again) {
            "check whether the target holds this run's rows before running again, because every \
             run appends the whole table"
        } else {
            advice(ErrorClass::CommitUnknown)
        };
        (Changed::Unknown(format!("the last commit got no answer, and {why}")), next)
    } else if tally.partial {
        let why = "only some of the targets that belong together hold the last commit";
        let next = "drop these targets and run again, and report this to the connector's author";
        (Changed::Yes(why.into()), next)
    } else if tally.part.is_some() && tally.commits > 0 {
        let rows: u64 = tally.rows.iter().sum();
        let how = format!(
            "readers still see the old table. {} commits with {rows} rows wait out of sight",
            tally.commits
        );
        (Changed::No(how), "run again: it continues after the last commit")
    } else if tally.commits > 0 && unit.divide_by.is_none() {
        let rows: u64 = tally.rows.iter().sum();
        let mut how = format!("{} commits with {rows} rows are complete and stay", tally.commits);
        if let Some(resolved) = &tally.resolved {
            let _ = write!(how, "; {resolved}");
        }
        (Changed::Yes(how), "run again: it continues after the last commit")
    } else {
        let how = tally.resolved.clone().unwrap_or_else(|| "nothing was committed".into());
        (Changed::No(how), advice(class))
    };
    let next = match class {
        ErrorClass::BadData
        | ErrorClass::BadRows
        | ErrorClass::Schema
        | ErrorClass::Config
        | ErrorClass::PositionLost => advice(class),
        _ => next,
    };
    Failure { stream: Some(unit.label()), what: e.message, class, changed, next: next.into() }
}
