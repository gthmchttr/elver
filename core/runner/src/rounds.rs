//! Following a source: a run that begins another round whenever the time has come, until it is
//! stopped. What a round loads, and how, is up to [`Run::unit`], as in any other run.

use crate::load::Run;
use crate::plan::{Plan, Unit};
use crate::process::{Cancel, Pair, Patience};
use crate::stdio::{runs, used, Input};
use crate::store::Store;
use crate::{label, new_id, report, whole, Changed, Event, Failure, LaneDir, Report, Runner};
use elver_config::{Pipeline, Read};
use elver_protocol::*;
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// The longest wait before something that failed is tried again.
const LONGEST: Duration = Duration::from_secs(60);
/// How long a commit may wait, or rows need not be read again, while there is nothing new.
const QUIET: Duration = Duration::from_secs(5 * 60);
/// How long a warning is not repeated.
const SAID: Duration = Duration::from_secs(60 * 60);

/// What later rounds need not ask or do again. Losing it only costs time.
#[derive(Default)]
pub(crate) struct Memory {
    /// Of streams that resume and had nothing new since their last commit.
    ahead: HashMap<String, Ahead>,
    /// The position that the source was last told to be safe.
    told: HashMap<String, Value>,
    /// The newest cursor values whose rows were read a second time, and when.
    quiet: HashMap<String, (Vec<Option<CursorBounds>>, Instant)>,
    said: HashMap<(String, String), Instant>,
}

struct Ahead {
    committed: Value,
    /// There is nothing between the two.
    reached: Value,
    since: Instant,
}

impl Memory {
    pub fn is_news(&mut self, stream: &str, message: &str) -> bool {
        self.said.retain(|_, at| at.elapsed() < SAID);
        let key = (stream.to_owned(), message.to_owned());
        let new = !self.said.contains_key(&key);
        if new {
            self.said.insert(key, Instant::now());
        }
        new
    }

    /// Where to read on, if that is further than what the target says.
    pub fn ahead(&self, unit: &Unit, committed: &Value) -> Option<Value> {
        let ahead = self.ahead.get(&unit.label()).filter(|a| a.committed == *committed);
        ahead.map(|a| a.reached.clone())
    }

    /// Only the position has moved. Such a commit can wait, as every one may be a file or a version
    /// in the destination, but not for ever, as the source keeps its log until then. `false` if it
    /// has waited long enough.
    pub fn goes_ahead(&mut self, unit: &Unit, committed: &Value, reached: &Value) -> bool {
        let before = self.ahead.remove(&unit.label()).filter(|a| a.committed == *committed);
        let since = before.map_or_else(Instant::now, |a| a.since);
        if since.elapsed() >= QUIET {
            return false;
        }
        let (committed, reached) = (committed.clone(), reached.clone());
        self.ahead.insert(unit.label(), Ahead { committed, reached, since });
        true
    }

    pub fn has_told(&self, unit: &Unit, position: &Value) -> bool {
        self.told.get(&unit.label()) == Some(position)
    }
    pub fn told(&mut self, unit: &Unit, position: &Value) {
        self.told.insert(unit.label(), position.clone());
    }

    /// Were the newest rows read again already, since they became the newest? Rows that came late
    /// are found then, or after a while.
    pub fn is_quiet(&self, unit: &Unit, seen: &[Option<CursorBounds>]) -> bool {
        let quiet = self.quiet.get(&unit.label());
        quiet.is_some_and(|(then, at)| *then == seen && at.elapsed() < QUIET)
    }
    pub fn read_again(&mut self, unit: &Unit, seen: Vec<Option<CursorBounds>>) {
        self.quiet.insert(unit.label(), (seen, Instant::now()));
    }
}

/// When a unit is next looked at.
#[derive(Clone, Copy)]
struct Due {
    at: Instant,
    /// How often it has failed in a row.
    failed: u32,
}

/// Trouble that may be over the next time. How a commit ended is read from the target then.
fn passing(f: &Failure) -> bool {
    use ErrorClass::*;
    matches!(f.class, Transient | Disconnected | CommitUnknown)
}

impl Runner {
    /// Loads what is new again and again, with at least `every` between the beginnings of two
    /// rounds, until `cancel` or a failure that waiting does not help. The connectors stay for as
    /// long as [`Tuning::renewal`](crate::Tuning::renewal).
    ///
    /// `None` if it was stopped, or else the round in which a stream failed.
    pub fn follow(
        mut self,
        pipeline: &Pipeline,
        every: Duration,
        cancel: &Cancel,
        events: &mut dyn FnMut(Event),
    ) -> Result<Option<Report>, Vec<Failure>> {
        self.follows = true;
        // The next round is the next try, so that a stream in trouble does not hold up the others.
        self.tuning.retries = 0;
        only_once(pipeline).map_err(whole)?;
        let (mut store, _lock, mut id) = self.begin(pipeline, events)?;
        let (mut pair, mut memory) = (None, Some(Memory::default()));
        let (mut counter, mut moved, mut failed) = (0, 0, 0);
        let mut due = HashMap::<String, Due>::new();
        let mut renewed = Instant::now();
        loop {
            let began = Instant::now();
            let ready = LaneDir::new().map_err(whole).and_then(|lanes| {
                Ok((lanes, self.look(pipeline, &store, pair.take(), &due, cancel, events)?))
            });
            let (lanes, (plan, ready)) = match ready {
                Ok(ready) => ready,
                Err(problems) => {
                    let lasts = !problems.iter().all(passing);
                    let text: Vec<_> = problems.iter().map(Failure::to_string).collect();
                    let what: Vec<_> = problems.iter().map(|f| f.what.as_str()).collect();
                    let what = what.join("; ");
                    // The problems matter more than a failure to record them.
                    let _ = match (cancel.is_set(), lasts) {
                        (true, _) => store.finish_run(&id, "stopped", None),
                        (_, true) => store.finish_run(&id, "failed", Some(&text.join("\n"))),
                        _ => store.looked(&id, Some(&what)),
                    };
                    if lasts && !cancel.is_set() {
                        return Err(problems);
                    }
                    failed += 1;
                    let wait = self.pause(failed);
                    if !cancel.is_set() {
                        events(Event::Reconnecting { error: what, wait });
                    }
                    if cancel.sleep(wait).is_err() {
                        let _ = store.finish_run(&id, "stopped", None);
                        return Ok(None);
                    }
                    continue;
                }
            };
            failed = 0;
            due.retain(|name, _| plan.units.iter().any(|u| u.label() == *name));
            events(Event::Planned(plan.clone()));

            let mut run = Run {
                runner: &self,
                pipeline,
                plan: &plan,
                id: &id,
                store,
                cancel,
                events,
                pair: Some(ready),
                apart: None,
                lanes: lanes.path(),
                counter,
                moved,
                memory,
                turn_ends: None,
            };
            // Streams that wait together stay together, or each would soon have rounds of its own.
            let usual = due.values().filter(|d| d.failed == 0 && d.at > began).map(|d| d.at);
            let usual = usual.min().unwrap_or(began + every);
            let mut streams = vec![];
            let (mut news, mut lasts, mut trouble) = (false, false, vec![]);
            for unit in &plan.units {
                let name = unit.label();
                let before = due.get(&name).copied();
                if before.is_some_and(|d| d.at > began) {
                    continue;
                }
                run.turn_ends = Some(Instant::now() + every);
                let (tally, result) = run.unit(unit);
                let failure = result.err();
                let new = tally.commits > tally.repeats;
                let for_good = |f: &Failure| !passing(f) && f.class != ErrorClass::Cancelled;
                let for_good = failure.as_ref().is_some_and(for_good);
                lasts |= for_good;
                news |= new;
                let next = match &failure {
                    None if tally.more => Due { at: began, failed: 0 },
                    None => Due { at: usual, failed: 0 },
                    Some(f) => {
                        let failed = if new { 1 } else { before.map_or(1, |d| d.failed + 1) };
                        trouble.push((f.clone(), self.pause(failed)));
                        Due { at: Instant::now() + self.pause(failed), failed }
                    }
                };
                due.insert(name, next);
                for (i, s) in unit.streams.iter().enumerate() {
                    let report = report(s, &tally, i, failure.as_ref());
                    let bad = &report.rejected;
                    if !new && failure.is_none() && bad.count > 0 {
                        let such = bad.samples.join("; ");
                        let why = format!("{} bad rows were not loaded: {such}", bad.count);
                        run.warn(report.target.clone(), why);
                    }
                    if new || for_good {
                        run.finish(s, &report);
                        streams.push(report);
                    }
                }
            }
            run.apart = None;
            let stops = cancel.is_set();
            for (f, wait) in &trouble {
                let stream = f.stream.clone().unwrap_or_default();
                if let (true, Changed::Unknown(how)) = (stops, &f.changed) {
                    let why = format!("{how}. The next start reads that from the destination");
                    run.warn(stream, why);
                } else if !stops && passing(f) {
                    let (error, wait) = (f.what.clone(), *wait);
                    (run.events)(Event::Retrying { stream, error, wait });
                }
            }

            let trouble: Vec<_> = trouble.into_iter().map(|(f, _)| f.to_string()).collect();
            let trouble = (!trouble.is_empty()).then(|| trouble.join("\n"));
            let report = Report { run_id: id.clone(), streams };
            let ends = stops || lasts;
            let status = match (stops, lasts, report.succeeded()) {
                (true, ..) => "stopped",
                (_, false, true) => "succeeded",
                _ => "failed",
            };
            let next = if news && !ends { Some(new_id().map_err(whole)?) } else { None };
            if news || ends {
                run.end(status);
            }
            if let Some(next) = &next {
                let begun = run.store.start_run(next, &pipeline.name);
                run.record(begun);
            }
            if !ends {
                let looked = run.store.looked(next.as_ref().unwrap_or(&id), trouble.as_deref());
                run.record(looked);
                // Also after commits that brought nothing new, which have no round of their own.
                let pruned = run.store.prune(&pipeline.name);
                run.record(pruned);
            }
            (run.events)(if news || lasts {
                Event::Round(report.clone())
            } else {
                Event::NothingNew
            });
            let old = run.pair.take();
            (store, counter, moved, memory) = (run.store, run.counter, run.moved, run.memory);
            id = next.unwrap_or(id);
            if ends {
                if let Some(pair) = old {
                    pair.close();
                }
                return if stops { Ok(None) } else { Ok(Some(report)) };
            }
            // Nobody else should wait for a lock or a view that is not in use.
            let patience = Patience::UntilCancelled(cancel.clone());
            pair = if renewed.elapsed() < self.tuning.renewal {
                old.and_then(|pair| pair.renew(pipeline, &plan.names, &patience).ok())
            } else {
                renewed = Instant::now();
                if let Some(pair) = old {
                    pair.close();
                }
                None
            };
            drop(lanes);

            let at = due.values().map(|d| d.at).min().unwrap_or(began + every);
            if cancel.sleep(at.saturating_duration_since(Instant::now())).is_err() {
                if let Some(pair) = pair {
                    pair.close();
                }
                let _ = store.finish_run(&id, "stopped", None);
                return Ok(None);
            }
        }
    }

    /// Plans the next round, with the connectors of the last one if they are still there.
    fn look(
        &self,
        pipeline: &Pipeline,
        store: &Store,
        pair: Option<Pair>,
        known: &HashMap<String, Due>,
        cancel: &Cancel,
        events: &mut dyn FnMut(Event),
    ) -> Result<(Plan, Pair), Vec<Failure>> {
        if let Some(pair) = pair {
            let patience = Patience::UntilCancelled(cancel.clone());
            let is_known = |unit: &Unit| known.contains_key(&unit.label());
            match self.plan_with(pipeline, store, pair, &is_known, &patience) {
                // They may have ended while nothing was going on.
                Err(problems) if problems.iter().all(passing) => {}
                done => return done,
            }
        }
        self.prepare(pipeline, store, cancel, events, Input::Take)
    }

    fn pause(&self, failed: u32) -> Duration {
        let wait = self.tuning.backoff.saturating_mul(1 << failed.saturating_sub(1).min(6));
        wait.min(LONGEST)
    }
}

/// Refuses what no second round could use.
fn only_once(pipeline: &Pipeline) -> Result<()> {
    let roles = [Role::Source, Role::Sink];
    let what = if roles.iter().any(|r| used(pipeline, *r)) {
        "standard input and output (`path: \"-\"`)"
    } else if roles.iter().any(|r| runs(pipeline, *r)) {
        "programs (`run`)"
    } else {
        return Ok(());
    };
    Err(Error::config(format!("{what} can be used only once, so there is nothing to follow")))
}

pub(crate) fn no_record() -> Error {
    Error::config(
        "this destination keeps no record of what was loaded, so no round could go on where the \
         last one stopped, and it cannot be followed",
    )
}

/// Refuses streams that would be loaded in full by every round.
pub(crate) fn goes_on(plan: &Plan, source: &Capabilities) -> Result<(), Vec<Failure>> {
    let streams = plan.units.iter().flat_map(|u| &u.streams);
    let full: Vec<_> = streams.filter(|s| s.read == Read::Full).map(|s| label(&s.source)).collect();
    if full.is_empty() {
        return Ok(());
    }
    let e = Error::config(format!(
        "every round would read these streams in full, so they cannot be followed: {}",
        full.join(", ")
    ));
    let cursor = "`read: { cursor: <column> }`, a column that only grows";
    let next = match source.require(Feature::Resume) {
        Ok(()) => format!("set `read: resume` for them, or {cursor}"),
        Err(_) => format!("set {cursor}"),
    };
    Err(vec![Failure::early(None, e).next(next)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_warning_is_said_again_after_a_while() {
        let mut memory = Memory::default();
        assert!(memory.is_news("a", "x") && memory.is_news("b", "x"));
        assert!(!memory.is_news("a", "x"));
        let Some(long_ago) = Instant::now().checked_sub(SAID) else { return };
        memory.said.values_mut().for_each(|at| *at = long_ago);
        assert!(memory.is_news("a", "x"));
        assert_eq!(memory.said.len(), 1, "the others are forgotten");
    }

    #[test]
    fn a_position_waits_only_so_long() {
        let unit = Unit { streams: vec![], errors: vec![], large: false, divide_by: None };
        let (mut memory, p) = (Memory::default(), Value::from);
        assert!(memory.goes_ahead(&unit, &p(1), &p(2)));
        assert_eq!(memory.ahead(&unit, &p(1)), Some(p(2)));
        assert_eq!(memory.ahead(&unit, &p(0)), None, "the target says something else");
        let Some(long_ago) = Instant::now().checked_sub(QUIET) else { return };
        memory.ahead.values_mut().for_each(|a| a.since = long_ago);
        assert!(!memory.goes_ahead(&unit, &p(1), &p(3)));
        assert_eq!(memory.ahead(&unit, &p(1)), None);
        assert!(memory.goes_ahead(&unit, &p(3), &p(4)));
    }
}
