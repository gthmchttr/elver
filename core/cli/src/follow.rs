//! `elver run --follow`: what came in, for as long as it runs.

use crate::connectors::{Connectors, Scrub};
use crate::plan::{connecting, retrying};
use crate::run::{failures, scrubbed, stream_json, waiting};
use crate::ui::*;
use crate::{failure_json, label, print_json, Outcome, FAILED};
use elver_config::Pipeline;
use elver_runner::{Cancel, Event, Failure, Report, Runner};
use serde_json::json;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Streams named in one line of a log.
const NAMED: usize = 5;
/// Warnings kept for the next JSON line, which may not come for a long time.
const WARNINGS: usize = 100;

/// A time such as `10s`, `5m` or `1h`.
pub fn every(text: &str) -> Result<Duration, String> {
    let unit = text.char_indices().next_back().map_or(0, |(i, _)| i);
    let (number, unit) = text.split_at(unit);
    let seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        _ => 0,
    };
    let number = number.parse::<u32>().unwrap_or(0);
    match u64::from(number) * seconds {
        0 => Err("give a time of at least 1s, such as 10s, 5m or 1h".into()),
        seconds => Ok(Duration::from_secs(seconds)),
    }
}

/// What the live line shows.
struct Now {
    connecting: String,
    began: Instant,
    rows: u64,
    /// Of the commit in progress.
    moved: u64,
    last: Option<Instant>,
    doing: String,
}

impl Now {
    fn line(&self) -> String {
        if self.doing.is_empty() {
            return format!("{}  {}", self.connecting, clock(self.began.elapsed()));
        }
        let last = self.last.map(|at| format!(", the last {} ago", clock(at.elapsed())));
        let rows = count(self.rows + self.moved, "row");
        format!("{rows} so far{}  {}", last.unwrap_or_default(), self.doing)
    }
}

struct Follower {
    ui: Arc<Ui>,
    now: Arc<Mutex<Now>>,
    scrub: Scrub,
    pipeline: String,
    as_json: bool,
    /// When the round in progress began.
    mark: Instant,
    rounds: u64,
    warnings: VecDeque<String>,
}

impl Follower {
    fn plain(&self, line: &str) {
        if !self.as_json && !self.ui.lively() {
            self.ui.say(&clean(line));
        }
    }
    fn warn(&mut self, line: &str) {
        let line = clean(&self.scrub.apply(line));
        warn(&self.ui, &line);
        self.warnings.push_back(line);
        if self.warnings.len() > WARNINGS {
            self.warnings.pop_front();
        }
    }

    fn event(&mut self, event: Event) {
        let shared = self.now.clone();
        let mut now = shared.lock().unwrap_or_else(PoisonError::into_inner);
        match event {
            Event::Planned(plan) => {
                self.mark = Instant::now();
                if now.doing.is_empty() {
                    let streams = plan.units.iter().flat_map(|u| &u.streams);
                    let names: Vec<_> = streams.map(|s| label(&s.target)).collect();
                    self.plain(&format!("following {}", some(&names)));
                }
                now.doing = "looking".into();
            }
            Event::Progress { stream, rows } => {
                now.moved = rows;
                now.doing = format!("loading {}", clean(&stream));
            }
            Event::Committed { rows, .. } => {
                now.rows += rows;
                now.moved = 0;
            }
            Event::Reconnecting { error, wait } => {
                now.doing = "trying again".into();
                self.warn(&retrying(&error, wait));
            }
            Event::Retrying { stream, error, wait } => {
                now.moved = 0;
                self.warn(&format!("{stream}: {}", retrying(&error, wait)));
            }
            Event::Warning { stream, message } => self.warn(&format!("{stream}: {message}")),
            Event::NothingNew => now.doing = "waiting".into(),
            Event::Round(report) => {
                (now.last, now.doing) = (Some(Instant::now()), "waiting".into());
                self.rounds += 1;
                self.round(&report);
            }
            Event::Started { .. } | Event::Finished(_) => {}
        }
    }

    fn round(&mut self, report: &Report) {
        let time = self.mark.elapsed();
        let rows: u64 = report.streams.iter().map(|s| s.rows).sum();
        if self.as_json {
            let streams = scrubbed(&report.streams, &self.scrub);
            let status = if report.succeeded() { "succeeded" } else { "failed" };
            let line = json!({
                "status": status, "pipeline": self.pipeline, "run_id": report.run_id,
                "seconds": time.as_secs_f64(), "rows": rows,
                "streams": streams.iter().map(stream_json).collect::<Vec<_>>(),
                "warnings": std::mem::take(&mut self.warnings),
            });
            print_json(&self.ui, &line);
            return;
        }
        let each = report.streams.iter().map(|s| {
            let bad = (s.rejected.count > 0).then(|| format!(", {} bad", s.rejected.count));
            let wait = s.waiting.as_ref().map(|w| format!(", {}", waiting(w)));
            let (bad, wait) = (bad.unwrap_or_default(), wait.unwrap_or_default());
            format!("{} {}{bad}{wait}", s.target, number(s.rows))
        });
        let each = some(&each.collect::<Vec<_>>());
        self.plain(&format!("{} in {}: {each}", count(rows, "row"), duration(time)));
    }
}

fn some(names: &[String]) -> String {
    let more = names.len().saturating_sub(NAMED);
    let more = if more > 0 { format!(" and {more} more") } else { String::new() };
    names[..names.len().min(NAMED)].join(", ") + &more
}

pub fn follow(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    runner: Runner,
    pipeline: &Pipeline,
    (every, as_json): (Duration, bool),
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let began = Instant::now();
    let now = Arc::new(Mutex::new(Now {
        connecting: connecting(pipeline),
        began,
        rows: 0,
        moved: 0,
        last: None,
        doing: String::new(),
    }));
    let mut follower = Follower {
        ui: ui.clone(),
        now: now.clone(),
        scrub: connectors.scrub.clone(),
        pipeline: pipeline.name.clone(),
        as_json,
        mark: began,
        rounds: 0,
        warnings: VecDeque::new(),
    };
    follower.plain(&connecting(pipeline));
    let shown = now.clone();
    let watching = ui.watch(move || shown.lock().unwrap_or_else(PoisonError::into_inner).line());
    let ended = runner.follow(pipeline, every, cancel, &mut |event| follower.event(event));
    drop(watching);
    connectors.last_words();
    let mut streams = scrubbed(&ended?.map_or(vec![], |r| r.streams), &connectors.scrub);
    streams.retain(|s| s.failure.is_some());

    let rows = now.lock().unwrap_or_else(PoisonError::into_inner).rows;
    let (status, code) = if streams.is_empty() { ("stopped", 0) } else { ("failed", FAILED) };
    if as_json {
        let problems = streams.iter().filter_map(|s| s.failure.as_ref()).map(failure_json);
        let line = json!({
            "status": status, "pipeline": pipeline.name, "rounds": follower.rounds, "rows": rows,
            "seconds": began.elapsed().as_secs_f64(), "problems": problems.collect::<Vec<_>>(),
            "warnings": follower.warnings,
        });
        print_json(ui, &line);
    } else {
        let style = ui.out();
        let word = if code == 0 { style.good("Stopped") } else { style.bad("Failed") };
        let rounds = count(follower.rounds, "round");
        let time = duration(began.elapsed());
        ui.print(&format!("{word}. {} in {rounds}, {time}\n", count(rows, "row")));
        failures(ui, &streams);
    }
    Ok(Outcome(code))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_have_a_unit() {
        let times = ["1s", "10s", "5m", "2h"].map(|t| every(t).unwrap().as_secs());
        assert_eq!(times, [1, 10, 300, 7200]);
        for wrong in ["", "s", "0s", "10", "1.5s", "-1s", "10ms", "1d", "5é"] {
            assert!(every(wrong).unwrap_err().contains("such as 10s"), "{wrong}");
        }
    }

    #[test]
    fn the_live_line_says_what_came_and_when() {
        let mut now = Now {
            connecting: "connecting to a and b".into(),
            began: Instant::now(),
            rows: 0,
            moved: 0,
            last: None,
            doing: String::new(),
        };
        assert_eq!(now.line(), "connecting to a and b  0:00");
        (now.rows, now.moved, now.doing) = (1200, 34, "loading t".into());
        assert_eq!(now.line(), "1,234 rows so far  loading t");
        (now.moved, now.last, now.doing) = (0, Some(Instant::now()), "waiting".into());
        assert_eq!(now.line(), "1,200 rows so far, the last 0:00 ago  waiting");
        let names: Vec<_> = (0..7).map(|n| format!("t{n}")).collect();
        assert_eq!(some(&names), "t0, t1, t2, t3, t4 and 2 more");
    }
}
