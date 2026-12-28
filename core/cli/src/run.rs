//! `elver run`: progress while it loads, and what came of it.

use crate::connectors::{Connector, Connectors, Scrub};
use crate::plan::{connecting, retrying};
use crate::ui::*;
use crate::{failure_json, failure_text, label, print_json, Outcome, CANCELLED, FAILED};
use elver_config::{Pipeline, Read};
use elver_protocol::ErrorClass;
use elver_runner::{Cancel, Event, Failure, Runner, StreamReport, Waiting};
use serde_json::json;
use std::fmt::Write;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How often a line of progress is written where none can be redrawn.
const REPORT: Duration = Duration::from_secs(10);

/// What the live line shows.
#[derive(Default)]
struct Now {
    stream: String,
    /// Set if the whole table is read.
    expected: Option<u64>,
    committed: u64,
    /// Since the last commit.
    moved: u64,
    began: Option<Instant>,
    trouble: Option<String>,
    done: usize,
    of: usize,
}

impl Now {
    fn line(&self) -> String {
        let Some(began) = self.began else { return String::new() };
        let rows = self.committed + self.moved;
        let (time, name) = (began.elapsed(), fit(&self.stream, 32));
        if let Some(trouble) = &self.trouble {
            return format!("{name}  {trouble}  {}", clock(time));
        }
        // Tables grow, so an estimate must not promise the end.
        let share = self.expected.filter(|n| *n > 0).map(|n| (rows * 100 / n).min(99));
        let share = share.map_or(String::new(), |s| format!("{s}%  "));
        let speed = if rows > 0 { format!("{} rows/s  ", rate(rows, time)) } else { String::new() };
        let place = if self.of > 1 {
            format!("  stream {} of {}", (self.done + 1).min(self.of), self.of)
        } else {
            String::new()
        };
        format!("{name}  {share}{} rows  {speed}{}{place}", number(rows), clock(time))
    }
}

struct Follower {
    ui: Arc<Ui>,
    now: Arc<Mutex<Now>>,
    scrub: Scrub,
    /// Only the result counts, so say nothing but what went wrong.
    quiet: bool,
    /// For each stream, in order, the unit it belongs to and how many rows to expect.
    units: Vec<(usize, Option<u64>)>,
    times: Vec<Duration>,
    /// When the unit in progress began.
    mark: Instant,
    reported: Instant,
    warnings: Vec<String>,
}

impl Follower {
    fn plain(&self, line: String) {
        if !self.quiet && !self.ui.lively() {
            self.ui.say(&clean(&line));
        }
    }
    fn warn(&mut self, line: String) {
        let line = clean(&self.scrub.apply(&line));
        warn(&self.ui, &line);
        self.warnings.push(line);
    }

    fn event(&mut self, event: Event) {
        let shared = self.now.clone();
        let mut now = shared.lock().unwrap_or_else(PoisonError::into_inner);
        match event {
            Event::Planned(plan) => {
                for (n, unit) in plan.units.iter().enumerate() {
                    let full = unit.streams.iter().all(|s| s.read == Read::Full);
                    let rows: Option<u64> = unit.streams.iter().map(|s| s.est_rows).sum();
                    self.units.extend(unit.streams.iter().map(|_| (n, rows.filter(|_| full))));
                    now.of += unit.streams.len();
                }
                let first = plan.units.first().map(|u| label(&u.streams[0].target));
                (now.stream, now.began) = (clean(&first.unwrap_or_default()), Some(Instant::now()));
                self.mark = Instant::now();
                self.plain(format!("planned {}", count(now.of as u64, "stream")));
            }
            Event::Reconnecting { error, wait } => self.warn(retrying(&error, wait)),
            Event::Started { stream, from } => {
                now.stream = clean(&stream);
                now.expected = self.units.get(now.done).and_then(|u| u.1);
                (now.trouble, now.moved) = (None, 0);
                self.plain(format!("{stream}: started ({from})"));
            }
            Event::Progress { stream, rows } => {
                (now.stream, now.moved) = (clean(&stream), rows);
                if self.reported.elapsed() >= REPORT {
                    self.reported = Instant::now();
                    self.plain(now.line());
                }
            }
            Event::Committed { stream, chunk, rows } => {
                now.committed += rows;
                now.moved = 0;
                self.plain(format!("{stream}: commit {chunk}, {}", count(rows, "row")));
            }
            Event::Retrying { stream, error, wait } => {
                now.moved = 0;
                now.trouble = Some("trying again".into());
                self.warn(format!("{stream}: {}", retrying(&error, wait)));
            }
            Event::Warning { stream, message } => self.warn(format!("{stream}: {message}")),
            Event::Finished(report) => {
                let i = self.times.len();
                // Streams of one unit finish together.
                let same =
                    i > 0 && self.units.get(i).map(|u| u.0) == self.units.get(i - 1).map(|u| u.0);
                let time = if same { self.times[i - 1] } else { self.mark.elapsed() };
                self.times.push(time);
                self.mark = Instant::now();
                let how = match &report.failure {
                    Some(_) => "failed".into(),
                    None => {
                        let wait = report.waiting.as_ref().map(|w| "; ".to_owned() + &waiting(w));
                        let rows = count(report.rows, "row");
                        format!("done, {rows} in {}{}", duration(time), wait.unwrap_or_default())
                    }
                };
                self.plain(format!("{}: {how}", report.target));
                let (done, of) = (now.done + 1, now.of);
                *now = Now { done, of, began: Some(Instant::now()), ..Now::default() };
            }
        }
    }
}

pub fn run(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    runner: &Runner,
    pipeline: &Pipeline,
    as_json: bool,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    // If the destination is stdout, the result belongs on stderr from the start,
    // including a failure before anything was planned. Asking costs one hello; if
    // even that fails, the run itself reports it in the usual place.
    if let Ok(sink) = Connector::start(connectors, "destination", &pipeline.sink.connector, cancel)
    {
        if sink.capabilities().stdout
            && !sink.capabilities().replaces_user_stream(&pipeline.sink.settings)
        {
            ui.results_to_stderr();
        }
        sink.stop();
    }
    let (began, now) = (Instant::now(), Arc::new(Mutex::new(Now::default())));
    let mut follower = Follower {
        ui: ui.clone(),
        now: now.clone(),
        scrub: connectors.scrub.clone(),
        quiet: as_json,
        units: vec![],
        times: vec![],
        mark: began,
        reported: began,
        warnings: vec![],
    };
    follower.plain(connecting(pipeline));
    let connecting = connecting(pipeline);
    let watching = ui.watch(move || {
        let now = now.lock().unwrap_or_else(PoisonError::into_inner);
        match now.began {
            None => format!("{connecting}  {}", clock(began.elapsed())),
            Some(_) => now.line(),
        }
    });
    let report = runner.run(pipeline, cancel, &mut |event| follower.event(event));
    drop(watching);
    connectors.last_words();
    let report = report?;
    let time = began.elapsed();

    let code = match (report.succeeded(), cancel.is_set()) {
        (true, _) => 0,
        (_, true) => CANCELLED,
        _ => FAILED,
    };
    let mut streams = report.streams.clone();
    for s in &mut streams {
        s.failure = s.failure.take().map(|f| connectors.scrub.failure(f));
        for sample in &mut s.rejected.samples {
            *sample = connectors.scrub.apply(sample);
        }
    }
    if as_json {
        let status = match code {
            0 => "succeeded",
            CANCELLED => "cancelled",
            _ => "failed",
        };
        let each = streams.iter().zip(&follower.times).map(|(s, time)| {
            json!({
                "source": s.source, "target": s.target, "rows": s.rows,
                "seconds": time.as_secs_f64(),
                "rejected": {"count": s.rejected.count, "samples": s.rejected.samples},
                "errors": s.errors,
                "commits": s.commits, "retries": s.retries,
                "waiting": s.waiting.as_ref().map(|w| json!({
                    "column": w.column, "value": cursor_value(&w.value), "certain": w.certain,
                })),
                "failure": s.failure.as_ref().map(failure_json),
            })
        });
        let result = json!({
            "status": status, "pipeline": pipeline.name, "run_id": report.run_id,
            "seconds": time.as_secs_f64(), "rows": streams.iter().map(|s| s.rows).sum::<u64>(),
            "streams": each.collect::<Vec<_>>(), "warnings": follower.warnings,
        });
        print_json(ui, &result);
    } else {
        ui.print(&summary(ui.out(), &streams, &follower.times, time, code));
        failures(ui, &streams);
    }
    // The load went as it did, whether or not anyone could read about it.
    Ok(Outcome(code))
}

fn summary(
    style: Style,
    streams: &[StreamReport],
    times: &[Duration],
    time: Duration,
    code: u8,
) -> String {
    let rows: u64 = streams.iter().map(|s| s.rows).sum();
    let good = streams.iter().filter(|s| s.failure.is_none()).count() as u64;
    let of = count(streams.len() as u64, "stream");
    let what = match code {
        0 => format!("{} {of}", style.good("Loaded")),
        CANCELLED => format!("{} after {good} of {of}", style.warn("Cancelled")),
        _ => format!("{}: {good} of {of} loaded", style.bad("Failed")),
    };
    let speed = if rows > 0 { format!(", {} rows/s", rate(rows, time)) } else { String::new() };
    let head = format!("{what}. {} in {}{speed}", count(rows, "row"), duration(time));
    let mut out = style.wrap(&head, 0) + "\n\n";
    let columns = [
        text_column("stream").paint(Style::name),
        text_column("result").paint(Style::outcome),
        number_column("rows"),
        number_column("time"),
        number_column("rows/s"),
        number_column("rejected").paint(Style::trouble),
    ];
    let line = |(s, time): (&StreamReport, &Duration)| {
        let result = match &s.failure {
            Some(f) if f.class == ErrorClass::Cancelled => "cancelled",
            Some(_) => "failed",
            None if s.commits == 0 && s.waiting.is_some() => "nothing new",
            None if s.commits == 0 => "up to date",
            None => "loaded",
        };
        let some = |n, text| Some(if n > 0 { text } else { String::from("-") });
        vec![
            Some(clean(&s.target)),
            Some(result.into()),
            Some(number(s.rows)),
            Some(duration(*time)),
            some(s.rows, rate(s.rows, *time)),
            some(s.rejected.count, number(s.rejected.count)),
        ]
    };
    out += &table(style, &columns, &streams.iter().zip(times).map(line).collect::<Vec<_>>()).0;
    let held: Vec<_> = streams.iter().filter_map(|s| Some((s, s.waiting.as_ref()?))).collect();
    if let Some((_, first)) = held.first() {
        out.push('\n');
        for (s, w) in &held {
            let line = clean(&format!("{}: {}", s.target, waiting(w)));
            writeln!(out, "{}", style.wrap(&line, 2)).unwrap();
        }
        let why =
            "Append waits for a newer value, because more rows with this one may still arrive";
        // The same for all, as it depends on the destination.
        writeln!(out, "{}", style.wrap(&format!("{why}. {}.", first.next), 0)).unwrap();
    }
    for s in streams.iter().filter(|s| s.rejected.count > 0) {
        let (n, name) = (s.rejected.count, clean(&s.target));
        writeln!(out, "\n{name}: {} rejected", style.warn(&count(n, "row"))).unwrap();
        for sample in &s.rejected.samples {
            writeln!(out, "  {}", style.wrap(&clean(sample), 4)).unwrap();
        }
        if n > s.rejected.samples.len() as u64 {
            writeln!(out, "  and {} more", number(n - s.rejected.samples.len() as u64)).unwrap();
        }
        if let Some(errors) = s.errors.as_ref().filter(|_| s.failure.is_none()) {
            writeln!(out, "  All of them are saved in {}.", clean(errors)).unwrap();
        } else if s.reads_on {
            let why = "They will not be read again, unless they change. With `errors: true` such \
                       rows are saved";
            writeln!(out, "  {}", style.wrap(why, 2)).unwrap();
        }
    }
    out
}

fn waiting(w: &Waiting) -> String {
    let may = if w.certain { "are" } else { "may be" };
    let value = fit(&cursor_value(&w.value), 40);
    format!("rows with the newest {}, {value}, {may} not loaded yet", w.column)
}

fn failures(ui: &Ui, streams: &[StreamReport]) {
    let mut shown: Vec<&Failure> = vec![];
    let mut waiting = vec![];
    for f in streams.iter().filter_map(|s| s.failure.as_ref().map(|f| (s, f))) {
        let (s, f) = f;
        // After a cancel, every stream that had not begun says the same.
        if f.class == ErrorClass::Cancelled && s.commits == 0 && f.what == "cancelled" {
            waiting.push(clean(&s.target));
        } else if !shown.contains(&f) {
            shown.push(f);
        }
    }
    for f in shown {
        ui.say(&format!("\n{}", failure_text(ui, f, true)));
    }
    if !waiting.is_empty() {
        let text =
            format!("Not loaded, and not changed: {}. Run again to load them.", waiting.join(", "));
        ui.say(&format!("\n{}", ui.err().wrap(&text, 0)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_live_line_says_how_far_it_is() {
        let mut now = Now {
            stream: "public.orders".into(),
            expected: Some(4000),
            committed: 1000,
            moved: 500,
            began: Some(Instant::now()),
            of: 3,
            done: 1,
            trouble: None,
        };
        let line = now.line();
        assert!(line.starts_with("public.orders  37%  1,500 rows  "), "{line}");
        assert!(line.ends_with("0:00  stream 2 of 3"), "{line}");
        now.moved = 9000;
        assert!(now.line().contains("99%"));
        now.trouble = Some("trying again".into());
        assert!(now.line().contains("trying again"));
    }
}
