//! `elver status`: past runs, and how far each stream is loaded.

use crate::connectors::{failure, Scrub};
use crate::ui::*;
use crate::{print_json, shell_word, Outcome};
use elver_config::Pipeline;
use elver_protocol::Error;
use elver_runner::{Changed, CommitRecord, Failure, RunRecord, Store, StreamRecord};
use serde_json::{json, Value};
use std::fmt::Write;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const RUNS: u32 = 10;

/// Which pipeline a file is, and what must not be shown.
pub struct Known {
    name: String,
    scrub: Scrub,
}

/// Also works where the variables a run needs are not set, since only the name matters.
pub fn name(file: &Path) -> Result<Known, elver_config::Error> {
    let known = |p: Pipeline| Known { scrub: Scrub::new(p.all_settings()), name: p.name };
    Pipeline::load(file).map(known).or_else(|e| {
        let text = std::fs::read_to_string(file).map_err(|_| e.clone())?;
        let stem = file.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
        let unset = std::cell::Cell::new(false);
        let env = |name: &str| {
            std::env::var(name).ok().or_else(|| {
                unset.set(true);
                Some("1".into())
            })
        };
        let p = Pipeline::parse(&text, &stem, env);
        p.ok().filter(|_| unset.get()).map(known).ok_or(e)
    })
}

struct History {
    name: String,
    runs: Vec<(RunRecord, Vec<StreamRecord>)>,
    commits: Vec<CommitRecord>,
}

pub fn status(
    ui: &Ui,
    state: &Path,
    pipeline: Option<Known>,
    file: Option<&Path>,
    as_json: bool,
) -> Result<Outcome, Vec<Failure>> {
    let fail = |e: Error| vec![failure(e.message, e.class, "or name another with --state")];
    let mut all = vec![];
    // Looking must not create anything.
    if state.exists() {
        let store = Store::open(state).map_err(fail)?;
        let names = match &pipeline {
            Some(known) => vec![known.name.clone()],
            None => store.pipelines().map_err(fail)?,
        };
        for name in names {
            let mut runs = vec![];
            for run in store.runs(&name, RUNS).map_err(fail)? {
                let streams = store.streams(&run.id).map_err(fail)?;
                runs.push((run, streams));
            }
            let commits = store.latest_commits(&name).map_err(fail)?;
            all.push(History { name, runs, commits });
        }
    }
    let scrub = pipeline.as_ref().map(|p| p.scrub.clone()).unwrap_or_default();
    if as_json {
        let all: Vec<_> = all.iter().map(|h| history_json(h, &scrub)).collect();
        return Ok(Outcome::said(print_json(ui, &json!({ "pipelines": all }))));
    }
    let style = ui.out();
    let out = match (&all[..], file) {
        ([], _) => nothing(state, file),
        ([h], Some(file)) if h.runs.is_empty() => nothing(state, Some(file)),
        ([h], Some(_)) => detail(style, h, &scrub),
        _ => overview(style, &all),
    };
    Ok(Outcome::said(ui.print(&out)))
}

fn nothing(state: &Path, file: Option<&Path>) -> String {
    let what = file.map_or("pipeline.yaml".into(), shell_word);
    format!(
        "No runs yet, according to {}.\nTo load: elver run {what}\n",
        clean(&state.display().to_string())
    )
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// When it last looked, if it follows.
fn looked(run: &RunRecord) -> Option<i64> {
    run.finished_at.filter(|_| run.status == "following")
}

fn took(run: &RunRecord) -> Option<Duration> {
    if looked(run).is_some() {
        return None;
    }
    let millis = run.finished_at? - run.started_at;
    Some(Duration::from_millis(millis.max(0) as u64))
}

fn overview(style: Style, all: &[History]) -> String {
    let columns = [
        text_column("pipeline").paint(Style::name),
        text_column("last run"),
        text_column("result").paint(Style::outcome),
        number_column("rows"),
        number_column("time"),
    ];
    let rows: Vec<_> = all
        .iter()
        .filter_map(|h| {
            let (run, streams) = h.runs.first()?;
            Some(vec![
                Some(clean(&h.name)),
                Some(ago((now() - looked(run).unwrap_or(run.started_at)) / 1000)),
                Some(run.status.clone()),
                Some(number(streams.iter().map(|s| s.rows).sum())),
                Some(took(run).map_or("-".into(), duration)),
            ])
        })
        .collect();
    let (out, _) = table(style, &columns, &rows);
    format!("{out}\nFor more about one: elver status <file>\n")
}

fn detail(style: Style, h: &History, scrub: &Scrub) -> String {
    let (last, streams) = &h.runs[0];
    let mut out = format!(
        "{}: {}, {}\n",
        style.bold(&clean(&h.name)),
        style.outcome(&last.status),
        match looked(last) {
            Some(at) => format!("last looked {}", ago((now() - at) / 1000)),
            None => ago((now() - last.started_at) / 1000),
        }
    );
    if let Some(error) = &last.error {
        let error = clean_lines(&scrub.apply(error));
        error.lines().for_each(|l| writeln!(out, "  {}", style.wrap(l, 4)).unwrap());
    }
    for s in streams.iter().filter(|s| s.error.is_some()) {
        let what = clean_lines(&scrub.apply(s.error.as_deref().unwrap_or_default()));
        let what = format!("{}: {what}", clean(&s.target));
        writeln!(out, "\n{} {}", style.bad("failed:"), style.wrap(&what, 2)).unwrap();
        let changed = s.changed.as_ref().map(|c| match c {
            Changed::No(how) => format!("no, {how}"),
            Changed::Yes(how) => format!("yes, {how}"),
            Changed::Unknown(how) => format!("unknown, {how}"),
        });
        if let Some(changed) = changed {
            writeln!(out, "  destination changed: {}", style.wrap(&clean(&changed), 4)).unwrap();
        }
        if let Some(next) = &s.next {
            writeln!(out, "  next: {}", style.wrap(&clean(next), 4)).unwrap();
        }
    }

    if h.commits.is_empty() {
        out += "\nNothing has been loaded yet.\n";
    } else {
        let columns = [
            text_column("stream").paint(Style::name),
            text_column("last loaded"),
            wrapped_column("holds"),
        ];
        let line = |c: &CommitRecord| {
            let at = ago((now() - c.at) / 1000);
            vec![Some(clean(&c.target)), Some(at), Some(clean(&reached(&c.state)))]
        };
        out.push('\n');
        out += &table(style, &columns, &h.commits.iter().map(line).collect::<Vec<_>>()).0;
    }

    let columns = [
        Column { room: Room::Whole, ..text_column("run (UTC)") },
        text_column("result").paint(Style::outcome),
        number_column("rows"),
        number_column("time"),
        number_column("rejected").paint(Style::trouble),
    ];
    let line = |(run, streams): &(RunRecord, Vec<StreamRecord>)| {
        vec![
            Some(moment(run.started_at / 1000)),
            Some(run.status.clone()),
            Some(number(streams.iter().map(|s| s.rows).sum())),
            Some(took(run).map_or("-".into(), duration)),
            Some(number(streams.iter().map(|s| s.rejected).sum())),
        ]
    };
    out.push('\n');
    out += &table(style, &columns, &h.runs.iter().map(line).collect::<Vec<_>>()).0;
    if h.runs.len() == RUNS as usize {
        writeln!(out, "{}", style.dim(&format!("The last {RUNS} runs."))).unwrap();
    }
    out
}

/// How far a stream is loaded, from what was stored with its last commit.
fn reached(state: &str) -> String {
    let state: Value = serde_json::from_str(state).unwrap_or_default();
    let reached = &state["reached"];
    let name = |key: &str| reached[key].as_str().unwrap_or_default().to_owned();
    match reached["read"].as_str() {
        Some("full") => "the whole table".into(),
        Some("cursor") => match bound(&reached["loaded"]) {
            // Rows with that value itself wait for a newer one.
            Some(value) if reached["loaded"]["inclusive"] == false => {
                format!("everything before {} {value}", name("column"))
            }
            Some(value) => format!("up to {} {value}", name("column")),
            None => "no rows yet".into(),
        },
        Some("resume") => "everything up to a position the source gave".into(),
        Some("part") => match bound(&reached["loaded"]) {
            Some(value) => format!("an unfinished replace, up to {} {value}", name("key")),
            None => "an unfinished replace".into(),
        },
        _ => "unknown".into(),
    }
}

fn bound(loaded: &Value) -> Option<String> {
    serde_json::from_value(loaded["value"].clone()).ok().map(|v| cursor_value(&v))
}

/// The same for machines, who also want to know whether rows with that very value are loaded.
fn up_to(state: &str) -> Value {
    let state: Value = serde_json::from_str(state).unwrap_or_default();
    let reached = &state["reached"];
    match bound(&reached["loaded"]) {
        Some(value) if reached["read"] == "cursor" => {
            json!({"column": reached["column"], "value": value,
                   "inclusive": reached["loaded"]["inclusive"]})
        }
        _ => Value::Null,
    }
}

fn history_json(h: &History, scrub: &Scrub) -> Value {
    let at = |millis: i64| moment(millis.div_euclid(1000)).replace(' ', "T") + "Z";
    let run = |(run, streams): &(RunRecord, Vec<StreamRecord>)| {
        let stream = |s: &StreamRecord| {
            let (changed, detail) = match &s.changed {
                None => (None, None),
                Some(Changed::No(how)) => (Some("no"), Some(how)),
                Some(Changed::Yes(how)) => (Some("yes"), Some(how)),
                Some(Changed::Unknown(how)) => (Some("unknown"), Some(how)),
            };
            json!({
                "source": s.source, "target": s.target, "read": s.read, "write": s.write,
                "status": s.status, "rows": s.rows, "rejected": s.rejected, "commits": s.commits,
                "retries": s.retries, "error": s.error.as_ref().map(|e| scrub.apply(e)),
                "destination_changed": changed, "destination": detail, "next": s.next,
            })
        };
        json!({
            "id": run.id, "status": run.status, "started_at": at(run.started_at),
            "finished_at": run.finished_at.filter(|_| looked(run).is_none()).map(at),
            "looked_at": looked(run).map(at), "seconds": took(run).map(|t| t.as_secs_f64()),
            "error": run.error.as_ref().map(|e| scrub.apply(e)),
            "streams": streams.iter().map(stream).collect::<Vec<_>>(),
        })
    };
    let commits = h.commits.iter().map(|c| {
        json!({"target": c.target, "loaded_at": at(c.at), "holds": reached(&c.state),
               "up_to": up_to(&c.state), "run_id": c.run_id})
    });
    json!({
        "pipeline": h.name, "streams": commits.collect::<Vec<_>>(),
        "runs": h.runs.iter().map(run).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn says_how_far_a_stream_is_loaded() {
        let cursor = |loaded: Value| {
            let reached = json!({"read": "cursor", "column": "at", "loaded": loaded});
            super::reached(&json!({ "reached": reached }).to_string())
        };
        let value = |ty: &str, value: Value| {
            cursor(json!({"value": {"type": ty, "value": value}, "inclusive": true}))
        };
        assert_eq!(value("int", json!(5)), "up to at 5");
        assert_eq!(value("date", json!(0)), "up to at 1970-01-01");
        let time = json!({"micros": 1_500_000, "utc": true});
        assert_eq!(value("timestamp_micros", time), "up to at 1970-01-01 00:00:01.500000 UTC");
        assert_eq!(cursor(Value::Null), "no rows yet");
        let before = json!({"value": {"type": "int", "value": 5}, "inclusive": false});
        assert_eq!(cursor(before), "everything before at 5");
        assert_eq!(reached(r#"{"reached":{"read":"full"}}"#), "the whole table");
        assert_eq!(reached("nonsense"), "unknown");
    }
}
