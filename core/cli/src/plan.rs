//! `elver check` and `elver plan`: everything there is to know before moving data.

use crate::connectors::{failure, Connector, Connectors, Scrub};
use crate::ui::{
    clean, clean_lines, count, duration, number, number_column, table, text_column, warn,
    wrapped_column, Style, Ui,
};
use crate::{
    failure_json, label, print_json, shell_word, type_name, Outcome, CANCELLED, FAILED, REFUSED,
};
use elver_config::{Limit, Pipeline, Read};
use elver_protocol::{Error, ErrorClass, Request, Response, Role, SchemaChange};
use elver_runner::stdio::{self, Input};
use elver_runner::{refusals, Cancel, Choice, Event, Failure, Plan, Runner, StreamPlan, ALL};
use serde_json::{json, Value};
use std::fmt::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub fn check(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    file: &Path,
    pipeline: &Pipeline,
    as_json: bool,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let ends = [(Role::Source, &pipeline.source), (Role::Sink, &pipeline.sink)];
    connectors.require(&ends.map(|(_, end)| end.connector.as_str()))?;
    let refused = stdio::refusals(pipeline, &pipeline.streams);
    if !refused.is_empty() {
        return Err(refused);
    }
    // Looking at what comes in would take it from the run that follows, and a program may do
    // anything.
    let once = stdio::used(pipeline, Role::Source) || stdio::runs(pipeline, Role::Source);
    let discovers = (pipeline.filters() || pipeline.resumes()) && !once;
    let connect = |i: usize| {
        let role = ends[i].0;
        let connector = Connector::configured(connectors, pipeline, role, Input::Leave, cancel)?;
        connector.call(Request::Check)?;
        if role == Role::Source && discovers {
            check_streams(pipeline, &connector)?;
        }
        Ok::<_, Error>(connector)
    };
    let waiting = ui.waiting(connecting(pipeline));
    // Side by side, so nobody waits twice.
    let [source, sink] = std::thread::scope(|s| {
        let threads = [0, 1].map(|i| s.spawn(move || connect(i)));
        threads.map(|t| t.join().expect("does not panic"))
    });
    // Before either is stopped, since one may be what the other complains about.
    let (source, sink) = match (source, sink) {
        (Ok(a), Err(e)) => {
            let e = a.in_the_way(e);
            (Ok(a), Err(e))
        }
        (Err(e), Ok(b)) => (Err(b.in_the_way(e)), Ok(b)),
        both => both,
    };
    let used = match (&source, &sink) {
        (Ok(a), Ok(b)) => pipeline.storage_is_used([a.info(), b.info()]),
        _ => Ok(()),
    };
    let stopped = |c: Connector| {
        let version = c.info().version.clone();
        c.stop();
        version
    };
    let explain = |e: Error, key: &str| {
        let next = match e.class {
            ErrorClass::Config => format!("correct `{key}` in {}", file.display()),
            _ => "make sure that it is running and can be reached from here, then try again".into(),
        };
        failure(connectors.scrub.apply(&e.message), e.class, next)
    };
    let reached = [
        source.map(stopped).map_err(|e| explain(e, "from")),
        sink.map(stopped).map_err(|e| explain(e, "to")),
    ];
    let used = used.map_err(|e| explain(e, "storage"));
    drop(waiting);
    connectors.last_words();

    let problems = reached.iter().filter_map(|r| r.as_ref().err());
    let problems: Vec<_> = problems.chain(used.as_ref().err()).collect();
    let code = if problems.is_empty() {
        0
    } else if cancel.is_set() {
        CANCELLED
    } else if problems.iter().any(|f| f.class == ErrorClass::Config) {
        REFUSED
    } else {
        FAILED
    };
    let printed = if as_json {
        let status = match code {
            0 => "succeeded",
            CANCELLED => "cancelled",
            _ => "failed",
        };
        let side = |i: usize| {
            json!({"connector": ends[i].1.connector, "version": reached[i].as_ref().ok(),
                   "reached": reached[i].is_ok()})
        };
        let problems: Vec<_> = problems.into_iter().map(failure_json).collect();
        let result = json!({"status": status, "pipeline": pipeline.name, "source": side(0),
                            "destination": side(1), "problems": problems});
        print_json(ui, &result)
    } else {
        let named = pipeline.streams.iter().filter(|s| s.source.name != ALL).count() as u64;
        let streams = match pipeline.streams.len() as u64 - named {
            0 => count(named, "stream"),
            _ if named == 0 => "all streams".into(),
            _ => format!("{} and all others that match", count(named, "stream")),
        };
        let file_name = clean(&file.display().to_string());
        let (from, to) = (&pipeline.source.connector, &pipeline.sink.connector);
        let line = |part: &str, result: &str, details: String| {
            vec![Some(part.into()), Some(result.into()), Some(details)]
        };
        let mut rows =
            vec![line("file", "ok", format!("{file_name} is valid: {from} to {to}, {streams}"))];
        for ((role, end), reached) in ends.iter().zip(&reached) {
            let side = if *role == Role::Source { "source" } else { "destination" };
            rows.push(match reached {
                Ok(version) => {
                    let (name, version) = (&end.connector, clean(version));
                    line(side, "ok", format!("{name} can be reached (connector {version})"))
                }
                Err(f) => {
                    line(side, "failed", format!("{}\nnext: {}", clean_lines(&f.what), f.next))
                }
            });
        }
        if let Err(f) = &used {
            let why = format!("{}\nnext: {}", clean_lines(&f.what), f.next);
            rows.push(line("storage", "failed", why));
        }
        let columns = [
            text_column("part").paint(Style::name),
            text_column("result").paint(Style::outcome),
            wrapped_column("details"),
        ];
        let mut out = table(ui.out(), &columns, &rows).0;
        if code == 0 {
            writeln!(out, "\nNext: elver plan {}", shell_word(file)).unwrap();
        }
        ui.print(&out)
    };
    Ok(if code == 0 { Outcome::said(printed) } else { Outcome(code) })
}

/// Only the database can tell whether a condition is right and whether it keeps what resuming needs,
/// and only for the streams it has.
fn check_streams(pipeline: &Pipeline, source: &Connector) -> elver_protocol::Result<()> {
    let found = match source.call(Request::Discover)? {
        Response::Streams { streams } => streams,
        other => return source.unexpected(&other),
    };
    let wrong = refusals(pipeline, &found).into_iter();
    let wrong: Vec<_> =
        wrong.map(|f| format!("{}: {}", f.stream.unwrap_or_default(), f.what)).collect();
    match wrong.is_empty() {
        true => Ok(()),
        false => Err(Error::config(wrong.join("\n"))),
    }
}

pub fn connecting(pipeline: &Pipeline) -> String {
    if stdio::used(pipeline, Role::Source) {
        return format!("reading standard input, connecting to {}", pipeline.sink.connector);
    }
    if stdio::runs(pipeline, Role::Source) {
        return format!("running a program, connecting to {}", pipeline.sink.connector);
    }
    match (&pipeline.source.connector, &pipeline.sink.connector) {
        (a, b) if a == b => format!("connecting to {a}, both source and destination"),
        (a, b) => format!("connecting to {a} and {b}"),
    }
}

/// What to say while waiting for the next try.
pub fn retrying(error: &str, wait: Duration) -> String {
    format!("{error}. Trying again in {}", duration(wait))
}

pub fn plan(
    ui: &Arc<Ui>,
    scrub: &Scrub,
    runner: &Runner,
    file: &Path,
    pipeline: &Pipeline,
    as_json: bool,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let waiting = ui.waiting(connecting(pipeline));
    let plan = runner.plan(pipeline, cancel, &mut |event| {
        if let Event::Reconnecting { error, wait } = event {
            warn(ui, &retrying(&scrub.apply(&error), wait));
        }
    });
    drop(waiting);
    let plan = plan?;
    let printed = if as_json {
        print_json(ui, &plan_json(pipeline, &plan))
    } else {
        let mut out = plan_text(ui.out(), pipeline, &plan);
        writeln!(out, "\nNothing was moved. To load: elver run {}", shell_word(file)).unwrap();
        ui.print(&out)
    };
    Ok(Outcome::said(printed))
}

fn plan_text(style: Style, pipeline: &Pipeline, plan: &Plan) -> String {
    let streams: usize = plan.units.iter().map(|u| u.streams.len()).sum();
    let head = format!(
        "{}: {} from {} to {}, {} at a time",
        style.bold(&clean(&plan.pipeline)),
        count(streams as u64, "stream"),
        pipeline.source.connector,
        pipeline.sink.connector,
        count(plan.lanes.into(), "lane"),
    );
    let mut out = style.wrap(&head, 0) + "\n";
    // Streams that follow each other and are treated alike share one explanation.
    let mut alike: Vec<(Vec<&StreamPlan>, bool)> = vec![];
    for unit in &plan.units {
        let together = unit.streams.len() > 1;
        for (i, s) in unit.streams.iter().enumerate() {
            match alike.last_mut() {
                Some((group, t))
                    if (*t == together && (i > 0 || !together))
                        && group[0].choices == s.choices
                        && group[0].alter == s.alter =>
                {
                    group.push(s)
                }
                _ => alike.push((vec![s], together)),
            }
        }
    }
    for (group, together) in alike {
        out.push('\n');
        let line = |s: &&StreamPlan| {
            vec![
                Some(clean(&label(&s.source))),
                Some(clean(&label(&s.target))),
                Some(s.est_rows.map_or("unknown".into(), |n| format!("about {}", number(n)))),
                Some(number(s.schema.fields.len() as u64)),
            ]
        };
        let columns = [
            wrapped_column("from").paint(Style::name),
            wrapped_column("to").paint(Style::name),
            number_column("rows"),
            number_column("columns"),
        ];
        out += &table(style, &columns, &group.iter().map(line).collect::<Vec<_>>()).0;
        let mut choices = group[0].choices.clone();
        if together {
            let why = "you asked for it: read from one moment and committed at once".into();
            choices.push(Choice { what: "together", chosen: "yes".into(), why });
        }
        match group[0].alter.as_deref() {
            None | Some([]) => {}
            Some(changes) => {
                let chosen = changes.iter().map(change).collect::<Vec<_>>().join(", ");
                let why = "so that the rows fit; nothing in it is lost".into();
                choices.push(Choice { what: "alter", chosen, why });
            }
        }
        let limit = group[0].max_rejected;
        let same = group.iter().all(|s| s.max_rejected == limit && s.errors.is_none());
        if same && limit != Limit::NONE {
            let chosen = match limit {
                Limit::Rows(n) => format!("up to {}", number(n)),
                other => format!("up to {other}"),
            };
            choices.push(Choice { what: "bad rows", chosen, why: "you allowed that many".into() });
        }
        let line =
            |c: Choice| vec![Some(c.what.into()), Some(clean(&c.chosen)), Some(clean(&c.why))];
        let columns = [
            text_column("setting"),
            wrapped_column("choice").paint(Style::bold),
            wrapped_column("why").paint(Style::dim),
        ];
        out += &table(style, &columns, &choices.into_iter().map(line).collect::<Vec<_>>()).0;
    }
    out
}

fn change(change: &SchemaChange) -> String {
    match change {
        SchemaChange::AddColumn { field } => {
            format!("add column {} ({})", field.name, type_name(&field.ty))
        }
        SchemaChange::Widen { column, to } => format!("widen {column} to {}", type_name(to)),
        SchemaChange::AllowNull { column } => format!("allow null in {column}"),
    }
}

fn plan_json(pipeline: &Pipeline, plan: &Plan) -> Value {
    let stream = |s: &StreamPlan| {
        let read = match &s.read {
            Read::Full => json!({"mode": "full"}),
            Read::Cursor { column } => json!({"mode": "cursor", "column": column}),
            Read::Resume => json!({"mode": "resume"}),
        };
        let choices = s.choices.iter();
        let choices = choices.map(|c| json!({"what": c.what, "chosen": c.chosen, "why": c.why}));
        json!({
            "source": label(&s.source), "target": label(&s.target), "read": read,
            "write": s.write, "key": s.key, "columns": s.schema.fields,
            "max_rejected": s.max_rejected.to_string(), "errors": s.errors.as_ref().map(label), "estimated_rows": s.est_rows, "alter": s.alter,
            "where": s.filter, "where_changed": s.last_filter.is_some(),
            "last_where": s.last_filter.clone().flatten(),
            "newest_may_wait": s.choices.iter().any(|c| c.what == "newest"),
            "choices": choices.collect::<Vec<_>>(),
        })
    };
    let units = plan.units.iter().map(|u| {
        json!({"several_commits": u.large, "streams": u.streams.iter().map(stream).collect::<Vec<_>>()})
    });
    json!({
        "status": "succeeded", "pipeline": plan.pipeline, "source": pipeline.source.connector,
        "destination": pipeline.sink.connector, "lanes": plan.lanes,
        "units": units.collect::<Vec<_>>(),
    })
}
