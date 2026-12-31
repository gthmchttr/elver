//! `elver connectors`: what the installed connectors can do, as they say themselves.

use crate::connectors::{failure, Connector, Connectors};
use crate::init::meaning;
use crate::ui::{clean, table, text_column, wrapped_column, Style, Ui};
use crate::{failure_json, failure_text, print_json, Outcome, FAILED};
use elver_protocol::*;
use elver_runner::{Cancel, Failure};
use serde_json::{json, Value};
use std::fmt::Write as _;
use std::sync::Arc;

struct Mode {
    side: &'static str,
    name: &'static str,
    feature: Feature,
    what: &'static str,
}

const fn mode(
    side: &'static str,
    name: &'static str,
    feature: Feature,
    what: &'static str,
) -> Mode {
    Mode { side, name, feature, what }
}

/// Those a stream can be given in a pipeline file.
const MODES: [Mode; 6] = [
    mode("read", "full", Feature::ReadTable, "every row, on every run"),
    mode("read", "cursor", Feature::Cursor, "rows above the highest value of a column so far"),
    mode(
        "read",
        "resume",
        Feature::Resume,
        "what is new since the last run: changes in a database, new files in a folder",
    ),
    mode("write", "append", Feature::Append, "adds rows; with files, that takes a folder"),
    mode("write", "replace", Feature::Replace, "swaps everything for the new rows, in one step"),
    mode("write", "merge", Feature::Merge, "updates rows by their key, and adds new ones"),
];
const MORE: [Mode; 5] = [
    mode("read", "together", Feature::ReadTogether, "several streams as of the same moment"),
    mode("write", "together", Feature::CommitTogether, "several streams in one commit"),
    mode("write", "deletes", Feature::Deletes, "removes rows that the source has deleted"),
    mode("write", "alter", Feature::Alter, "adapts a table to new and changed columns"),
    mode("write", "chunks", Feature::Chunks, "saves a big load in several commits"),
];

/// Why it cannot do that. `None` if it can.
fn limit<'a>(info: &'a ConnectorInfo, mode: &Mode) -> Option<&'a str> {
    let side = if mode.side == "read" { Feature::Source } else { Feature::Sink };
    let limits = &info.capabilities.limits;
    let found = [side, mode.feature].iter().find_map(|f| limits.iter().find(|l| l.feature == *f));
    found.map(|l| l.reason.as_str())
}

fn supported(style: Style, text: &str) -> String {
    if text == "yes" {
        style.good(text)
    } else {
        style.warn(text)
    }
}

/// What each of these connectors says about itself.
pub fn ask(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    names: &[String],
    cancel: &Cancel,
) -> Vec<Result<ConnectorInfo>> {
    let _waiting = ui.waiting("asking the connectors what they can do".into());
    let ask = |name: &str| {
        let connector = Connector::start(connectors, "connector", name, cancel)?;
        let info = connector.info().clone();
        connector.stop();
        Ok(info)
    };
    std::thread::scope(|s| {
        let asked: Vec<_> = names.iter().map(|name| s.spawn(|| ask(name))).collect();
        asked.into_iter().map(|t| t.join().expect("asking does not panic")).collect()
    })
}

pub fn connectors(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    name: Option<&str>,
    as_json: bool,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let names = match name {
        Some(name) => {
            connectors.require(&[name])?;
            vec![name.to_owned()]
        }
        None => connectors.installed(),
    };
    if names.is_empty() {
        return Err(vec![connectors.none()]);
    }
    let answers = ask(ui, connectors, &names, cancel);
    let (mut known, mut failures) = (vec![], vec![]);
    for (name, answer) in names.iter().zip(answers) {
        match answer {
            Ok(info) => known.push((name, info)),
            Err(e) => {
                let next = format!("install elver-connector-{} again", clean(name));
                failures.push(failure(e.message, e.class, next));
            }
        }
    }
    if cancel.is_set() || (known.is_empty() && !as_json) {
        return Err(failures);
    }
    let printed = if as_json {
        let status = if failures.is_empty() { "succeeded" } else { "failed" };
        let all: Vec<_> = known.iter().map(|(name, info)| describe(name, info)).collect();
        let problems: Vec<_> = failures.iter().map(failure_json).collect();
        print_json(ui, &json!({"status": status, "connectors": all, "problems": problems}))
    } else {
        let style = ui.out();
        let printed = ui.print(&match (name, &known[..]) {
            (Some(_), [(name, info)]) => detail(style, name, info),
            _ => overview(style, &known),
        });
        failures.iter().for_each(|f| ui.say(&failure_text(ui, f, false)));
        printed
    };
    Ok(if failures.is_empty() { Outcome::said(printed) } else { Outcome(FAILED) })
}

fn describe(name: &str, info: &ConnectorInfo) -> Value {
    let mut out = json!({
        "name": name,
        "version": info.version,
        "max_readers": info.capabilities.max_readers,
        "max_writers": info.capabilities.max_writers,
        "rustfs_and_minio": if info.capabilities.storage { "yes" } else { "no" },
        "cloud_storage": if info.capabilities.storage { "beta" } else { "no" },
        "notice": info.capabilities.notice,
        "source_settings": info.capabilities.source_settings,
        "sink_settings": info.capabilities.sink_settings,
    });
    for mode in MODES.iter().chain(&MORE) {
        out[mode.side][mode.name] = match limit(info, mode) {
            None => json!({"supported": true}),
            Some(why) => json!({"supported": false, "why": why}),
        };
    }
    out
}

fn overview(style: Style, known: &[(&String, ConnectorInfo)]) -> String {
    let mut columns = vec![text_column("connector").paint(Style::name), text_column("version")];
    columns.extend(MODES.iter().map(|m| text_column(m.name).paint(supported)));
    let row = |(name, info): &(&String, ConnectorInfo)| {
        let can = |m| if limit(info, m).is_none() { "yes" } else { "no" };
        let mut row = vec![Some(clean(name)), Some(clean(&info.version))];
        row.extend(MODES.iter().map(|m| Some(can(m).to_owned())));
        row
    };
    let rows: Vec<_> = known.iter().map(row).collect();
    let (mut out, hidden) = table(style, &columns, &rows);
    if !hidden.is_empty() {
        let note = format!("Too wide to show here: {}", hidden.join(", "));
        writeln!(out, "{}", style.dim(&style.wrap(&note, 0))).unwrap();
    }
    let ways = "Ways to read: full, cursor, resume. Ways to write: append, replace, merge.";
    let example = known.first().map_or("", |(name, _)| name);
    let next = format!("What they mean, limits and settings: elver connectors {}", clean(example));
    writeln!(out, "\n{}", style.wrap(ways, 0)).unwrap();
    let far = known.iter().filter(|(_, info)| info.capabilities.storage);
    let far: Vec<_> = far.map(|(name, _)| clean(name)).collect();
    if !far.is_empty() {
        let line = format!(
            "Also files in RustFS and MinIO, and in a cloud or on the web (beta): {}.",
            far.join(", ")
        );
        writeln!(out, "{}", style.wrap(&line, 0)).unwrap();
    }
    writeln!(out, "{}", style.wrap(&next, 0)).unwrap();
    out
}

fn detail(style: Style, name: &str, info: &ConnectorInfo) -> String {
    let mut out = format!("{} {}\n\n", style.bold(&clean(name)), clean(&info.version));
    let columns = [
        text_column("side"),
        text_column("mode").paint(Style::name),
        text_column("supported").paint(supported),
        wrapped_column("details"),
    ];
    let rows = MODES.iter().chain(&MORE).map(|m| {
        let (can, details) = match limit(info, m) {
            None => ("yes", m.what.to_owned()),
            Some(why) => ("no", clean(why)),
        };
        [m.side.to_owned(), m.name.into(), can.into(), details].map(Some).to_vec()
    });
    out += &table(style, &columns, &rows.collect::<Vec<_>>()).0;

    let caps = &info.capabilities;
    for (side, most) in [("reads", caps.max_readers), ("writes", caps.max_writers)] {
        if let Some(most) = most {
            let lanes = if most == 1 { "lane" } else { "lanes" };
            writeln!(out, "It {side} with at most {most} {lanes}.").unwrap();
        }
    }
    if let Some(notice) = &caps.notice {
        writeln!(out, "{}", style.wrap(&clean(notice), 0)).unwrap();
    }
    if caps.storage {
        out += "Its files may be in RustFS or MinIO. In beta: S3, Google Cloud Storage, Azure and the web.\n";
    }
    if caps.source_settings == caps.sink_settings {
        out += &settings(style, "Settings in `from` and `to`", &caps.source_settings);
    } else {
        out += &settings(style, "Settings in `from`", &caps.source_settings);
        out += &settings(style, "Settings in `to`", &caps.sink_settings);
    }
    out
}

fn settings(style: Style, title: &str, settings: &[Setting]) -> String {
    if settings.is_empty() {
        return String::new();
    }
    let columns = [
        text_column("setting").paint(Style::name),
        text_column("needed").paint(|style, text| match text {
            "required" => style.bold(text),
            _ => style.dim(text),
        }),
        text_column("set per").paint(Style::dim),
        wrapped_column("meaning"),
    ];
    let (required, optional): (Vec<_>, Vec<_>) = settings.iter().partition(|s| s.required);
    let rows = required.into_iter().chain(optional).map(|s| {
        let other = settings.iter().find(|other| other.replaces.as_ref() == Some(&s.name));
        let needed = match other {
            Some(other) if s.required => format!("this or {}", clean(&other.name)),
            _ => if s.required { "required" } else { "optional" }.into(),
        };
        let secret = if s.secret { "; secret, so keep it in an environment variable" } else { "" };
        let per = if s.shared { "connection" } else { "stream" };
        vec![Some(clean(&s.name)), Some(needed), Some(per.into()), Some(meaning(s) + secret)]
    });
    format!("\n{title}\n{}", table(style, &columns, &rows.collect::<Vec<_>>()).0)
}
