//! Which requests a read makes, and the position after them: one value for each part, so that a
//! part that is added later begins at its own start.

use crate::api::{text, Each, Stream, Texts};
use elver_files::value::{civil, date, integer, timestamp};
use elver_sdk::protocol::ReadMode;
use elver_sdk::{Error, Result};
use serde_json::{Map, Value};
use std::ops::RangeInclusive;

/// Most requests of a read that is one of several steps.
const STEP: usize = 64;

/// One combination of the values of `each`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Part {
    /// In a position. Values of `each` with `/` between them, or `all`.
    pub name: String,
    pub values: Texts,
}

/// A value that only grows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mark {
    pub text: String,
    pub order: i64,
    /// Several rows can have the same.
    pub time: bool,
}

impl Mark {
    pub fn parse(text: &str) -> Option<Self> {
        let bytes = text.as_bytes();
        let time =
            || timestamp(bytes, true, false).or_else(|_| timestamp(bytes, false, false)).ok();
        let (order, is_time) = match integer(bytes, false) {
            Ok(n) => (n, false),
            Err(_) => (time()?, true),
        };
        Some(Self { text: text.into(), order, time: is_time })
    }
}

/// One request, and those for the pages that follow it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub part: usize,
    pub days: Option<RangeInclusive<i32>>,
    pub since: Option<Mark>,
}

pub struct Work {
    pub jobs: Vec<Job>,
    /// The position once the jobs are done, but for what `since` finds.
    pub position: Map<String, Value>,
    pub more: bool,
}

pub fn day(days: i32) -> String {
    let (year, month, day) = civil(days.into());
    format!("{year:04}-{month:02}-{day:02}")
}

pub fn parts(stream: &Stream) -> Vec<Part> {
    let mut parts = vec![Part { name: String::new(), values: Texts::new() }];
    for (name, each) in &stream.each {
        let choices: Vec<(String, Texts)> = match each {
            Each::Values(all) => all.iter().filter_map(text).map(|v| (v, Texts::new())).collect(),
            Each::Named(all) => {
                let own = |v: &std::collections::BTreeMap<String, Value>| {
                    v.iter().filter_map(|(n, v)| Some((n.clone(), text(v)?))).collect()
                };
                all.iter().map(|(n, v)| (n.clone(), own(v))).collect()
            }
        };
        let with = |part: &Part, (value, own): &(String, Texts)| {
            let mut values = part.values.clone();
            values.extend(own.clone());
            values.insert(name.clone(), value.clone());
            let slash = if part.name.is_empty() { "" } else { "/" };
            Part { name: format!("{}{slash}{value}", part.name), values }
        };
        parts = parts.iter().flat_map(|p| choices.iter().map(|c| with(p, c))).collect();
    }
    if stream.each.is_empty() {
        parts[0].name = "all".into();
    }
    parts
}

/// `position` is that of this stream alone, and `today` is in UTC. `repeats`: rows that were read
/// before may come again.
pub fn work(
    stream: &Stream,
    parts: &[Part],
    mode: &ReadMode,
    position: Map<String, Value>,
    repeats: bool,
    today: i32,
) -> Result<Work> {
    let resumed = matches!(mode, ReadMode::Resume { .. });
    let steps = matches!(mode, ReadMode::Resume { max_rows: Some(_), .. });
    let depth = |name: &str| name.split('/').count() + usize::from(name != "all");
    if let Some(old) = position.keys().find(|k| depth(k) != depth(&parts[0].name)) {
        if !repeats {
            return Err(Error::config(format!(
                "it was read by {old} so far and now by {}, so rows would be loaded twice; use \
                 write: merge, or another target",
                parts[0].name
            )));
        }
    }
    let old = |part: &Part| position.get(&part.name).and_then(Value::as_str);
    let bad = || Error::fatal("not a position of this connector");
    let Some(days) = &stream.days else {
        let job = |(part, p): (usize, &Part)| {
            let since = old(p).filter(|_| resumed);
            let since = since.map(|t| Mark::parse(t).ok_or_else(bad)).transpose()?;
            Ok(Job { part, days: None, since })
        };
        let jobs = parts.iter().enumerate().map(job).collect::<Result<_>>()?;
        return Ok(Work { jobs, position, more: false });
    };
    let last = i32::try_from(days.delay).map_or(i32::MIN, |d| today.saturating_sub(d));
    let last = days.to.map_or(last, |to| to.min(last));
    let span = i32::from(days.span);
    let (mut jobs, mut again) = (vec![], vec![]);
    for (part, p) in parts.iter().enumerate() {
        let done = old(p).filter(|_| resumed);
        let done = done.map(|t| date(t.as_bytes()).map_err(|_| bad())).transpose()?;
        let from = done.map_or(days.from, |d| (d + 1).max(days.from));
        if let Some(done) = done.filter(|_| repeats && days.again > 0) {
            let start = (done + 1 - i32::from(days.again)).max(days.from);
            again.extend(spans(part, start, done.min(last), span));
        }
        jobs.extend(spans(part, from, last, span));
    }
    let more = steps && jobs.len() > STEP;
    if more {
        jobs.truncate(STEP);
    }
    let mut position = position;
    for job in &jobs {
        let end = job.days.as_ref().map(|d| day(*d.end()));
        position.insert(parts[job.part].name.clone(), end.into());
    }
    if !more {
        jobs.extend(again);
    }
    Ok(Work { jobs, position, more })
}

fn spans(part: usize, mut from: i32, last: i32, span: i32) -> Vec<Job> {
    let mut jobs = vec![];
    while from <= last {
        let to = last.min(from.saturating_add(span - 1));
        jobs.push(Job { part, days: Some(from..=to), since: None });
        from = to + 1;
    }
    jobs
}
