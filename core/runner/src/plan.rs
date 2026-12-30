//! Decides how each stream is loaded, and says why. Pure: it only looks at what the user wrote,
//! what both connectors can do and what the source holds.

use crate::failure::Failure;
use crate::{stdio, Tuning};
use elver_config::{Limit, Names, Pipeline, Profile, Read, Stream};
use elver_protocol::settings::distance;
use elver_protocol::storage::{Address, Cloud};
use elver_protocol::*;
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;

/// Written in place of a stream name to mean all of them.
pub const ALL: &str = "*";
/// Used when a source knows how many rows it has, but not how many bytes.
const ROW_BYTES: u64 = 100;

#[derive(Debug, Clone)]
pub struct Plan {
    pub pipeline: String,
    /// Lanes at a time.
    pub lanes: u32,
    /// Loaded one after the other.
    pub units: Vec<Unit>,
    pub(crate) names: Names,
}

/// Streams that are read from one view and committed together. Usually just one.
#[derive(Debug, Clone)]
pub struct Unit {
    pub streams: Vec<StreamPlan>,
    /// Targets for bad rows that commit together with the streams. Empty if the sink cannot do
    /// that, and they are saved on their own.
    pub errors: Vec<ErrorsTarget>,
    /// May be committed in several chunks.
    pub large: bool,
    /// A full read is only divided if the user asked for it: this is the key it goes by.
    pub divide_by: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ErrorsTarget {
    /// Whose bad rows, as an index into the streams.
    pub of: usize,
    pub target: StreamId,
    pub write: WriteMode,
}

#[derive(Debug, Clone)]
pub struct StreamPlan {
    pub source: StreamId,
    pub target: StreamId,
    pub read: Read,
    pub write: WriteMode,
    pub key: Vec<String>,
    /// The user chose the key, rather than the source.
    pub own_key: bool,
    pub columns: Option<Vec<String>>,
    pub max_rejected: Limit,
    /// Where bad rows are saved.
    pub errors: Option<StreamId>,
    pub est_rows: Option<u64>,
    /// What the source said the stream looks like, after choosing columns.
    pub schema: Schema,
    /// What an existing target needs first. `None` if the target could not be looked at.
    pub alter: Option<Vec<SchemaChange>>,
    pub choices: Vec<Choice>,
    /// The condition for the rows that are read.
    pub filter: Option<String>,
    /// What it was at the last load, if that was another one.
    pub last_filter: Option<Option<String>>,
}

/// One decision, as `elver plan` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Choice {
    pub what: &'static str,
    pub chosen: String,
    pub why: String,
}

impl fmt::Display for Choice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {} ({})", self.what, self.chosen, self.why)
    }
}

pub(crate) fn choice(what: &'static str, chosen: impl Into<String>, why: &str) -> Choice {
    Choice { what, chosen: chosen.into(), why: why.into() }
}

pub(crate) fn label(id: &StreamId) -> String {
    match &id.namespace {
        Some(namespace) => format!("{namespace}.{}", id.name),
        None => id.name.clone(),
    }
}

impl Unit {
    /// Everything that is locked and committed: first the streams, then the bad rows.
    pub(crate) fn targets(&self) -> impl Iterator<Item = &StreamId> {
        self.streams.iter().map(|s| &s.target).chain(self.errors.iter().map(|e| &e.target))
    }
    pub(crate) fn label(&self) -> String {
        self.streams.iter().map(|s| label(&s.target)).collect::<Vec<_>>().join(", ")
    }
}

const YOU: &str = "you asked for it";

pub(crate) fn plan(
    pipeline: &Pipeline,
    source: &ConnectorInfo,
    sink: &ConnectorInfo,
    found: &[StreamInfo],
    tuning: &Tuning,
) -> Result<Plan, Vec<Failure>> {
    let mut problems = vec![];
    let names = Names::new(&source.capabilities, &sink.capabilities);
    let streams = expand(&pipeline.streams, found, &names, &mut problems);
    let planner = Planner {
        source,
        sink,
        tuning,
        // Everything in a group is read in the same way, so one wish decides for all.
        resume: pipeline.options.together
            && streams.iter().any(|(s, _)| s.read == Some(Read::Resume)),
    };
    let mut planned = vec![];
    for (stream, info) in &streams {
        match planner.stream(stream, info) {
            Ok(mut plan) => {
                for side in [source, sink] {
                    let notice = side.capabilities.notice.iter();
                    plan.choices.extend(notice.map(|why| choice("connector", &side.name, why)));
                }
                plan.choices.extend(cloud(pipeline, source, sink, stream, plan.write));
                planned.push(plan);
            }
            Err(e) => problems.push(Failure::early(Some(&label(&stream.target)), e)),
        }
    }

    // Many systems ignore case, so to them these would be one target.
    let mut targets = HashMap::new();
    for (s, _) in &streams {
        if let Some(other) = targets.insert(label(&s.target).to_lowercase(), &s.source) {
            let (a, b) = (label(other), label(&s.source));
            let e = Error::config(format!("{a:?} and {b:?} would both be loaded into this target"));
            let next = "give each stream its own target; upper and lower case count as the same";
            problems.push(Failure::early(Some(&label(&s.target)), e).next(next));
        }
    }

    problems.extend(stdio::refusals(pipeline, streams.iter().map(|(s, _)| s)));

    for (s, _) in &streams {
        let Some(errors) = s.errors_target() else { continue };
        let taken = targets.insert(label(&errors).to_lowercase(), &s.source);
        if let Some(other) = taken {
            let e = Error::config(format!(
                "its bad rows would be saved in {:?}, where {:?} is loaded already",
                label(&errors),
                label(other)
            ));
            let next = "give each its own name, as in `errors: \"{stream}_errors\"`";
            problems.push(Failure::early(Some(&label(&s.target)), e).next(next));
        }
    }

    let mut units = vec![];
    if pipeline.options.together && streams.len() > 1 {
        let resumed = planned.iter().filter(|s| s.read == Read::Resume).count();
        let mixed = resumed > 0 && resumed < planned.len();
        let mixed = mixed.then(|| {
            Error::config("`together` cannot mix streams that resume with streams that do not")
        });
        let able = [
            planner.source.can(Feature::ReadTogether),
            planner.sink.can(Feature::CommitTogether),
            mixed.map_or(Ok(()), Err),
        ];
        problems.extend(able.into_iter().filter_map(Result::err).map(|e| Failure::early(None, e)));
        if !planned.is_empty() {
            units.push(planned);
        }
    } else {
        units.extend(planned.into_iter().map(|s| vec![s]));
    }
    let mut out = vec![];
    for streams in units {
        let name = label(&streams[0].target);
        match planner.profile(streams, pipeline.options.profile, found) {
            Ok(unit) => out.push(unit),
            Err(e) => problems.push(Failure::early(Some(&name), e)),
        }
    }
    if !problems.is_empty() {
        return Err(problems);
    }

    let cpus = || std::thread::available_parallelism().map_or(1, |n| n.get() as u32);
    let lanes = [source.capabilities.max_readers, sink.capabilities.max_writers]
        .into_iter()
        .flatten()
        .fold(pipeline.options.parallelism.unwrap_or_else(cpus), u32::min);
    Ok(Plan { pipeline: pipeline.name.clone(), lanes: lanes.max(1), units: out, names })
}

/// What the source refuses of the streams that a pipeline loads: their filters, and to resume them.
pub fn refusals(pipeline: &Pipeline, found: &[StreamInfo]) -> Vec<Failure> {
    let streams = expand(&pipeline.streams, found, &Names::default(), &mut vec![]);
    let wrong = streams.iter().filter_map(|(s, info)| {
        let filter = info.filter.as_ref().and_then(|f| f.refused.as_ref());
        let resume = info.resume.refused.as_ref().filter(|_| s.read == Some(Read::Resume));
        let why = filter.or(resume)?.clone();
        Some(Failure::early(Some(&label(&info.id)), Error::config(why)))
    });
    wrong.collect()
}

/// A name without a namespace means the only stream of that name, wherever it is. The target keeps
/// the name as it was written, so it goes to the destination's own default namespace.
fn with_namespace(s: &Stream, found: &[StreamInfo]) -> Stream {
    let mut s = s.clone();
    if s.source.namespace.is_none() && !found.iter().any(|f| f.id == s.source) {
        let mut same = found.iter().filter(|f| f.id.name == s.source.name);
        if let (Some(only), None) = (same.next(), same.next()) {
            s.source = only.id.clone();
        }
    }
    s
}

/// What to write in place of a stream that does not exist.
fn instead(wanted: &StreamId, found: &[StreamInfo]) -> String {
    let edits = |id: &StreamId| {
        let (a, b) = (id.name.to_lowercase(), wanted.name.to_lowercase());
        // The right name in the wrong namespace is always worth mentioning.
        if a == b || wanted.namespace.is_none() {
            return distance(&a, &b);
        }
        distance(&label(id).to_lowercase(), &label(wanted).to_lowercase())
    };
    let quoted = |id: &StreamId| format!("{:?}", label(id));
    let mut near: Vec<_> = found.iter().map(|f| (edits(&f.id), &f.id)).collect();
    // Two edits turn any two-letter name into any other.
    near.retain(|(n, id)| *n <= 2 && *n < id.name.chars().count());
    near.sort_by_key(|(n, _)| *n);
    if !near.is_empty() {
        let near: Vec<_> = near.iter().take(3).map(|(_, id)| quoted(id)).collect();
        return format!("did you mean {}?", near.join(" or "));
    }
    let some: Vec<_> = found.iter().take(5).map(|f| quoted(&f.id)).collect();
    match found.len() - some.len() {
        _ if some.is_empty() => "check that this user may read it: the source shows none".into(),
        0 => format!("choose one that it has: {}", some.join(", ")),
        more => format!("choose one that it has: {} or one of {more} more", some.join(", ")),
    }
}

/// Replaces `*` by what the source holds and finds every other stream in it.
fn expand<'a>(
    wanted: &[Stream],
    found: &'a [StreamInfo],
    names: &Names,
    problems: &mut Vec<Failure>,
) -> Vec<(Stream, &'a StreamInfo)> {
    let wanted: Vec<Stream> = wanted.iter().map(|s| with_namespace(s, found)).collect();
    let mut out = vec![];
    for s in &wanted {
        let mut problem = |what: String, next: &str| {
            let e = Error::config(what);
            problems.push(Failure::early(Some(&label(&s.target)), e).next(next));
        };
        if s.source.name != ALL {
            match found.iter().find(|f| f.id == s.source) {
                Some(info) => out.push((names.settle(s), info)),
                None => {
                    let what = format!("the source has no stream {:?}", label(&s.source));
                    problem(what, &instead(&s.source, found));
                }
            }
            continue;
        }
        if s.target.name != ALL {
            problem(
                "many streams cannot be loaded into one target".into(),
                "leave out the target's name, or name one stream",
            );
            continue;
        }
        let moved = s.target.namespace != s.source.namespace;
        // The most specific entry wins: a name, then a namespace, then everything.
        let better = |w: &Stream, id: &StreamId| {
            let whole = w.source.name == ALL && w.source.namespace.is_some();
            w.source == *id
                || (whole && s.source.namespace.is_none() && w.source.namespace == id.namespace)
        };
        let named = |id: &StreamId| wanted.iter().any(|w| better(w, id));
        let all =
            |f: &&StreamInfo| s.source.namespace.is_none() || s.source.namespace == f.id.namespace;
        let matching: Vec<_> = found.iter().filter(all).collect();
        if matching.is_empty() {
            problem(
                format!("the source has no streams matching {:?}", label(&s.source)),
                "check the name, and that this user may read them",
            );
        }
        for info in matching.into_iter().filter(|f| !named(&f.id)) {
            let mut target = names.target(&info.id);
            if moved {
                target = StreamId { namespace: s.target.namespace.clone(), ..info.id.clone() };
            }
            out.push((Stream { source: info.id.clone(), target, ..s.clone() }, info));
        }
    }
    out
}

trait Can {
    fn can(&self, feature: Feature) -> Result<()>;
}
impl Can for ConnectorInfo {
    fn can(&self, feature: Feature) -> Result<()> {
        self.capabilities.require(feature).map_err(|e| e.context(&self.name))
    }
}

struct Planner<'a> {
    source: &'a ConnectorInfo,
    sink: &'a ConnectorInfo,
    tuning: &'a Tuning,
    resume: bool,
}

fn feature(write: WriteMode) -> Feature {
    match write {
        WriteMode::Append => Feature::Append,
        WriteMode::Replace => Feature::Replace,
        WriteMode::Merge => Feature::Merge,
    }
}

/// The store that a setting of this stream leads to, if the connector can go there.
fn store(info: &ConnectorInfo, all: &Value, own: &Value) -> Option<Address> {
    if !info.capabilities.storage {
        return None;
    }
    let own = own.as_object();
    let taken = |name: &String| own.is_some_and(|o| o.contains_key(name));
    let all = all.as_object().into_iter().flatten().filter(|(name, _)| !taken(name));
    let mut found = own.into_iter().flatten().chain(all).filter_map(|(name, v)| {
        let address = Address::parse(v.as_str()?).ok()?;
        // Other settings may have the address of a service, such as a catalog.
        (address.cloud != Cloud::Web || name == "path").then_some(address)
    });
    found.next().map(|a| a.store())
}

/// What to know about a stream that comes from or goes to an object store.
fn cloud(
    pipeline: &Pipeline,
    source: &ConnectorInfo,
    sink: &ConnectorInfo,
    s: &Stream,
    write: WriteMode,
) -> Vec<Choice> {
    let mut from = store(source, &pipeline.source.settings, &s.own.from);
    let mut choices = vec![];
    if let Some(web) = from.take_if(|a| a.cloud == Cloud::Web) {
        let why = "new. One file without patterns; a change while it is read is noticed as far as \
                   the server tells";
        choices.push(choice("web (beta)", web.to_string(), why));
    }
    let to = store(sink, &pipeline.sink.settings, &s.own.to);
    let mut stores: Vec<_> = from.iter().chain(&to).map(Address::to_string).collect();
    stores.dedup();
    if stores.is_empty() {
        return choices;
    }
    let beta = "ready for RustFS and MinIO; other stores are beta, so check what it loads";
    choices.push(choice("store", stores.join(", "), beta));
    // Files cannot be merged into. What can has a log or a catalog, and commits in one step.
    if to.is_some() && sink.capabilities.require(Feature::Merge).is_err() {
        let (chosen, why) = match write {
            WriteMode::Replace => (
                "NOT IN ONE STEP",
                "the new files appear one after another and then the old ones go, so whoever \
                 lists the folder meanwhile sees rows twice: usually for seconds, after a crash \
                 until the next run. One file for one other is one step",
            ),
            _ => (
                "not in one step",
                "they appear one after another: usually within seconds, after a crash with the \
                 next run. One file is one step",
            ),
        };
        choices.push(choice("several files", chosen, why));
    }
    choices
}

impl Planner<'_> {
    fn stream(&self, s: &Stream, info: &StreamInfo) -> Result<StreamPlan> {
        let schema = select(&info.schema, s.columns.as_deref())?;
        let has = |c: &String| schema.fields.iter().any(|f| f.name == *c);
        let mut choices = vec![];

        let own_key = s.key.as_ref().is_some_and(|k| !k.is_empty());
        let key = match &s.key {
            Some(key) => {
                if let Some(missing) = key.iter().find(|c| !has(c)) {
                    return Err(no_column("key", missing, info, s.columns.is_some()));
                }
                key.clone()
            }
            // Loading a part of a key would make different rows look the same.
            None if info.primary_key.iter().all(has) => info.primary_key.clone(),
            None => vec![],
        };

        let (read, why) = self.read(s, !key.is_empty())?;
        choices.push(choice("read", describe(&read), &why));
        match &read {
            Read::Full => self.source.can(Feature::ReadTable)?,
            Read::Resume => {
                self.source.can(Feature::Resume)?;
                if let Some(why) = &info.resume.refused {
                    return Err(Error::config(why.clone()));
                }
                if let Some(note) = &info.resume.note {
                    choices.push(choice("changes", "since the last load", note));
                }
            }
            Read::Cursor { column } => {
                self.source.can(Feature::ReadTable)?;
                self.source.can(Feature::Cursor)?;
                let Some(field) = info.schema.fields.iter().find(|f| f.name == *column) else {
                    return Err(no_column("cursor", column, info, false));
                };
                orderable(field)?;
            }
        }
        if let Some(why) = &info.loses {
            choices.push(choice("values", "cut", why));
        }

        let (write, why) = self.write(s, &read, &key)?;
        choices.push(choice("write", describe_write(write), &why));
        if let Some(filter) = &info.filter {
            let why = filter.refused.as_ref();
            if let Some(why) = why.or(filter.no_resume.as_ref().filter(|_| read == Read::Resume)) {
                return Err(Error::config(why.clone()));
            }
            let why = match write {
                WriteMode::Replace => "",
                _ => "; one that is loaded stays, even if this is no longer true for it",
            };
            let why = format!("only rows for which this is true are read{why}");
            choices.push(choice("where", &filter.condition, &why));
        }
        self.sink.can(feature(write))?;
        if write == WriteMode::Merge && key.is_empty() {
            let why = if info.primary_key.is_empty() {
                "merge needs a key, and the source reports none: set `key`"
            } else {
                "merge needs a key, and `columns` leaves a part of it out"
            };
            return Err(Error::config(why));
        }
        if write == WriteMode::Replace && read != Read::Full {
            let why = "replace needs the whole table, but only new rows would be read";
            return Err(Error::config(why));
        }
        match &read {
            Read::Cursor { column } if write == WriteMode::Merge && own_key && !has(column) => {
                let why = format!(
                    "`columns` must include the cursor {column:?}, which tells the newest of \
                     several rows with the same key"
                );
                return Err(Error::config(why));
            }
            _ => {}
        }
        if let (Read::Cursor { column }, WriteMode::Append) = (&read, write) {
            // Whether another column is unique is only known once the read is open.
            if info.primary_key != [column.as_str()] {
                let why = format!(
                    "unless the source keeps {column} unique, rows with its newest value wait \
                     until a newer one appears, because more may still arrive. {}",
                    load_at_once(self.sink.can(Feature::Merge).is_ok())
                );
                choices.push(choice("newest", "may wait", &why));
            }
        }
        if !key.is_empty() {
            let why = if own_key { YOU } else { "the source's primary key" };
            choices.push(choice("key", key.join(", "), why));
        }
        let errors = s.errors_target();
        if let Some(errors) = &errors {
            let why = match s.max_rejected {
                Limit::All => "all of them, however many".into(),
                limit => format!("up to {limit}, then the load fails"),
            };
            choices.push(choice("bad rows", label(errors), &why));
        }

        Ok(StreamPlan {
            source: s.source.clone(),
            target: s.target.clone(),
            read,
            write,
            key,
            own_key,
            columns: s.columns.clone(),
            max_rejected: s.max_rejected,
            errors,
            est_rows: info.est_rows,
            schema,
            alter: None,
            choices,
            filter: info.filter.as_ref().map(|f| f.condition.clone()),
            last_filter: None,
        })
    }

    fn read(&self, s: &Stream, keyed: bool) -> Result<(Read, String)> {
        if let Some(read) = &s.read {
            return Ok((read.clone(), YOU.into()));
        }
        if self.resume {
            return Ok((Read::Resume, "the streams it is loaded together with resume too".into()));
        }
        let table = self.source.can(Feature::ReadTable);
        let resume = self.source.can(Feature::Resume);
        let merge = keyed && self.sink.can(Feature::Merge).is_ok();
        match s.write {
            // Appending a whole table twice duplicates it.
            Some(WriteMode::Append) => match resume {
                Ok(()) => Ok((Read::Resume, "append must only get what was not loaded yet".into())),
                Err(e) => Err(Error::config(format!(
                    "append must know which rows are new: set `read` to a cursor column that only \
                     grows, or to `full` to add the whole table every time ({e})"
                ))),
            },
            None if table.is_ok() && self.sink.can(Feature::Replace).is_err() && !merge => {
                resume.map_err(|_| {
                    Error::config(
                        "no way to load this is always safe: replace and merge are not possible, \
                         and append needs a cursor. Set `read` and `write`",
                    )
                })?;
                Ok((Read::Resume, "the target can be neither replaced nor merged into".into()))
            }
            Some(WriteMode::Replace) if table.is_err() => Err(table.unwrap_err()),
            _ => match table {
                Ok(()) => {
                    let why = "without a cursor, only a full read is sure to miss nothing";
                    Ok((Read::Full, why.into()))
                }
                Err(e) => {
                    resume?;
                    Ok((Read::Resume, e.message))
                }
            },
        }
    }

    fn write(&self, s: &Stream, read: &Read, key: &[String]) -> Result<(WriteMode, String)> {
        if let Some(write) = s.write {
            return Ok((write, YOU.into()));
        }
        let merge = match key {
            [] => Err(Error::config("there is no key")),
            _ => self.sink.can(Feature::Merge),
        };
        match read {
            Read::Full => match (self.sink.can(Feature::Replace), merge) {
                (Ok(()), _) => Ok((WriteMode::Replace, "the whole table is read".into())),
                (Err(e), Ok(())) => {
                    let why = format!("{e}; rows deleted in the source stay in the target");
                    Ok((WriteMode::Merge, why))
                }
                (Err(a), Err(b)) => Err(Error::config(format!(
                    "a full read can be neither replaced ({a}) nor merged ({b}). Set `write: \
                     append` if the whole table should be added every time"
                ))),
            },
            Read::Cursor { .. } => match merge {
                Ok(()) => Ok((
                    WriteMode::Merge,
                    "rows that changed replace their old version, by key".into(),
                )),
                Err(e) => Err(Error::config(format!(
                    "cannot tell how to write: merge is not possible ({e}), and append would keep \
                     every old version of a row that changes. Set `write: append` if rows never \
                     change, or if you want that"
                ))),
            },
            // Whether deletes will come is only known once the read is open.
            Read::Resume => match merge.and_then(|()| self.sink.can(Feature::Deletes)) {
                Ok(()) => {
                    Ok((WriteMode::Merge, "changes are applied to the target, by key".into()))
                }
                Err(e) => Ok((WriteMode::Append, format!("everything new is added as it is: {e}"))),
            },
        }
    }

    /// Chunks only help where a failed load can continue after the last one.
    fn profile(
        &self,
        mut streams: Vec<StreamPlan>,
        profile: Profile,
        found: &[StreamInfo],
    ) -> Result<Unit> {
        let single = |why: String| Ok((false, why));
        let chunks = self.sink.can(Feature::Chunks);
        let decide = || match (&streams[0].read, profile) {
            (_, Profile::Small) => single(YOU.into()),
            (Read::Full, Profile::Large) => match self.divide(&streams) {
                Ok(()) => Ok((
                    true,
                    "you asked for it: a failure continues, but each part of the table is read \
                     at a different moment"
                        .into(),
                )),
                Err(e) => single(e.message),
            },
            (Read::Resume, Profile::Large) => chunks.map(|()| (true, YOU.into())),
            (Read::Resume, Profile::Auto) => match chunks {
                Ok(()) => {
                    Ok((true, "how much has changed is unknown, so commits are bounded".into()))
                }
                Err(e) => single(e.message),
            },
            (Read::Cursor { .. }, _) if streams.len() > 1 => {
                single("streams loaded together are read from one moment".into())
            }
            (Read::Cursor { .. }, Profile::Large) => chunks.map(|()| (true, YOU.into())),
            (Read::Full, Profile::Auto) => {
                single("a full read is one moment in time, so if it fails it starts again".into())
            }
            (Read::Cursor { .. }, Profile::Auto) => {
                let info = found.iter().find(|f| f.id == streams[0].source);
                let size = info.and_then(|f| {
                    f.est_bytes.or(f.est_rows.map(|rows| rows.saturating_mul(ROW_BYTES)))
                });
                match (size, chunks) {
                    (None, _) => single("the source does not say how large the table is".into()),
                    (Some(n), _) if n < self.tuning.large_bytes => {
                        single("the table is small enough for one commit".into())
                    }
                    (_, Ok(())) => {
                        Ok((true, "the table is large, so a failure need not start again".into()))
                    }
                    (_, Err(e)) => single(e.message),
                }
            }
        };
        let (mut large, mut why) = decide()?;
        if let (true, Read::Cursor { column }) = (large, &streams[0].read) {
            // Judged by type here; whether a first load can be divided shows once it runs.
            let ty = streams[0].schema.fields.iter().find(|f| f.name == *column).map(|f| &f.ty);
            use ColumnType::*;
            match ty {
                Some(Text | Decimal { .. } | NumericText) => {
                    large = false;
                    why = format!("values of cursor {column:?} cannot be divided evenly");
                }
                Some(Date | Timestamp { .. }) => {
                    why += "; the first load is one commit, as the oldest value is unknown";
                }
                _ => {}
            }
        }
        let chosen = if large { "several" } else { "one" };
        streams.iter_mut().for_each(|s| s.choices.push(choice("commits", chosen, &why)));
        let full = large && streams[0].read == Read::Full;
        let divide_by = full.then(|| streams[0].key[0].clone());
        let together = self.sink.can(Feature::CommitTogether).is_ok();
        let errors = streams.iter().enumerate().filter(|_| together).filter_map(|(of, s)| {
            let write = match s.write {
                WriteMode::Replace => WriteMode::Replace,
                // The same bad row may be read again.
                _ if self.sink.can(Feature::Merge).is_ok() => WriteMode::Merge,
                _ => WriteMode::Append,
            };
            Some(ErrorsTarget { of, target: s.errors.clone()?, write })
        });
        Ok(Unit { errors: errors.collect(), streams, large, divide_by })
    }

    /// Can a full read go in key order, with a commit after each part?
    fn divide(&self, streams: &[StreamPlan]) -> Result<()> {
        let [s] = streams else {
            return Err(Error::config("streams loaded together are read from one moment"));
        };
        self.source.can(Feature::Cursor)?;
        self.sink.can(Feature::Chunks)?;
        if s.write != WriteMode::Replace {
            return Err(Error::config("only a replace stays invisible until its last commit"));
        }
        if s.errors.is_some() && self.sink.can(Feature::CommitTogether).is_err() {
            let why = "bad rows are saved apart from the data here, which takes a single commit";
            return Err(Error::config(why));
        }
        let ty = |k: &String| s.schema.fields.iter().find(|f| f.name == *k).map(|f| &f.ty);
        match &s.key[..] {
            [key]
                if matches!(
                    ty(key),
                    Some(ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64)
                ) =>
            {
                Ok(())
            }
            _ => Err(Error::config("dividing a full read needs a key of one whole-number column")),
        }
    }
}

/// How to avoid that an append waits.
pub(crate) fn load_at_once(merge: bool) -> &'static str {
    if merge {
        "To load them at once, use a cursor whose values are unique, or `write: merge` with a key"
    } else {
        "To load them at once, use a cursor whose values are unique"
    }
}

fn describe(read: &Read) -> String {
    match read {
        Read::Full => "full".into(),
        Read::Cursor { column } => format!("cursor {column}"),
        Read::Resume => "resume".into(),
    }
}

pub(crate) fn describe_write(write: WriteMode) -> &'static str {
    match write {
        WriteMode::Append => "append",
        WriteMode::Replace => "replace",
        WriteMode::Merge => "merge",
    }
}

fn select(schema: &Schema, columns: Option<&[String]>) -> Result<Schema> {
    let Some(columns) = columns else { return Ok(schema.clone()) };
    let missing: Vec<_> =
        columns.iter().filter(|c| schema.fields.iter().all(|f| f.name != **c)).collect();
    if !missing.is_empty() {
        return Err(Error::config(format!("the source has no columns {missing:?}")));
    }
    if columns.is_empty() {
        return Err(Error::config("`columns` is empty"));
    }
    let fields = schema.fields.iter().filter(|f| columns.contains(&f.name)).cloned().collect();
    Ok(Schema { fields })
}

fn no_column(role: &str, column: &str, info: &StreamInfo, selected: bool) -> Error {
    if selected && info.schema.fields.iter().any(|f| f.name == column) {
        return Error::config(format!("{role} column {column:?} is missing from `columns`"));
    }
    let names: Vec<_> = info.schema.fields.iter().map(|f| f.name.as_str()).collect();
    Error::config(format!("{role} column {column:?} does not exist, only: {}", names.join(", ")))
}

fn orderable(f: &Field) -> Result<()> {
    use ColumnType::*;
    match f.ty {
        Int16 | Int32 | Int64 | Decimal { .. } | NumericText | Text | Date | Timestamp { .. } => {
            Ok(())
        }
        Float32 | Float64 => Err(Error::config(format!(
            "column {:?} cannot be a cursor: floating-point numbers are not exact",
            f.name
        ))),
        Bool | Binary | Time | Uuid | Json => Err(Error::config(format!(
            "column {:?} cannot be a cursor: {:?} values do not grow over time",
            f.name, f.ty
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use elver_config::{Endpoint, Options, Own};

    fn id(namespace: Option<&str>, name: &str) -> StreamId {
        StreamId { namespace: namespace.map(String::from), name: name.into() }
    }
    fn wanted(source: StreamId) -> Stream {
        Stream {
            target: source.clone(),
            renamed: false,
            source,
            read: None,
            write: None,
            key: None,
            columns: None,
            max_rejected: Limit::NONE,
            errors: None,
            own: Own::default(),
        }
    }
    fn pipeline(streams: Vec<Stream>) -> Pipeline {
        let end = || Endpoint { connector: "x".into(), settings: serde_json::Value::Null };
        let options = Options { parallelism: Some(8), ..Options::default() };
        Pipeline {
            name: "p".into(),
            source: end(),
            sink: end(),
            storage: Storage::default(),
            streams,
            options,
        }
    }
    fn side(limits: &[Feature]) -> ConnectorInfo {
        let caps = limits.iter().fold(Capabilities::default(), |c, f| c.limit(*f, "it is a test"));
        ConnectorInfo {
            name: "x".into(),
            version: String::new(),
            protocol: PROTOCOL,
            capabilities: caps,
        }
    }
    fn table(id: StreamId, key: &[&str]) -> StreamInfo {
        let fields = vec![
            Field::new("id", ColumnType::Int64, false),
            Field::new("at", ColumnType::Timestamp { utc: true }, true),
            Field::new("price", ColumnType::Float64, true),
        ];
        StreamInfo {
            id,
            schema: Schema { fields },
            primary_key: key.iter().map(|k| k.to_string()).collect(),
            est_rows: None,
            est_bytes: Some(1),
            filter: None,
            resume: Default::default(),
            loses: None,
        }
    }
    fn go(
        p: &Pipeline,
        source: &[Feature],
        sink: &[Feature],
        found: &[StreamInfo],
    ) -> Result<Plan, Vec<Failure>> {
        plan(p, &side(source), &side(sink), found, &Tuning::default())
    }
    /// Plans one table. `Err` holds the only problem.
    fn one(
        s: Stream,
        key: &[&str],
        source: &[Feature],
        sink: &[Feature],
    ) -> Result<(Read, WriteMode), String> {
        let found = [table(s.source.clone(), key)];
        match go(&pipeline(vec![s]), source, sink, &found) {
            Ok(mut plan) => {
                let s = plan.units.remove(0).streams.remove(0);
                assert!(s.choices.iter().all(|c| !c.why.is_empty()), "{:?}", s.choices);
                Ok((s.read, s.write))
            }
            Err(mut f) => {
                assert_eq!(f.len(), 1, "{f:?}");
                Err(f.remove(0).what)
            }
        }
    }

    #[test]
    fn defaults_are_safe_for_every_combination() {
        use Feature as F;
        use Read::{Full, Resume};
        use WriteMode::{Append, Merge, Replace};
        let id = &["id"][..];
        let at = || Read::Cursor { column: "at".into() };
        type Wish<'a> = (Option<Read>, Option<WriteMode>, &'a [&'a str]);
        type Case<'a> = (Wish<'a>, &'a [F], &'a [F], Result<(Read, WriteMode), &'a str>);
        let cases: &[Case] = &[
            ((None, None, id), &[], &[], Ok((Full, Replace))),
            ((None, None, &[]), &[], &[F::Merge], Ok((Full, Replace))),
            ((None, None, id), &[], &[F::Replace], Ok((Full, Merge))),
            ((None, None, &[]), &[], &[F::Replace], Ok((Resume, Append))),
            ((None, None, &[]), &[F::Resume], &[F::Replace], Err("always safe")),
            ((None, None, id), &[F::ReadTable], &[], Ok((Resume, Merge))),
            ((None, None, id), &[F::ReadTable], &[F::Deletes], Ok((Resume, Append))),
            ((None, None, id), &[F::ReadTable, F::Resume], &[], Err("cannot continue")),
            ((Some(Full), None, &[]), &[], &[F::Replace], Err("neither")),
            ((Some(at()), None, id), &[], &[], Ok((at(), Merge))),
            ((Some(at()), None, &[]), &[], &[], Err("cannot tell how to write")),
            ((Some(at()), None, id), &[], &[F::Merge], Err("it is a test")),
            ((Some(at()), Some(Append), &[]), &[], &[], Ok((at(), Append))),
            ((Some(at()), Some(Append), id), &[F::Cursor], &[], Err("by cursor: it is a test")),
            ((Some(at()), Some(Replace), id), &[], &[], Err("whole table")),
            ((None, Some(Append), id), &[], &[], Ok((Resume, Append))),
            ((None, Some(Append), id), &[F::Resume], &[], Err("which rows are new")),
            ((Some(Full), Some(Append), id), &[], &[], Ok((Full, Append))),
            ((None, Some(Merge), &[]), &[], &[], Err("needs a key")),
            ((None, Some(Merge), id), &[], &[F::Merge], Err("cannot merge: it is a test")),
            (
                (None, Some(Replace), id),
                &[F::ReadTable],
                &[],
                Err("read whole tables: it is a test"),
            ),
        ];
        for (n, ((read, write, key), source, sink, expect)) in cases.iter().enumerate() {
            let s = Stream { read: read.clone(), write: *write, ..wanted(self::id(None, "t")) };
            match (one(s, key, source, sink), expect) {
                (Ok(got), Ok(expect)) => assert_eq!(got, *expect, "case {n}"),
                (Err(got), Err(expect)) => assert!(got.contains(expect), "case {n}: {got}"),
                (got, _) => panic!("case {n}: {got:?}"),
            }
        }
    }

    #[test]
    fn an_append_that_may_wait_is_announced() {
        let said = |cursor: Option<&str>, write, key: &[&str], limits: &[Feature]| {
            let read = Some(cursor.map_or(Read::Full, |c| Read::Cursor { column: c.into() }));
            let s = Stream { read, write: Some(write), ..wanted(id(None, "t")) };
            let plan = go(&pipeline(vec![s]), &[], limits, &[table(id(None, "t"), key)]).unwrap();
            let mut choices = plan.units[0].streams[0].choices.iter();
            choices.find(|c| c.what == "newest").map(|c| c.why.clone())
        };
        use WriteMode::{Append, Merge, Replace};
        assert!(said(Some("at"), Append, &["id"], &[]).unwrap().contains("write: merge"));
        assert!(!said(Some("at"), Append, &[], &[Feature::Merge]).unwrap().contains("merge"));
        // One column of a key can repeat.
        assert!(said(Some("id"), Append, &["id", "at"], &[]).is_some());
        assert_eq!(said(Some("id"), Append, &["id"], &[]), None);
        assert_eq!(said(Some("at"), Merge, &["id"], &[]), None);
        assert_eq!(said(None, Append, &["id"], &[]), None);
        assert_eq!(said(None, Replace, &["id"], &[]), None);
    }

    #[test]
    fn columns_keys_and_cursors_are_checked() {
        let t = || wanted(id(None, "t"));
        let list = |names: &[&str]| Some(names.iter().map(|n| n.to_string()).collect::<Vec<_>>());
        let cursor = |c: &str| Some(Read::Cursor { column: c.into() });
        let merge = Some(WriteMode::Merge);
        for (s, expect) in [
            (Stream { columns: list(&["id", "nope"]), ..t() }, "no columns"),
            (Stream { key: list(&["nope"]), ..t() }, "does not exist"),
            (
                Stream { key: list(&["id"]), columns: list(&["at"]), ..t() },
                "missing from `columns`",
            ),
            (Stream { write: merge, columns: list(&["at"]), ..t() }, "leaves a part of it out"),
            (Stream { read: cursor("price"), ..t() }, "not exact"),
            (Stream { read: cursor("nope"), ..t() }, "does not exist"),
            (
                Stream { read: cursor("at"), key: list(&["id"]), columns: list(&["id"]), ..t() },
                "must include the cursor",
            ),
        ] {
            let got = one(s, &["id"], &[], &[]).unwrap_err();
            assert!(got.contains(expect), "{got}");
        }
        assert!(one(Stream { key: list(&["at"]), write: merge, ..t() }, &[], &[], &[]).is_ok());
    }

    #[test]
    fn stars_expand_and_named_streams_keep_their_settings() {
        let found =
            [("a", "x"), ("a", "y"), ("b", "x")].map(|(ns, n)| table(id(Some(ns), n), &["id"]));
        let names = |p: &Plan| p.units.iter().map(Unit::label).collect::<Vec<_>>();
        let named = Stream { max_rejected: Limit::Rows(5), ..wanted(id(Some("a"), "x")) };
        let p = go(&pipeline(vec![wanted(id(None, ALL)), named]), &[], &[], &found).unwrap();
        assert_eq!(names(&p), ["a.y", "b.x", "a.x"]);
        assert_eq!(p.units[2].streams[0].max_rejected, Limit::Rows(5));

        let moved = Stream { target: id(Some("raw"), ALL), ..wanted(id(Some("a"), ALL)) };
        let p = go(&pipeline(vec![moved.clone()]), &[], &[], &found).unwrap();
        assert_eq!(names(&p), ["raw.x", "raw.y"]);
        let both = pipeline(vec![wanted(id(None, ALL)), moved.clone()]);
        assert_eq!(names(&go(&both, &[], &[], &found).unwrap()), ["b.x", "raw.x", "raw.y"]);
        let clash = Stream { source: id(None, ALL), ..moved };
        let f = go(&pipeline(vec![clash]), &[], &[], &found).unwrap_err();
        assert!(f[0].what.contains(r#""a.x" and "b.x" would both"#), "{f:?}");
        let cased = Stream { target: id(Some("A"), "X"), ..wanted(id(Some("b"), "x")) };
        let f = go(&pipeline(vec![wanted(id(Some("a"), "x")), cased]), &[], &[], &found);
        assert_eq!(f.unwrap_err().len(), 1);
        assert!(go(&pipeline(vec![wanted(id(Some("c"), ALL))]), &[], &[], &found).is_err());
    }

    #[test]
    fn names_follow_what_the_destination_has() {
        let with = |namespace: Option<&str>, flat| Capabilities {
            default_namespace: namespace.map(String::from),
            flat,
            ..Capabilities::default()
        };
        let postgres = with(Some("public"), false);
        let (duckdb, sqlite) = (with(Some("main"), false), with(Some("main"), true));
        let found = [("public", "orders"), ("billing", "orders"), ("billing", "paid")]
            .map(|(namespace, name)| table(id(Some(namespace), name), &[]));
        let targets = |sink: &Capabilities, streams: &[Stream]| {
            let mut problems = vec![];
            let names = Names::new(&postgres, sink);
            let out = expand(streams, &found, &names, &mut problems);
            assert!(problems.is_empty(), "{problems:?}");
            out.iter().map(|(s, _)| label(&s.target)).collect::<Vec<_>>()
        };
        let all = [wanted(id(None, ALL))];
        let same = ["public.orders", "billing.orders", "billing.paid"];
        assert_eq!(targets(&postgres, &all), same);
        assert_eq!(targets(&with(None, false), &all), same);
        let mysql = Capabilities { default_in_settings: true, ..with(None, false) };
        assert_eq!(targets(&mysql, &all), ["orders", "billing.orders", "billing.paid"]);
        assert_eq!(targets(&duckdb, &all), ["main.orders", "billing.orders", "billing.paid"]);
        assert_eq!(targets(&sqlite, &all), ["orders", "billing_orders", "billing_paid"]);

        let (public, bare) = (wanted(id(Some("public"), "orders")), wanted(id(None, "paid")));
        let own =
            Stream { target: public.source.clone(), renamed: true, ..wanted(id(None, "paid")) };
        assert_eq!(targets(&sqlite, &[public.clone(), bare]), ["orders", "paid"]);
        assert_eq!(targets(&duckdb, &[public, own]), ["main.orders", "public.orders"]);
    }

    #[test]
    fn a_bare_name_finds_the_only_stream_of_that_name() {
        let found = [
            table(id(Some("main"), "orders"), &["id"]),
            table(id(Some("a"), "twice"), &["id"]),
            table(id(Some("b"), "twice"), &["id"]),
            table(id(None, "both"), &["id"]),
            table(id(Some("c"), "both"), &["id"]),
        ];
        let expand = |streams: &[Stream]| {
            let mut problems = vec![];
            let out = super::expand(streams, &found, &Names::default(), &mut problems);
            let out: Vec<_> =
                out.into_iter().map(|(s, i)| (label(&i.id), label(&s.target), s.write)).collect();
            (out, problems)
        };
        let (out, problems) = expand(&[wanted(id(None, "orders")), wanted(id(None, "both"))]);
        assert!(problems.is_empty(), "{problems:?}");
        let expected = [("main.orders", "orders"), ("both", "both")];
        assert_eq!(out, expected.map(|(s, t)| (s.into(), t.into(), None)));

        let (out, problems) = expand(&[wanted(id(None, "twice"))]);
        assert!(out.is_empty());
        assert_eq!(problems[0].next, "did you mean \"a.twice\" or \"b.twice\"?");
        let next = |id| expand(&[wanted(id)]).1.remove(0).next;
        assert_eq!(next(id(None, "ordrs")), "did you mean \"main.orders\"?");
        assert_eq!(next(id(Some("mian"), "orders")), "did you mean \"main.orders\"?");
        assert_eq!(next(id(Some("main"), "Ordres")), "did you mean \"main.orders\"?");
        let next = next(id(None, "customers"));
        assert!(next.starts_with("choose one that it has: \"main.orders\", "), "{next}");

        // Its own settings win over those of a star, which must not load it a second time.
        let own = Stream { write: Some(WriteMode::Append), ..wanted(id(None, "orders")) };
        let (out, _) = expand(&[wanted(id(None, ALL)), own]);
        let orders: Vec<_> = out.iter().filter(|o| o.0 == "main.orders").collect();
        assert_eq!(orders, [&("main.orders".into(), "orders".into(), Some(WriteMode::Append))]);
    }

    #[test]
    fn all_problems_are_collected() {
        let found = [table(id(None, "t"), &[]), table(id(None, "Users"), &[])];
        let merge = Stream { write: Some(WriteMode::Merge), ..wanted(id(None, "t")) };
        let mut p = pipeline(vec![merge, wanted(id(None, "users")), wanted(id(None, "gone"))]);
        assert_eq!(go(&p, &[], &[], &found).unwrap_err().len(), 3);
        let f = go(&p, &[], &[], &found).unwrap_err();
        assert!(f.iter().any(|f| f.next.contains("did you mean \"Users\"")), "{f:?}");

        p.streams = vec![wanted(id(None, "t")), wanted(id(None, "Users"))];
        p.options.together = true;
        let limits = [Feature::ReadTogether, Feature::CommitTogether];
        assert_eq!(go(&p, &limits, &limits, &found).unwrap_err().len(), 2);
        assert_eq!(go(&p, &[], &[], &found).unwrap().units.len(), 1);
        p.streams[0].read = Some(Read::Resume);
        let plan = go(&p, &[], &[], &found).unwrap();
        assert!(plan.units[0].streams.iter().all(|s| s.read == Read::Resume));
        p.streams[1].read = Some(Read::Full);
        assert!(go(&p, &[], &[], &found).unwrap_err()[0].what.contains("mix"));
    }

    #[test]
    fn what_values_lose_is_said_before_the_load() {
        let mut info = table(id(None, "t"), &["id"]);
        info.loses = Some("a digit".into());
        let plan = go(&pipeline(vec![wanted(id(None, "t"))]), &[], &[], &[info]).unwrap();
        let choices = &plan.units[0].streams[0].choices;
        assert!(choices.iter().any(|c| c.what == "values" && c.why == "a digit"));
    }

    #[test]
    fn what_a_connector_wants_known_is_said_before_the_load() {
        let mut source = side(&[]);
        source.capabilities.notice = Some("new".into());
        let found = [table(id(None, "t"), &["id"])];
        let p = pipeline(vec![wanted(id(None, "t"))]);
        let plan = plan(&p, &source, &side(&[]), &found, &Tuning::default()).unwrap();
        let said = plan.units[0].streams[0].choices.iter().filter(|c| c.what == "connector");
        assert_eq!(said.map(|c| &*c.why).collect::<Vec<_>>(), ["new"]);
    }

    #[test]
    fn what_resuming_lacks_is_said_before_the_load() {
        let mut info = table(id(None, "t"), &["id"]);
        info.resume.note = Some("kept for a day".into());
        let mut p = pipeline(vec![wanted(id(None, "t"))]);
        let shown = |p: &Pipeline, info: &StreamInfo| {
            let plan = go(p, &[], &[], std::slice::from_ref(info))?;
            let choices = plan.units[0].streams[0].choices.iter();
            Ok(choices.filter(|c| c.what == "changes").map(|c| c.why.clone()).collect::<Vec<_>>())
        };
        assert!(shown(&p, &info).unwrap().is_empty());
        p.streams[0].read = Some(Read::Resume);
        assert_eq!(shown(&p, &info).unwrap(), ["kept for a day"]);
        info.resume.refused = Some("no log".into());
        let failed: Result<_, Vec<Failure>> = shown(&p, &info);
        assert_eq!(failed.unwrap_err()[0].what, "no log");
        assert_eq!(refusals(&p, std::slice::from_ref(&info))[0].what, "no log");
        p.streams[0].read = None;
        shown(&p, &info).unwrap();
        assert!(refusals(&p, &[info]).is_empty());
    }

    #[test]
    fn chunks_are_used_where_a_load_can_continue() {
        let large = |read, profile, bytes, limits: &[Feature]| {
            let mut p = pipeline(vec![Stream { read: Some(read), ..wanted(id(None, "t")) }]);
            p.options.profile = profile;
            let found = [StreamInfo { est_bytes: bytes, ..table(id(None, "t"), &["id"]) }];
            go(&p, &[], limits, &found).map(|p| p.units[0].large).map_err(|f| f[0].what.clone())
        };
        let at = |c: &str| Read::Cursor { column: c.into() };
        let big = Some(20_000_000_000);
        assert_eq!(large(at("id"), Profile::Auto, big, &[]), Ok(true));
        assert_eq!(large(at("id"), Profile::Auto, Some(5), &[]), Ok(false));
        assert_eq!(large(at("id"), Profile::Auto, None, &[]), Ok(false));
        assert_eq!(large(at("id"), Profile::Auto, big, &[Feature::Chunks]), Ok(false));
        assert_eq!(large(at("id"), Profile::Small, big, &[]), Ok(false));
        assert_eq!(large(Read::Full, Profile::Auto, big, &[]), Ok(false));
        assert_eq!(large(Read::Full, Profile::Large, big, &[]), Ok(true));
        assert_eq!(large(Read::Full, Profile::Large, big, &[Feature::Chunks]), Ok(false));
        assert_eq!(large(Read::Resume, Profile::Auto, None, &[]), Ok(true));
        let e = large(Read::Resume, Profile::Large, None, &[Feature::Chunks]).unwrap_err();
        assert!(e.contains("in chunks: it is a test"), "{e}");
    }

    #[test]
    fn lanes_respect_everyone() {
        let mut p = pipeline(vec![wanted(id(None, "t"))]);
        let (mut a, mut b) = (side(&[]), side(&[]));
        let found = [table(id(None, "t"), &[])];
        let mut lanes = |readers, writers, wish| {
            a.capabilities.max_readers = readers;
            b.capabilities.max_writers = writers;
            p.options.parallelism = Some(wish);
            plan(&p, &a, &b, &found, &Tuning::default()).unwrap().lanes
        };
        assert_eq!(lanes(None, None, 8), 8);
        assert_eq!(lanes(Some(3), None, 8), 3);
        assert_eq!(lanes(Some(3), Some(1), 8), 1);
        assert_eq!(lanes(None, None, 0), 1);
    }
}
