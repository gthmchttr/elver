//! Reading. Everything is fetched when a view is opened, so all rows are from one time, a broken
//! answer is known before anything is loaded, and the lanes read from a file.

use crate::api::{Api, From, Stream};
use crate::client::Client;
use crate::pages::{Block, Fetch, Got, Place, Spool};
use crate::parts::{parts, work, Job, Part, Work};
use chrono::Utc;
use elver_files::json::parse::{usual, Issue, Parser};
use elver_files::json::{Doc, Seen};
use elver_files::keys::Keys;
use elver_files::source::Guess;
use elver_files::value::{Reader, REQUIRED};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::{
    ColumnType, Field, OpenSpec, Partition, ReadEnd, ReadMode, ReadSpec, Resume, Schema, StreamId,
    StreamInfo, StreamPlan,
};
use elver_sdk::reject::{Raw, Reject};
use elver_sdk::{Cancel, Error, ErrorClass, LaneWriter, Result, Snapshot, Source};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;

/// An API as a source.
pub struct Web {
    api: Api,
    /// By address, as streams can have their own.
    clients: BTreeMap<String, Client>,
}

enum Origin {
    Row(Place),
    Each(String),
    Now,
}

struct Column {
    name: String,
    origin: Origin,
    reader: Reader,
}

/// What an open view has of a stream.
struct Table {
    name: String,
    columns: Vec<Column>,
    key: Vec<String>,
    parts: Vec<Part>,
    /// The keys of a row that columns are made from.
    keys: Vec<String>,
    blocks: Vec<Block>,
}

struct View {
    tables: Vec<Table>,
    spool: Spool,
    now: String,
    end: ReadEnd,
}

/// A path as a key of the row and the way on from there.
fn place(path: &str, keys: &mut Vec<String>) -> Place {
    let mut names = path.split('.').map(String::from);
    let first = names.next().unwrap_or_default();
    let key = keys.iter().position(|k| *k == first).unwrap_or_else(|| {
        keys.push(first);
        keys.len() - 1
    });
    Place { key, rest: names.collect() }
}

fn declared(stream: &Stream, keys: &mut Vec<String>) -> Vec<Column> {
    let key = stream.key.columns();
    let column = |c: &crate::api::Column| Column {
        name: c.name.clone(),
        origin: match &c.from {
            From::Row(path) => Origin::Row(place(path, keys)),
            From::Each(name) => Origin::Each(name.clone()),
            From::Now => Origin::Now,
        },
        reader: Reader { ty: c.ty.clone(), strict: false, nullable: !key.contains(&c.name) },
    };
    stream.columns.iter().map(column).collect()
}

/// Columns from the rows, and one for each `each` that they do not have themselves.
fn guessed(name: &str, stream: &Stream, keys: &[String], seen: &[Seen]) -> Result<Vec<Column>> {
    let key = stream.key.columns();
    let column = |name: &String, origin, ty, strict| Column {
        name: name.clone(),
        origin,
        reader: Reader { ty, strict, nullable: !key.contains(name) },
    };
    let each = stream.each.keys().filter(|n| !keys.contains(n));
    let each = each.map(|n| column(n, Origin::Each(n.clone()), ColumnType::Text, false));
    let ignored = |n: &String| stream.ignore.contains(n);
    let rows = keys.iter().zip(seen).enumerate().filter(|(_, (n, _))| !ignored(n)).map(
        |(key, (n, seen))| column(n, Origin::Row(Place { key, rest: vec![] }), seen.ty(), true),
    );
    let columns: Vec<_> = each.chain(rows).collect();
    if seen.is_empty() {
        let why = format!("stream {name:?} has no rows, so its columns are not known; set columns");
        return Err(Error::new(ErrorClass::Schema, why));
    }
    if let Some(key) = key.iter().find(|k| !columns.iter().any(|c| c.name == **k)) {
        return Err(Error::config(format!("stream {name:?}: no row has the key {key:?}")));
    }
    Ok(columns)
}

fn schema<'a>(columns: impl IntoIterator<Item = &'a Column>) -> Schema {
    let field = |c: &Column| Field::new(&c.name, c.reader.ty.clone(), c.reader.nullable);
    Schema { fields: columns.into_iter().map(field).collect() }
}

fn today() -> i32 {
    (Utc::now().timestamp() / 86_400) as i32
}

/// What a read asks for.
struct Ask<'a> {
    name: &'a str,
    mode: &'a ReadMode,
    position: Map<String, Value>,
    repeats: bool,
    /// Only the first page of the first request.
    first: bool,
}

impl Web {
    pub fn new(api: Api) -> Result<Self> {
        let mut clients = BTreeMap::new();
        for stream in api.streams.values() {
            let url = stream.url.as_ref().unwrap_or(&api.url);
            if !clients.contains_key(url) {
                clients.insert(url.clone(), Client::new(&api, url)?);
            }
        }
        Ok(Self { api, clients })
    }

    fn stream(&self, id: &StreamId) -> Result<&Stream> {
        let stream = self.api.streams.get(&id.name).filter(|_| id.namespace.is_none());
        stream.ok_or_else(|| {
            let all: Vec<_> = self.api.streams.keys().map(String::as_str).collect();
            Error::config(format!("there is no stream {:?}, only {}", id.name, all.join(", ")))
        })
    }

    /// Sends the requests of a stream, several at a time.
    fn fetch(&self, ask: Ask, spool: &Spool, cancel: &Cancel) -> Result<(Table, Work)> {
        let stream = &self.api.streams[ask.name];
        let parts = parts(stream);
        let mut work = work(stream, &parts, ask.mode, ask.position, ask.repeats, today())?;
        if ask.first {
            work.jobs.truncate(1);
        }
        let mut keys = vec![];
        let columns = declared(stream, &mut keys);
        let field = stream.days.as_ref().map(|d| &d.field);
        let field = field.or(stream.since.as_ref().map(|s| &s.field));
        let field = field.map(|f| place(f, &mut keys));
        let url = stream.url.as_ref().unwrap_or(&self.api.url);
        let resumed = matches!(ask.mode, ReadMode::Resume { .. });
        let fetch = Fetch {
            client: &self.clients[url],
            stream,
            parts: &parts,
            keys: &keys,
            field: field.as_ref(),
            spool,
            repeats: ask.repeats,
            mark: stream.since.is_some() && resumed,
            first: ask.first,
            cancel,
        };
        let got = all(&fetch, &work.jobs, self.api.at_once).map_err(|(job, e)| {
            let part = &parts[job].name;
            let part = if part == "all" { String::new() } else { format!(", {part}") };
            e.context(format!("stream {:?}{part}", ask.name))
        })?;
        let mut blocks = vec![];
        let mut names = Keys::growing(usual);
        keys.iter().for_each(|k| _ = names.add(k));
        let mut seen: Vec<Seen> = vec![];
        let mut more = false;
        for (job, got) in work.jobs.iter().zip(got) {
            for (i, name) in got.keys.names().iter().enumerate() {
                let at = names.add(name);
                if let Some(new) = got.seen.get(i) {
                    seen.resize_with(seen.len().max(at + 1), Seen::default);
                    seen[at].join(new);
                }
            }
            more |= got.more;
            if let Some(last) = got.last {
                work.position.insert(parts[job.part].name.clone(), last.text.into());
            }
            blocks.extend(got.blocks);
        }
        if more && !ask.first {
            eprintln!(
                "{}: the API has more pages, and only the first is loaded: set pages, such as \
                 pages: header",
                ask.name
            );
        }
        let columns = if stream.columns.is_empty() {
            keys = names.names().to_vec();
            guessed(ask.name, stream, &keys, &seen)?
        } else {
            let new = names.names()[keys.len()..].iter();
            let new: Vec<_> = new.filter(|n| !stream.ignore.contains(n)).collect();
            if !new.is_empty() && !ask.first {
                eprintln!("{}: the API sends fields that are not loaded: {new:?}", ask.name);
            }
            columns
        };
        let (name, key) = (ask.name.to_owned(), stream.key.columns());
        Ok((Table { name, columns, key, parts, keys, blocks }, work))
    }

    fn look(&self, name: &str, cancel: &Cancel) -> Result<Table> {
        let (mode, position) = (&ReadMode::Table, Map::new());
        let ask = Ask { name, mode, position, repeats: false, first: true };
        Ok(self.fetch(ask, &Spool::new()?, cancel)?.0)
    }
}

/// Runs the jobs. The results are in their order. An error comes with its part.
fn all(fetch: &Fetch, jobs: &[Job], at_once: usize) -> Result<Vec<Got>, (usize, Error)> {
    let next = AtomicUsize::new(0);
    let done: Vec<Mutex<Option<Got>>> = jobs.iter().map(|_| Mutex::new(None)).collect();
    let failed = Mutex::new(None);
    std::thread::scope(|s| {
        for _ in 0..at_once.min(jobs.len()) {
            s.spawn(|| {
                while let Some(i) = Some(next.fetch_add(1, Relaxed)).filter(|i| *i < jobs.len()) {
                    match fetch.job(&jobs[i]) {
                        Ok(got) => *done[i].lock().unwrap() = Some(got),
                        Err(e) => {
                            next.store(jobs.len(), Relaxed);
                            failed.lock().unwrap().get_or_insert((jobs[i].part, e));
                        }
                    }
                }
            });
        }
    });
    match failed.into_inner().unwrap() {
        Some(e) => Err(e),
        None => Ok(done.into_iter().filter_map(|d| d.into_inner().unwrap()).collect()),
    }
}

impl Source for Web {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        // One stream for each server.
        let mut asked = vec![];
        for (name, stream) in &self.api.streams {
            if !asked.contains(&&stream.url) {
                asked.push(&stream.url);
                self.look(name, cancel)?;
            }
        }
        Ok(())
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let info = |(name, stream): (&String, &Stream)| {
            let columns = match stream.columns.is_empty() {
                true => self.look(name, cancel)?.columns,
                false => declared(stream, &mut vec![]),
            };
            Ok(StreamInfo {
                id: StreamId { namespace: None, name: name.clone() },
                schema: schema(&columns),
                primary_key: stream.key.columns(),
                est_rows: None,
                est_bytes: None,
                filter: None,
                resume: Resume { refused: stream.full_only(), note: None },
                loses: None,
            })
        };
        self.api.streams.iter().map(info).collect()
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let resumed = matches!(spec.mode, ReadMode::Resume { .. });
        let old = match &spec.mode {
            ReadMode::Resume { position: Some(position), .. } => {
                let position = position.as_object().cloned();
                position.ok_or_else(|| Error::fatal("not a position of this connector"))?
            }
            _ => Map::new(),
        };
        let spool = Spool::new()?;
        let now = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let (mut tables, mut position, mut more) = (vec![], old.clone(), false);
        for open in &spec.streams {
            let (name, stream) = (&open.stream.name, self.stream(&open.stream)?);
            if let Some(why) = stream.full_only().filter(|_| resumed) {
                return Err(Error::config(format!("stream {name:?} cannot be resumed: {why}")));
            }
            let before = old.get(name).and_then(Value::as_object).cloned().unwrap_or_default();
            let repeats = open.repeats;
            let ask = Ask { name, mode: &spec.mode, position: before, repeats, first: false };
            let (table, work) = self.fetch(ask, &spool, cancel)?;
            position.insert(name.clone(), Value::Object(work.position));
            more |= work.more;
            tables.push(table);
        }
        let end = ReadEnd { position: resumed.then_some(Value::Object(position)), more };
        Ok(Box::new(View { tables, spool, now, end }))
    }
}

impl Table {
    fn chosen(&self, columns: Option<&[String]>) -> Result<Vec<&Column>> {
        let Some(names) = columns else { return Ok(self.columns.iter().collect()) };
        let find = |n: &String| {
            self.columns.iter().find(|c| c.name == *n).ok_or_else(|| {
                let why = format!("stream {:?} has no column {n:?}", self.name);
                Error::new(ErrorClass::Schema, why)
            })
        };
        names.iter().map(find).collect()
    }

    /// Blocks for each lane, about as many bytes in each.
    fn lanes(&self, target: u32) -> Vec<Range<usize>> {
        let all: usize = self.blocks.iter().map(|b| b.length).sum();
        let fair = all.div_ceil(target.max(1) as usize).max(1);
        let (mut lanes, mut start, mut bytes) = (vec![], 0, 0);
        for (i, block) in self.blocks.iter().enumerate() {
            bytes += block.length;
            if bytes >= fair {
                lanes.push(start..i + 1);
                (start, bytes) = (i + 1, 0);
            }
        }
        if start < self.blocks.len() {
            lanes.push(start..self.blocks.len());
        }
        lanes
    }
}

impl Snapshot for View {
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let table = &self.tables[stream];
        let columns = table.chosen(spec.columns.as_deref())?;
        let lanes = (0..).zip(table.lanes(spec.target_partitions));
        let partition = |(index, blocks): (u32, Range<usize>)| Partition {
            index,
            descriptor: json!([blocks.start, blocks.end, spec.columns]),
        };
        Ok(StreamPlan {
            schema: schema(columns),
            changes: false,
            key: table.key.clone(),
            partitions: lanes.map(partition).collect(),
        })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        _: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let table = &self.tables[stream];
        let wrong = |_| Error::fatal("not a partition of this connector");
        let (from, to, names): (usize, usize, Option<Vec<String>>) =
            serde_json::from_value(partition.descriptor.clone()).map_err(wrong)?;
        let columns = table.chosen(names.as_deref())?;
        let mut keys = Keys::new(usual);
        table.keys.iter().for_each(|k| _ = keys.add(k));
        let mut number: u64 = table.blocks[..from].iter().map(|b| b.rows).sum();
        let (mut values, mut scratch) = (vec![], vec![]);
        let mut built = out.rows();
        for block in &table.blocks[from..to] {
            cancel.check()?;
            let bytes = self.spool.read(block)?;
            let doc = Doc { buf: &bytes, text: std::str::from_utf8(&bytes).ok() };
            let each = &table.parts[block.part].values;
            let mut p = Parser { buf: &bytes, pos: 0 };
            for _ in 0..block.rows {
                number += 1;
                let start = p.pos;
                let issue = p.record(&mut keys, &mut values);
                let issue = issue.map_err(|_| Error::fatal("a row in the temporary file broke"))?;
                let raw = start..p.pos;
                p.space();
                let mut bad = match issue {
                    Some(Issue::NotAnObject) => Some((None, "not an object".to_owned())),
                    Some(Issue::Twice(key)) => {
                        Some((None, format!("the key {key:?} is there twice")))
                    }
                    _ => None,
                };
                for (column, builder) in columns.iter().zip(built.columns()) {
                    if bad.is_some() {
                        break;
                    }
                    let reader = &column.reader;
                    let done = match &column.origin {
                        Origin::Row(place) => match place.find(&bytes, &values) {
                            Some(v) => doc.read(&v, reader, &mut scratch, builder),
                            None => reader.null(builder),
                        },
                        Origin::Each(n) => reader.read(each[n].as_bytes(), &mut scratch, builder),
                        Origin::Now => reader.read(self.now.as_bytes(), &mut scratch, builder),
                    };
                    bad = done.err().map(|why| (Some(&column.name), why.to_owned()));
                }
                if bad.is_none() {
                    bad = built.missing().map(|c| (Some(&columns[c].name), REQUIRED.to_owned()));
                }
                let Some((column, why)) = bad else {
                    built.end_row()?;
                    continue;
                };
                let mut reject = Reject::new(why).of(&table.name).at("row", number);
                if let Some(column) = column {
                    reject = reject.column(column);
                }
                if built.keeps_rejected() {
                    let bytes = bytes[raw].into();
                    reject = reject.raw(Raw { format: "json", bytes, header: None });
                }
                built.reject_row(reject)?;
            }
        }
        built.finish()
    }

    fn finish(&self) -> Result<ReadEnd> {
        Ok(self.end.clone())
    }
}
