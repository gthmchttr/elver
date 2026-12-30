//! What a topic is as a table: its columns, and how a message becomes a row.

use crate::client::Reader as Topics;
use crate::pump::Range;
use crate::registry::{Language, Registry, Written, NANOSECONDS};
use elver_avro::convert::Cell;
use elver_avro::decode::{Node, Stop, Types};
use elver_files::json::parse::{usual, Broken, Issue, Kind, Parser, Value};
use elver_files::json::{Doc, Seen};
use elver_files::keys::Keys;
use elver_files::settings::{self, PerStream};
use elver_files::source::Guess;
use elver_files::value::Reader;
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::{ColumnType, Field, Schema};
use elver_sdk::reject::Raw;
use elver_sdk::rows::{Column, Rows};
use elver_sdk::{Cancel, Error, ErrorClass, Reject, Result};
use rdkafka::message::{BorrowedMessage, Headers, Message};
use serde_json::Value as Json;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Messages as they are.
    Raw,
    Json,
    /// With the number of a schema in front.
    JsonSchema,
    Avro,
}

pub struct Options {
    pub format: Format,
    pub changes: bool,
    types: PerStream<ColumnType>,
    key: PerStream<()>,
    sample: u64,
    registry: Option<Registry>,
}

impl Options {
    pub fn new(config: &Json) -> Result<Self> {
        let format =
            match config["value"].as_str() {
                Some("json") => Format::Json,
                Some("json_schema") => Format::JsonSchema,
                Some("avro") => Format::Avro,
                Some("protobuf") => return Err(Error::config(
                    "value: protobuf cannot be read: what its bytes mean is in a schema that has \
                     to be compiled. Use value: raw, which loads the bytes as they are",
                )),
                _ => Format::Raw,
            };
        let changes = config["changes"].as_bool().unwrap_or(false);
        let registry = Registry::new(config)?;
        let schemas = matches!(format, Format::JsonSchema | Format::Avro);
        let types = config.get("types").filter(|v| !v.is_null());
        if changes && format == Format::Raw {
            let why = "changes: true needs the columns of a row; set value to what the values are \
                       written in, such as json";
            return Err(Error::config(why));
        }
        if schemas && registry.is_none() {
            return Err(Error::config("this value needs registry, the address of the schemas"));
        }
        if !schemas && registry.is_some() {
            return Err(Error::config("a registry needs value: avro or value: json_schema"));
        }
        if schemas && types.is_some() {
            let why = "types cannot be set with a registry, whose schemas say the types";
            return Err(Error::config(why));
        }
        let key = config.get("key").filter(|v| !v.is_null());
        Ok(Self {
            format,
            changes,
            types: types.map(settings::types).transpose()?.unwrap_or_default(),
            key: key.map(settings::key).transpose()?.unwrap_or_default(),
            sample: match config["sample_rows"].as_u64() {
                Some(0) => u64::MAX,
                n => n.unwrap_or(10_000),
            },
            registry,
        })
    }
}

/// A topic, looked at.
pub struct Table {
    pub topic: String,
    pub schema: Schema,
    /// Names of columns that identify a row.
    pub key: Vec<String>,
    /// The columns were worked out from rows, and may look different next time.
    pub guessed: bool,
    readers: Vec<Reader>,
}

/// The columns of a raw message.
fn raw_fields(types: &[(String, ColumnType)]) -> Result<Vec<Field>> {
    use ColumnType::*;
    let mut fields = vec![
        Field::new("key", Binary, true),
        Field::new("value", Binary, true),
        Field::new("headers", Json, true),
        Field::new("partition", Int32, false),
        Field::new("offset", Int64, false),
        Field::new("timestamp", Timestamp { utc: true }, true),
    ];
    for (name, ty) in types {
        let field = fields[..2].iter_mut().find(|f| f.name == *name);
        match (field, ty) {
            (Some(field), Binary | Text | Json) => field.ty = ty.clone(),
            _ => {
                let why =
                    "with value: raw, types can only make key and value text, json or binary; \
                           for columns of a value set value: json";
                return Err(Error::config(why));
            }
        }
    }
    Ok(fields)
}

/// The first and the last rows of each partition: new fields appear at the end.
fn sample(ranges: &[Range], rows: u64) -> Vec<Range> {
    let share = i64::try_from(rows / ranges.len().max(1) as u64).unwrap_or(i64::MAX).max(2);
    let mut out = vec![];
    for r in ranges {
        if r.end - r.start <= share {
            out.push(*r);
        } else {
            out.push(Range { end: r.start + share / 2, ..*r });
            out.push(Range { start: r.end - share / 2, ..*r });
        }
    }
    out
}

/// What the rows that were looked at have in them.
#[derive(Default)]
struct Found {
    fields: Vec<(String, Seen)>,
    keys: Vec<(String, Seen)>,
    /// There are keys that are not objects.
    plain_keys: bool,
    rows: u64,
    good: u64,
    wrong: Option<String>,
}

/// What was found in each topic when it had these rows, as a run that follows asks again and again.
type Looked = Mutex<BTreeMap<String, (String, Vec<Range>, Arc<Found>)>>;

/// A topic as it is now.
pub struct Now<'a> {
    pub name: &'a str,
    /// Another one if it was deleted and created again. Some servers do not say.
    pub id: Option<&'a str>,
    pub ranges: &'a [Range],
}

impl Options {
    fn looked(
        &self,
        topics: &Topics,
        topic: &Now,
        rows: u64,
        cancel: &Cancel,
    ) -> Result<Arc<Found>> {
        let find = || self.found(topics, topic.name, topic.ranges, rows, cancel).map(Arc::new);
        let Some(id) = topic.id else { return find() };
        static LOOKED: Looked = Mutex::new(BTreeMap::new());
        let known = || LOOKED.lock().unwrap_or_else(PoisonError::into_inner);
        let same = |(i, ranges, _): &&(String, Vec<Range>, _)| i == id && ranges == topic.ranges;
        if let Some((.., found)) = known().get(topic.name).filter(same) {
            return Ok(found.clone());
        }
        let found = find()?;
        known().insert(topic.name.into(), (id.into(), topic.ranges.into(), found.clone()));
        Ok(found)
    }

    fn found(
        &self,
        topics: &Topics,
        topic: &str,
        ranges: &[Range],
        rows: u64,
        cancel: &Cancel,
    ) -> Result<Found> {
        let mut out = Found::default();
        let (mut keys, mut key_names) = (Keys::growing(usual), Keys::growing(usual));
        let (mut seen, mut key_seen): (Vec<Seen>, Vec<Seen>) = (vec![], vec![]);
        let (mut values, mut scratch, mut key) = (vec![], vec![], vec![]);
        let all = sample(ranges, rows);
        // A partition may be in it twice, but can be read only once at a time.
        let (first, second): (Vec<_>, Vec<_>) =
            (0..all.len()).partition(|i| *i == 0 || all[*i].partition != all[i - 1].partition);
        for part in [first, second] {
            let part: Vec<_> = part.into_iter().map(|i| all[i]).collect();
            topics.pump(topic, &part, cancel, |m| {
                out.rows += 1;
                let at = || format!("partition {}, offset {}", m.partition(), m.offset());
                if let Some(bytes) = m.key().filter(|_| self.changes) {
                    key.clear();
                    if let Err(why) = self.key_text(bytes, &mut key, cancel)? {
                        out.wrong.get_or_insert_with(|| format!("{}: {why}", at()));
                    } else if key.first() == Some(&b'{') {
                        if record(&key, &mut key_names, &mut values).is_ok() {
                            note(&key, &values, &mut key_seen, &mut scratch);
                        }
                    } else {
                        out.plain_keys = true;
                    }
                }
                if self.format != Format::Json {
                    out.good += 1;
                } else if let Some(bytes) = m.payload() {
                    match record(bytes, &mut keys, &mut values) {
                        Ok(()) => {
                            out.good += 1;
                            note(bytes, &values, &mut seen, &mut scratch);
                        }
                        Err(why) => {
                            out.wrong.get_or_insert_with(|| format!("{}: {why}", at()));
                        }
                    }
                }
                Ok(())
            })?;
        }
        let named = |keys: &Keys, seen: Vec<Seen>| keys.names().iter().cloned().zip(seen).collect();
        (out.fields, out.keys) = (named(&keys, seen), named(&key_names, key_seen));
        Ok(out)
    }

    /// Settings are for `stream`. `before` is what an earlier read has worked out. It holds as long as it can, so that the
    /// types of the columns do not change with the rows that happen to be looked at.
    pub fn table(
        &self,
        topics: &Topics,
        stream: &str,
        now: &Now,
        before: Option<&Before>,
        cancel: &Cancel,
    ) -> Result<Table> {
        let topic = now.name;
        let types: Vec<_> = self.types.of(stream).cloned().collect();
        let own_key: Vec<String> = self.key.of(stream).map(|(name, ())| name.clone()).collect();
        if self.format == Format::Raw {
            let key = ["partition", "offset"].map(String::from).to_vec();
            let fields = raw_fields(&types)?;
            return Table::new(topic, fields, vec![], key, false);
        }
        let mut fields = match (&self.registry, self.format) {
            (Some(r), Format::Avro) => r.columns(topic, Language::Avro, cancel)?,
            (Some(r), Format::JsonSchema) => r.columns(topic, Language::Json, cancel)?,
            _ => vec![],
        };
        let json = self.format == Format::Json;
        let known = |key: &String, fields: &[Field]| {
            fields.iter().any(|f| f.name == *key) || types.iter().any(|(name, _)| name == key)
        };
        let keys_known = !own_key.is_empty() && own_key.iter().all(|k| known(k, &fields));
        let mut found = Arc::<Found>::default();
        if json || (self.changes && !keys_known) {
            // Keys all look the same, unlike values.
            let rows = if json { self.sample } else { 100 };
            found = self.looked(topics, now, rows, cancel)?;
        }
        let nothing = found.good == 0 && fields.is_empty() && types.is_empty();
        if let Some(before) = before.filter(|_| found.rows == 0 && !keys_known) {
            return Table::new(topic, before.fields.clone(), vec![], before.key.clone(), true);
        }
        if nothing {
            return Err(Error::config(match &found.wrong {
                Some(why) => format!(
                    "topic {topic:?}, {why}. Set value to what the values are written in; raw \
                     loads them as they are"
                ),
                None => format!(
                    "topic {topic:?} has no rows to work out the columns from; set types, like \
                     {{id: bigint}}"
                ),
            }));
        }
        let mut guessed: Vec<String> = vec![];
        for (name, seen) in &found.fields {
            guessed.push(name.clone());
            fields.push(Field::new(name.clone(), seen.ty(), true));
        }
        let guessed_key = self.changes && own_key.is_empty();
        let mut key = own_key;
        if self.changes {
            if key.is_empty() {
                key = found.keys.iter().map(|(name, _)| name.clone()).collect();
            }
            if key.is_empty() {
                return Err(Error::config(if found.plain_keys {
                    format!("the keys of topic {topic:?} have no names; set key to one")
                } else {
                    format!("topic {topic:?} has no keys, which changes: true needs")
                }));
            }
            for (name, seen) in &found.keys {
                if key.contains(name) && !fields.iter().any(|f| f.name == *name) {
                    fields.insert(0, Field::new(name.clone(), seen.ty(), false));
                }
            }
        }
        for field in before.iter().filter(|_| json).flat_map(|b| &b.fields) {
            match fields.iter_mut().find(|f| f.name == field.name) {
                Some(now) => now.ty = wider(&field.ty, &now.ty),
                None => {
                    guessed.push(field.name.clone());
                    fields.push(field.clone());
                }
            }
        }
        for (name, ty) in types {
            guessed.retain(|g| *g != name);
            match fields.iter_mut().find(|f| f.name == name) {
                Some(field) => field.ty = ty,
                None => fields.push(Field::new(name, ty, true)),
            }
        }
        for name in key.iter().filter(|_| self.changes) {
            // The key alone says nothing about its type.
            if !fields.iter().any(|f| f.name == *name) {
                fields.insert(0, Field::new(name.clone(), ColumnType::Text, false));
            }
        }
        for field in &mut fields {
            field.nullable = !(self.changes && key.contains(&field.name));
            if !field.nullable && field.ty == ColumnType::Json {
                let why = format!(
                    "key column {:?} holds objects, lists or several types; set its \
                                   type in types, or choose another key",
                    field.name
                );
                return Err(Error::config(why));
            }
        }
        if let Some(missing) = key.iter().find(|k| !fields.iter().any(|f| f.name == **k)) {
            return Err(Error::config(format!("topic {topic:?} has no column {missing:?}, a key")));
        }
        Table::new(topic, fields, guessed, key, json || guessed_key)
    }

    /// The JSON of a key, or the bytes that are its only value.
    fn key_text(
        &self,
        bytes: &[u8],
        out: &mut Vec<u8>,
        cancel: &Cancel,
    ) -> Result<Result<(), String>> {
        let numbered = self.registry.as_ref().zip(Registry::split(bytes));
        let Some((registry, (id, rest))) = numbered else {
            out.extend(bytes);
            return Ok(Ok(()));
        };
        let written = registry.written(id, cancel)?;
        let (types, node) = match &*written {
            Written::Json => {
                out.extend(rest);
                return Ok(Ok(()));
            }
            Written::Avro(columns) => (&columns.types, &Node::Record(columns.root)),
            Written::AvroValue(types, node) => (types, node),
        };
        let mut input = rest;
        Ok(match types.json(node, &mut input, out, 0) {
            Ok(()) if input.is_empty() => Ok(()),
            Ok(()) => Err("the key has bytes left over".into()),
            Err(Stop::Bad(why) | Stop::Corrupt(why)) => Err(format!("the key: {why}")),
        })
    }
}

/// What an earlier read worked out.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Before {
    pub fields: Vec<Field>,
    pub key: Vec<String>,
}

/// A type for values of both, where the first rows may have been of the narrower one.
fn wider(before: &ColumnType, now: &ColumnType) -> ColumnType {
    use ColumnType::*;
    match (before, now) {
        (Json, _) | (Float64 | NumericText, Int64) | (NumericText, Float64) => before.clone(),
        (Text, Date | Time | Timestamp { .. } | Uuid) => Text,
        // Nothing but nulls this time.
        (_, Json) if *before != Json => Json,
        _ => now.clone(),
    }
}

fn note(buf: &[u8], values: &[Value], seen: &mut Vec<Seen>, scratch: &mut Vec<u8>) {
    seen.resize_with(values.len(), Seen::default);
    seen.iter_mut().zip(values).for_each(|(s, v)| s.add(buf, v, scratch));
}

/// Finds the values of one object, with nothing after it.
fn record(buf: &[u8], keys: &mut Keys, values: &mut Vec<Value>) -> Result<(), String> {
    let mut parser = Parser { buf, pos: 0 };
    parser.space();
    let issue = parser.record(keys, values).map_err(|broken| match broken {
        Broken::Unfinished => "not valid JSON: it ends too early".to_string(),
        Broken::Wrong(why) => format!("not valid JSON: {why}"),
    })?;
    parser.space();
    match issue {
        Some(Issue::NotAnObject) => Err("not a JSON object, so it has no columns".into()),
        Some(Issue::Twice(key)) => Err(format!("the key {key:?} is there twice")),
        Some(Issue::Unknown(key)) => Err(format!(
            "there is no column for {key:?}, which was not in the rows that were looked at; set \
             its type in types, or a higher sample_rows"
        )),
        None if parser.pos < buf.len() => Err("not valid JSON: more after its end".into()),
        None => Ok(()),
    }
}

impl Table {
    fn new(
        topic: &str,
        fields: Vec<Field>,
        inferred: Vec<String>,
        key: Vec<String>,
        guessed: bool,
    ) -> Result<Self> {
        let reader = |f: &Field| Reader {
            ty: f.ty.clone(),
            strict: inferred.contains(&f.name) && !key.contains(&f.name),
            nullable: f.nullable,
        };
        let readers = fields.iter().map(reader).collect();
        Ok(Self { topic: topic.into(), schema: Schema { fields }, key, guessed, readers })
    }

    pub fn column(&self, name: &str) -> Option<usize> {
        self.schema.fields.iter().position(|f| f.name == name)
    }
}

/// Makes rows of the messages of a lane.
pub struct Decoder<'a> {
    table: &'a Table,
    options: &'a Options,
    cancel: &'a Cancel,
    /// Columns of the table, in the order of the lane.
    wanted: Vec<usize>,
    /// If the lane says what was deleted: what to add to the offsets of a partition for its
    /// sequence.
    history: Option<HashMap<i32, i64>>,
    keys: Keys,
    key_names: Keys,
    values: Vec<Value>,
    key_values: Vec<Value>,
    key: Vec<u8>,
    scratch: Vec<u8>,
    writers: HashMap<u32, Writer>,
}

/// A schema that values were written with, and the column of each of its fields.
struct Writer {
    written: Arc<Written>,
    slots: Vec<Option<usize>>,
}

/// Why a message is not a row, and in which column.
type Bad = (String, Option<usize>);

fn bad(why: impl Into<String>) -> Bad {
    (why.into(), None)
}

impl<'a> Decoder<'a> {
    pub fn new(
        table: &'a Table,
        options: &'a Options,
        lane: &SchemaRef,
        history: Option<HashMap<i32, i64>>,
        cancel: &'a Cancel,
    ) -> Result<Self> {
        let count = lane.fields().len() - if history.is_some() { 2 } else { 0 };
        let of = |name: &String| {
            table.column(name).ok_or_else(|| Error::fatal(format!("no column {name:?}")))
        };
        let wanted = lane.fields()[..count].iter().map(|f| of(f.name())).collect::<Result<_>>()?;
        let (mut keys, mut key_names) = (Keys::new(usual), Keys::new(usual));
        table.schema.fields.iter().for_each(|f| _ = keys.add(&f.name));
        table.key.iter().for_each(|k| _ = key_names.add(k));
        Ok(Self {
            table,
            options,
            cancel,
            wanted,
            history,
            keys,
            key_names,
            values: vec![],
            key_values: vec![],
            key: vec![],
            scratch: vec![],
            writers: HashMap::new(),
        })
    }

    pub fn row(&mut self, m: &BorrowedMessage, rows: &mut Rows) -> Result<()> {
        let reject = match self.fill(m, rows)? {
            Ok(()) => match rows.missing() {
                None => return rows.end_row(),
                Some(column) => {
                    Reject::missing(&self.table.schema.fields[self.wanted[column]].name)
                }
            },
            Err((why, None)) => Reject::new(why),
            Err((why, Some(column))) => {
                Reject::new(why).column(&self.table.schema.fields[column].name)
            }
        };
        let place = format!("topic {:?}, partition {}", self.table.topic, m.partition());
        let reject = reject.of(place).at("offset", m.offset() as u64);
        let reject = if rows.keeps_rejected() {
            let bytes = m.payload().or(m.key()).unwrap_or_default();
            let format = match self.options.format {
                Format::Json => "json",
                Format::Avro => "avro",
                _ => "kafka",
            };
            reject.raw(Raw { format, bytes: bytes.into(), header: None })
        } else {
            reject
        };
        rows.reject_row(reject)
    }

    fn fill(&mut self, m: &BorrowedMessage, rows: &mut Rows) -> Result<Result<(), Bad>> {
        let columns = rows.columns();
        if self.options.format == Format::Raw {
            return Ok(self.raw(m, columns));
        }
        if self.options.changes {
            let Some(key) = m.key() else { return Ok(Err(bad("the message has no key"))) };
            self.key.clear();
            if let Err(why) = self.options.key_text(key, &mut self.key, self.cancel)? {
                return Ok(Err(bad(why)));
            }
            if let Err(why) = self.find_key() {
                return Ok(Err(why));
            }
        }
        let count = self.wanted.len();
        let done = match m.payload() {
            None if !self.options.changes => {
                Err(bad("the message has no value, which deletes its key; set changes: true"))
            }
            None => self.deleted(&mut columns[..count]),
            Some(value) if self.options.format == Format::Avro => match self.writer(value)? {
                Ok((id, rest)) => self.avro(id, rest, &mut columns[..count]),
                Err(why) => Err(why),
            },
            Some(value) => match self.options.format {
                Format::JsonSchema => match Registry::split(value) {
                    Some((_, value)) => self.json(value, &mut columns[..count]),
                    None => Err(bad("the value has no number of a schema in front")),
                },
                _ => self.json(value, &mut columns[..count]),
            },
        };
        if let (Ok(()), Some(bases)) = (&done, &self.history) {
            let base = bases.get(&m.partition()).copied().unwrap_or_default();
            let [Column::Bool(deleted), Column::Int64(sequence)] = &mut columns[count..] else {
                return Err(Error::fatal("a lane of changes without their columns"));
            };
            deleted.append_value(m.payload().is_none());
            sequence.append_value(base.saturating_add(m.offset()));
        }
        Ok(done)
    }

    fn raw(&mut self, m: &BorrowedMessage, columns: &mut [Column]) -> Result<(), Bad> {
        for (column, i) in columns.iter_mut().zip(&self.wanted) {
            let field = &self.table.schema.fields[*i];
            let bytes = match field.name.as_str() {
                "key" => m.key(),
                "value" => m.payload(),
                _ => None,
            };
            match (column, field.name.as_str()) {
                (Column::Int32(c), _) => c.append_value(m.partition()),
                (Column::Int64(c), _) => c.append_value(m.offset()),
                (Column::Timestamp(c), _) => {
                    c.append_option(m.timestamp().to_millis().and_then(|t| t.checked_mul(1000)))
                }
                (Column::Text(c), "headers") => c.append_option(headers(m)),
                (Column::Binary(c), _) => c.append_option(bytes),
                (Column::Text(c), _) => {
                    let text = bytes.map(std::str::from_utf8).transpose();
                    let text = text.map_err(|_| ("not valid UTF-8".to_string(), Some(*i)))?;
                    if field.ty == ColumnType::Json
                        && text.is_some_and(|t| !elver_files::json::parse::valid(t))
                    {
                        return Err(("not valid JSON".into(), Some(*i)));
                    }
                    c.append_option(text);
                }
                (column, _) => column.append_null(),
            }
        }
        Ok(())
    }

    /// Finds the values of the key columns in the key.
    fn find_key(&mut self) -> Result<(), Bad> {
        if self.key.first() == Some(&b'{') {
            return record(&self.key, &mut self.key_names, &mut self.key_values)
                .map_err(|why| bad(format!("the message's key: {why}")));
        }
        if self.table.key.len() != 1 {
            return Err(bad("the message's key is not a JSON object with the columns of the key"));
        }
        let mut value =
            Value { start: 0, end: self.key.len() as u32, kind: Kind::Text { escaped: false } };
        if self.key.first() == Some(&b'"') {
            let mut parser = Parser { buf: &self.key, pos: 0 };
            if let Some(text) = parser.string().ok().filter(|_| parser.pos == self.key.len()) {
                value = text;
            }
        }
        self.key_values.clear();
        self.key_values.push(value);
        Ok(())
    }

    /// Appends column `i` if it comes from the key.
    fn key_column(&mut self, i: usize, column: &mut Column) -> Option<Result<(), Bad>> {
        if !self.options.changes {
            return None;
        }
        let at = self.table.key.iter().position(|k| *k == self.table.schema.fields[i].name)?;
        let doc = Doc { buf: &self.key, text: None };
        let read =
            doc.read(&self.key_values[at], &self.table.readers[i], &mut self.scratch, column);
        Some(read.map_err(|why| (format!("the message's key: {why}"), Some(i))))
    }

    fn deleted(&mut self, columns: &mut [Column]) -> Result<(), Bad> {
        for (at, column) in columns.iter_mut().enumerate() {
            match self.key_column(self.wanted[at], column) {
                Some(done) => done?,
                None => column.append_null(),
            }
        }
        Ok(())
    }

    fn json(&mut self, value: &[u8], columns: &mut [Column]) -> Result<(), Bad> {
        record(value, &mut self.keys, &mut self.values).map_err(bad)?;
        let doc = Doc { buf: value, text: std::str::from_utf8(value).ok() };
        for (at, column) in columns.iter_mut().enumerate() {
            let i = self.wanted[at];
            if let Some(done) = self.key_column(i, column) {
                done?;
                continue;
            }
            doc.read(&self.values[i], &self.table.readers[i], &mut self.scratch, column)
                .map_err(|why| (why.to_string(), Some(i)))?;
        }
        Ok(())
    }

    /// Makes sure that the schema of the value is known.
    fn writer<'v>(&mut self, value: &'v [u8]) -> Result<Result<(u32, &'v [u8]), Bad>> {
        let Some(registry) = &self.options.registry else {
            return Err(Error::fatal("Avro without a registry"));
        };
        let Some(found) = Registry::split(value) else {
            return Ok(Err(bad("the value has no number of a schema in front")));
        };
        if !self.writers.contains_key(&found.0) {
            let written = registry.written(found.0, self.cancel)?;
            let slots = match &*written {
                Written::Avro(c) => c.fields.iter().map(|f| self.table.column(&f.name)).collect(),
                _ => return Ok(Err(bad("the value is not an Avro record"))),
            };
            self.writers.insert(found.0, Writer { written, slots });
        }
        Ok(Ok(found))
    }

    fn avro(&mut self, id: u32, mut input: &[u8], columns: &mut [Column]) -> Result<(), Bad> {
        let Some(writer) = self.writers.remove(&id) else { return Err(bad("no schema")) };
        let done = (|| {
            let Written::Avro(written) = &*writer.written else { return Err(bad("no record")) };
            let types: &Types = &written.types;
            let mut cells = vec![Cell::Null; self.table.readers.len()];
            for ((_, node), slot) in written.record().iter().zip(&writer.slots) {
                let read = match *slot {
                    // A field that the newest schema has no more.
                    None => types.skip(node, &mut input, 0).map(Ok),
                    Some(i) => types
                        .cell(node, &mut input, &self.table.readers[i].ty, NANOSECONDS)
                        .map(|cell| cell.map(|cell| cells[i] = cell).map_err(|why| (why, i))),
                };
                match read {
                    Ok(Ok(())) => {}
                    Ok(Err((why, i))) => return Err((why.to_string(), Some(i))),
                    Err(Stop::Bad(why) | Stop::Corrupt(why)) => {
                        return Err(bad(format!("not what its schema says: {why}")));
                    }
                }
            }
            if !input.is_empty() {
                return Err(bad("the value has bytes left over after its fields"));
            }
            for (at, column) in columns.iter_mut().enumerate() {
                let i = self.wanted[at];
                match self.key_column(i, column) {
                    Some(done) => done?,
                    None => elver_avro::append(column, &cells[i]),
                }
            }
            Ok(())
        })();
        self.writers.insert(id, writer);
        done
    }
}

/// A list, as a name may be there more than once.
fn headers(m: &BorrowedMessage) -> Option<String> {
    let headers = m.headers()?;
    let one = |h: rdkafka::message::Header<&[u8]>| {
        let value = h.value.map(|v| match std::str::from_utf8(v) {
            Ok(text) => text.to_owned(),
            Err(_) => elver_avro::convert::hex(v),
        });
        serde_json::json!({"key": h.key, "value": value})
    };
    Some(Json::from(headers.iter().map(one).collect::<Vec<_>>()).to_string())
}

/// For what has expired between a look and a read.
pub fn gone_meanwhile(e: Error) -> Error {
    match e.class {
        ErrorClass::PositionLost => Error::new(
            ErrorClass::Transient,
            format!("{}; it was there when the read began, so try again", e.message),
        ),
        _ => e,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_are_the_first_and_the_last_rows() {
        let whole = |end| Range { partition: 1, start: 10, end };
        assert_eq!(sample(&[whole(20)], 10), [whole(20)]);
        let two = [whole(14), Range { partition: 1, start: 96, end: 100 }];
        assert_eq!(sample(&[whole(100)], 8), two);
        assert_eq!(sample(&[whole(1000), whole(20)], u64::MAX), [whole(1000), whole(20)]);
    }

    #[test]
    fn types_only_get_wider() {
        use ColumnType::*;
        for (before, now, ty) in [
            (Float64, Int64, Float64),
            (Int64, Float64, Float64),
            (NumericText, Float64, NumericText),
            (Json, Int64, Json),
            (Int64, Json, Json),
            (Text, Date, Text),
            (Date, Text, Text),
        ] {
            assert_eq!(wider(&before, &now), ty);
        }
    }
}
