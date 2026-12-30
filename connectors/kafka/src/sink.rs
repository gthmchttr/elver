//! Loading into topics. All rows of a chunk and its receipt are one transaction. The transactional
//! id belongs to a pipeline and a topic, so whoever takes it over ends what a dead run left open,
//! and shuts out one that still lives.

use crate::client::{failed, meaning, Cluster, Context, ANSWER, TICK};
use crate::receipts::{self, Record};
use elver_files::json::write::{columns, object, Part};
use elver_files::value::Number;
use elver_files::write::Target as From;
use elver_sdk::arrow::array::{Array, AsArray, BooleanArray};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::arrow::row::{RowConverter, SortField};
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Result, Sink, StageWriter, Target};
use futures_executor::block_on;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::error::KafkaError;
use rdkafka::producer::{BaseRecord, Producer, ThreadedProducer};
use rdkafka::types::RDKafkaErrorCode as Code;
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Locks for the keys of a merge, so that lanes seldom wait for each other.
const SHARDS: usize = 64;
/// Older servers do not have it, and wait as long as this for one that is on its way.
const APPEAR: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Options {
    pub partitions: Option<i32>,
    pub replication: Option<i32>,
}

pub struct Topics {
    pub cluster: Cluster,
    pub options: ByStream<Options>,
    pub compression: String,
    pub transaction_timeout: Duration,
}

type Client = Arc<ThreadedProducer<Context>>;

impl Topics {
    /// Takes over the transactional id of the pipeline for this topic.
    fn producer(&self, id: &str, cancel: &Cancel) -> Result<(Client, Context)> {
        let timeout = self.transaction_timeout.as_millis().to_string();
        let context = Context::default();
        let mut config = self.cluster.config();
        config
            .set("transactional.id", id)
            .set("transaction.timeout.ms", &timeout)
            .set("message.timeout.ms", &timeout)
            .set("compression.type", &self.compression)
            .set("delivery.report.only.error", "true")
            // As every other client of Kafka does it, so that a key is always in one partition.
            .set("partitioner", "murmur2_random")
            .set("linger.ms", "20")
            .set("batch.size", "1000000")
            .set("batch.num.messages", "100000")
            .set("queue.buffering.max.messages", "1000000")
            .set("queue.buffering.max.kbytes", "131072")
            // How large a message may be is decided by the topic.
            .set("message.max.bytes", "100000000");
        let client: Client = Arc::new(config.create_with_context(context.clone()).map_err(failed)?);
        let producer = client.clone();
        context.call(cancel, move || producer.init_transactions(ANSWER).map_err(transaction))?;
        Ok((client, context))
    }

    fn admin(&self) -> Result<(Arc<AdminClient<Context>>, Context)> {
        let context = Context::default();
        let admin = self.cluster.config().create_with_context(context.clone()).map_err(failed)?;
        Ok((Arc::new(admin), context))
    }

    /// Creates a topic unless there is one.
    fn create(
        &self,
        topic: &str,
        partitions: Option<i32>,
        replication: Option<i32>,
        config: &'static [(&'static str, &'static str)],
        cancel: &Cancel,
    ) -> Result<()> {
        let (admin, context) = self.admin()?;
        let name = topic.to_owned();
        context.call(cancel, move || {
            // -1 is what the server is set to.
            let copies = TopicReplication::Fixed(replication.unwrap_or(-1));
            let mut new = NewTopic::new(&name, partitions.unwrap_or(-1), copies);
            for (key, value) in config {
                new = new.set(key, value);
            }
            let options =
                AdminOptions::new().request_timeout(Some(ANSWER)).operation_timeout(Some(ANSWER));
            let done = block_on(admin.create_topics([&new], &options)).map_err(failed)?;
            match done.into_iter().next() {
                Some(Err((_, Code::TopicAlreadyExists))) | Some(Ok(_)) | None => Ok(()),
                Some(Err((_, code))) => {
                    Err(meaning(code).context(format!("cannot create topic {name:?}")))
                }
            }
        })?;
        let reader = self.cluster.consumer(true)?;
        let start = Instant::now();
        while reader.topics(Some(topic), cancel)?.is_empty() {
            if start.elapsed() > APPEAR {
                let why = format!("topic {topic:?} was created, but does not appear");
                return Err(Error::new(ErrorClass::Transient, why));
            }
            std::thread::sleep(TICK);
        }
        Ok(())
    }

    fn compacted(&self, topic: &str, cancel: &Cancel) -> Result<bool> {
        let (admin, context) = self.admin()?;
        let name = topic.to_owned();
        context.call(cancel, move || {
            let what = ResourceSpecifier::Topic(&name);
            let options = AdminOptions::new().request_timeout(Some(ANSWER));
            let found = block_on(admin.describe_configs([&what], &options)).map_err(failed)?;
            let Some(Ok(found)) = found.into_iter().next() else {
                let why = format!("cannot see the settings of topic {name:?}");
                return Err(Error::config(why));
            };
            let policy = found.get("cleanup.policy").and_then(|e| e.value.clone());
            Ok(policy.is_some_and(|p| p.split(',').any(|p| p.trim() == "compact")))
        })
    }
}

/// What to make of an error of a transaction that has not come to its commit.
fn transaction(e: KafkaError) -> Error {
    match e.rdkafka_error_code() {
        Some(Code::ProducerFenced | Code::InvalidProducerEpoch | Code::Fenced) => fenced(),
        Some(Code::InvalidTransactionTimeout) => meaning(Code::InvalidTransactionTimeout),
        Some(Code::OperationTimedOut | Code::RequestTimedOut) => {
            Error::new(ErrorClass::Transient, "Kafka did not answer about the transaction in time")
        }
        _ => match &e {
            KafkaError::Transaction(why) if why.is_retriable() || why.txn_requires_abort() => {
                let text = format!("the transaction failed: {}", why.string());
                let class =
                    e.rdkafka_error_code().map_or(ErrorClass::Transient, |c| meaning(c).class);
                Error::new(class, text)
            }
            _ => failed(e),
        },
    }
}

fn fenced() -> Error {
    Error::fatal(
        "another run of this pipeline took over, so this one has stopped. Whether its last commit \
         counts is known to the other run, which goes on from there",
    )
}

impl Sink for Topics {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        self.cluster.consumer(true)?.topics(None, cancel).map(drop)
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let [stream] = streams else {
            return Err(Error::config("a transaction is for one topic, not for several"));
        };
        let topic = format!("{}{}", self.cluster.prefix, stream.name);
        let allowed = |c: char| c.is_ascii_alphanumeric() || ".-_".contains(c);
        let long = topic.len() + receipts::PREFIX.len() > 249;
        if stream.namespace.is_some() || long || !topic.chars().all(allowed) {
            return Err(Error::config(format!(
                "a topic cannot be called {topic:?}: letters without accents, digits, and . _ - \
                 are allowed, {} of them at most; set another name with to",
                249 - receipts::PREFIX.len()
            )));
        }
        let options = self.options.of(stream)?.clone();
        // Small segments, as only those that are full are ever cleaned.
        let small = &[
            ("cleanup.policy", "compact"),
            ("segment.bytes", "16777216"),
            ("min.cleanable.dirty.ratio", "0.01"),
        ];
        let beside = receipts::topic_of(&topic);
        if self.cluster.consumer(true)?.topics(Some(&beside), cancel)?.is_empty() {
            self.create(&beside, Some(1), options.replication, small, cancel)?;
        }
        let id = format!("elver.{pipeline}.{topic}");
        let locked = Locked {
            sink: Self {
                cluster: self.cluster.clone(),
                options: Options::clone(&options).into(),
                compression: self.compression.clone(),
                transaction_timeout: self.transaction_timeout,
            },
            shared: Arc::new(Shared {
                topic,
                state: Mutex::new(State::Sick),
                hasher: RandomState::new(),
                ranks: (0..SHARDS).map(|_| Mutex::default()).collect(),
            }),
            options,
            id,
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            record: Mutex::default(),
            load: Mutex::default(),
            cancel: cancel.clone(),
        };
        locked.take_over(cancel)?;
        Ok(Box::new(locked))
    }
}

/// The transaction of a chunk.
enum State {
    /// With what its writers have sent.
    Open {
        client: Client,
        context: Context,
    },
    Idle {
        client: Client,
        context: Context,
    },
    /// How the last commit ended is not known, or the client is of no use any more.
    Sick,
}

/// Where a value stands among others for the same key.
enum Rank {
    /// In a form that can be compared.
    Bytes(Box<[u8]>),
    Number(Box<str>),
    Lowest,
}

impl Rank {
    fn compare(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            (Self::Number(a), Self::Number(b)) => {
                let of = |text: &'_ str| Number::parse(text.as_bytes()).is_some();
                match (Number::parse(a.as_bytes()), Number::parse(b.as_bytes())) {
                    (Some(a), Some(b)) => a.compare(&b),
                    _ => of(a).cmp(&of(b)),
                }
            }
            (Self::Lowest, Self::Lowest) => Ordering::Equal,
            (Self::Lowest, _) => Ordering::Less,
            _ => Ordering::Greater,
        }
    }
}

type Ranks = Mutex<HashMap<Box<[u8]>, Rank>>;

struct Shared {
    topic: String,
    state: Mutex<State>,
    hasher: RandomState,
    /// The highest that was sent for each key in this chunk.
    ranks: Vec<Ranks>,
}

struct Locked {
    sink: Topics,
    shared: Arc<Shared>,
    options: Options,
    id: String,
    pipeline: String,
    run_id: String,
    record: Mutex<Record>,
    load: Mutex<Option<Arc<Load>>>,
    cancel: Cancel,
}

/// How rows become messages.
struct Load {
    names: Vec<String>,
    from: Vec<From>,
    key_names: Vec<String>,
    key_from: Vec<From>,
    merge: bool,
    changes: bool,
    /// Columns of the batches that rows of one key are ranked by.
    rank: Option<usize>,
    /// Of all rows in the topic, once these are there too.
    schema: Schema,
}

impl Locked {
    fn take_over(&self, cancel: &Cancel) -> Result<()> {
        *self.shared.state.lock().unwrap() = State::Sick;
        let (client, context) = self.sink.producer(&self.id, cancel)?;
        // Only now, as a commit that was on its way has ended by now.
        let mut record =
            receipts::read(&self.sink.cluster, &self.shared.topic, &self.pipeline, cancel)?;
        let reader = self.sink.cluster.consumer(true)?;
        let topic = &self.shared.topic;
        if reader.topics(Some(topic), cancel)?.is_empty()
            || record.topic_id != self.topic_id(cancel)?
        {
            // There is no such topic any more, or it is another one.
            record.schema = None;
        }
        *self.record.lock().unwrap() = record;
        *self.shared.state.lock().unwrap() = State::Idle { client, context };
        Ok(())
    }

    fn topic_id(&self, cancel: &Cancel) -> Result<Option<String>> {
        let reader = self.sink.cluster.consumer(true)?;
        let ids = reader.topic_ids(std::slice::from_ref(&self.shared.topic), cancel)?;
        Ok(ids.into_iter().next().flatten())
    }

    /// Ends the transaction without its rows.
    fn undo(&self) -> Result<()> {
        let mut state = self.shared.state.lock().unwrap();
        self.shared.ranks.iter().for_each(|r| r.lock().unwrap().clear());
        let State::Open { client, context } = &*state else { return Ok(()) };
        let (client, context) = (client.clone(), context.clone());
        *state = State::Sick;
        let producer = client.clone();
        context.call(&Cancel::default(), move || {
            producer.abort_transaction(ANSWER).map_err(transaction)
        })?;
        *state = State::Idle { client, context };
        Ok(())
    }
}

impl Shared {
    /// Begins the transaction of a chunk with its first writer.
    fn begin(&self) -> Result<Client> {
        let mut state = self.state.lock().unwrap();
        match &*state {
            State::Open { client, .. } => Ok(client.clone()),
            State::Idle { client, context } => {
                client.begin_transaction().map_err(transaction)?;
                let (client, context) = (client.clone(), context.clone());
                *state = State::Open { client: client.clone(), context };
                Ok(client)
            }
            State::Sick => Err(Error::fatal("the last transaction has not ended well")),
        }
    }

    fn shard(&self, key: &[u8]) -> &Ranks {
        &self.ranks[self.hasher.hash_one(key) as usize % SHARDS]
    }
}

fn refuse(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::Schema, why)
}

/// What the topic holds with the rows of this load.
fn together(old: Option<&Schema>, new: &Schema) -> Result<Schema> {
    let Some(old) = old else { return Ok(new.clone()) };
    let mut all = old.clone();
    for change in new.changes_for(old)? {
        let column = match change {
            SchemaChange::AddColumn { field } => {
                all.fields.push(field);
                continue;
            }
            SchemaChange::Widen { column, to } => (column, Some(to)),
            SchemaChange::AllowNull { column } => (column, None),
        };
        if let Some(field) = all.fields.iter_mut().find(|f| f.name == column.0) {
            match column.1 {
                Some(to) => field.ty = to,
                None => field.nullable = true,
            }
        }
    }
    Ok(all)
}

impl Target for Locked {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let record = self.record.lock().unwrap();
        Ok(vec![TargetStatus {
            schema: record.schema.clone(),
            last_commit: record.receipts.last().cloned(),
            at_most_once: false,
        }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        if matches!(*self.shared.state.lock().unwrap(), State::Sick) {
            self.take_over(&self.cancel)?;
        }
        let record = self.record.lock().unwrap();
        let found = record.receipts.iter().rev().find(|r| r.run_id == run_id && r.chunk == chunk);
        Ok(vec![found.cloned()])
    }

    fn prepare(&self, streams: &[StreamLoad], schemas: &[SchemaRef]) -> Result<()> {
        let ([load], [lane]) = (streams, schemas) else {
            return Err(Error::fatal("one topic, but not one load"));
        };
        let merge = load.mode == WriteMode::Merge;
        let topic = &self.shared.topic;
        let known = self.record.lock().unwrap().schema.clone();
        if merge {
            let missing = known.iter().flat_map(|s| &s.fields);
            let missing =
                missing.map(|f| &f.name).find(|n| load.schema.fields.iter().all(|f| f.name != **n));
            if let Some(name) = missing {
                return Err(refuse(format!(
                    "rows of topic {topic:?} have a column {name:?} that is not loaded any more, \
                     and a merge replaces whole rows, so it would be lost; load the column too, or \
                     into another topic"
                )));
            }
        }
        if self.sink.cluster.consumer(true)?.topics(Some(topic), &self.cancel)?.is_empty() {
            let config: &[_] = if merge { &[("cleanup.policy", "compact")] } else { &[] };
            let Options { partitions, replication } = self.options;
            self.sink.create(topic, partitions, replication, config, &self.cancel)?;
        } else if merge && !self.sink.compacted(topic, &self.cancel)? {
            return Err(Error::config(format!(
                "topic {topic:?} is not compacted, so it would lose rows that do not change any \
                 more, and never forget old ones; set cleanup.policy=compact on it, or use write: \
                 append"
            )));
        }
        let whole = load.lane_schema()?;
        let from = |names: &[&Field]| -> Result<Vec<From>> {
            let one = |f: &&Field| {
                let from = lane.index_of(&f.name);
                let from = from.map_err(|_| Error::fatal(format!("no column {:?}", f.name)))?;
                Ok(From { from: Some(from), ty: f.ty.clone() })
            };
            names.iter().map(one).collect()
        };
        // A history keeps what was done and in which order. The topic of a merge is the table.
        let kept = if merge { &load.schema } else { &whole };
        let fields: Vec<&Field> = kept.fields.iter().collect();
        let of = |k: &String| {
            let field = whole.fields.iter().find(|f| f.name == *k);
            field.ok_or_else(|| Error::config(format!("there is no column {k:?} for the key")))
        };
        let keys: Vec<&Field> = load.key.iter().map(of).collect::<Result<_>>()?;
        let rank = match &load.dedup_cursor {
            _ if !merge => None,
            _ if load.changes => Some(SEQUENCE),
            cursor => cursor.as_deref(),
        };
        let rank = rank.map(|name| lane.index_of(name)).transpose();
        *self.load.lock().unwrap() = Some(Arc::new(Load {
            names: fields.iter().map(|f| f.name.clone()).collect(),
            from: from(&fields)?,
            key_names: load.key.clone(),
            key_from: from(&keys)?,
            merge,
            changes: load.changes,
            rank: rank.map_err(|_| Error::fatal("no column to rank rows by"))?,
            schema: together(known.as_ref(), kept)?,
        }));
        self.record.lock().unwrap().topic_id = self.topic_id(&self.cancel)?;
        Ok(())
    }

    fn writer(&self, _: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let load = self.load.lock().unwrap().clone();
        let load = load.ok_or_else(|| Error::fatal("a writer before anything was prepared"))?;
        Ok(Box::new(Writer {
            client: self.shared.begin()?,
            shared: self.shared.clone(),
            load,
            cancel: cancel.clone(),
            rows: 0,
            key: vec![],
            value: vec![],
        }))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let receipts = spec.receipts(&self.run_id);
        let load = self.load.lock().unwrap().clone();
        let (Some(receipt), Some(load)) = (receipts.first(), load) else {
            return Err(Error::fatal("a commit before anything was prepared"));
        };
        // Without rows there may be no writer, but there is a receipt.
        self.shared.begin()?;
        let state = std::mem::replace(&mut *self.shared.state.lock().unwrap(), State::Sick);
        let State::Open { client, context } = state else {
            return Err(Error::fatal("a commit without a transaction"));
        };
        let put_back = || {
            let (client, context) = (client.clone(), context.clone());
            *self.shared.state.lock().unwrap() = State::Open { client, context };
        };
        let mut record = self.record.lock().unwrap().clone();
        record.add(receipt.clone());
        record.schema = Some(load.schema.clone());
        let value = serde_json::to_vec(&record)
            .map_err(|e| Error::fatal(format!("the receipt cannot be written: {e}")))?;
        let topic = receipts::topic_of(&self.shared.topic);
        if let Err(e) =
            send(&client, &topic, Some(self.pipeline.as_bytes()), Some(&value), &self.cancel)
        {
            put_back();
            self.undo()?;
            return Err(e);
        }
        let producer = client.clone();
        let limit = self.sink.transaction_timeout;
        // Not cancelled: nobody would know how it ended.
        let done = context.call(&Cancel::default(), move || Ok(commit(&producer, limit)));
        // Refused in the middle of it.
        let done = done.unwrap_or_else(|e| Err(unknown(e.message)));
        match done {
            Ok(()) => {
                self.shared.ranks.iter().for_each(|r| r.lock().unwrap().clear());
                *self.shared.state.lock().unwrap() = State::Idle { client, context };
                *self.record.lock().unwrap() = record;
                Ok(receipts)
            }
            Err(Ended::Nothing(e)) => {
                put_back();
                self.undo()?;
                Err(e)
            }
            Err(Ended::Unknown(e)) => Err(e),
        }
    }

    fn abort(&self) {
        // What is left is ended by the next run, or by the server after a while.
        let _ = self.undo();
    }
}

impl Drop for Locked {
    fn drop(&mut self) {
        // An open transaction holds back everyone who reads the topic.
        let _ = self.undo();
    }
}

/// How a commit failed.
enum Ended {
    /// Nothing was committed.
    Nothing(Error),
    Unknown(Error),
}

fn unknown(why: String) -> Ended {
    let why = format!("whether Kafka has committed is not known: {why}");
    Ended::Unknown(Error::new(ErrorClass::CommitUnknown, why))
}

fn commit(client: &Client, limit: Duration) -> std::result::Result<(), Ended> {
    let start = Instant::now();
    loop {
        // This sends what is left, and waits until all of it is there.
        let e = match client.commit_transaction(ANSWER) {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        let KafkaError::Transaction(why) = &e else { return Err(unknown(e.to_string())) };
        if why.txn_requires_abort() {
            let error = match e.rdkafka_error_code() {
                Some(Code::MessageSizeTooLarge) => meaning(Code::MessageSizeTooLarge),
                _ => client.context().broken(),
            };
            return Err(Ended::Nothing(error));
        }
        let code = e.rdkafka_error_code();
        if let Some(Code::ProducerFenced | Code::InvalidProducerEpoch | Code::Fenced) = code {
            return Err(Ended::Unknown(fenced()));
        }
        if !why.is_retriable() || start.elapsed() > limit {
            return Err(unknown(why.string()));
        }
    }
}

/// Hands a message to the client, and waits while it has too many already.
fn send(
    client: &Client,
    topic: &str,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    cancel: &Cancel,
) -> Result<()> {
    let mut record = BaseRecord::<[u8], [u8]>::to(topic);
    (record.key, record.payload) = (key, value);
    loop {
        match client.send(record) {
            Ok(()) => return Ok(()),
            Err((KafkaError::MessageProduction(Code::QueueFull), back)) => {
                record = back;
                cancel.check()?;
                std::thread::sleep(Duration::from_millis(2));
            }
            Err((e, _)) => return Err(sending(client, e)),
        }
    }
}

/// Once a transaction has failed, every message is refused for that.
fn sending(client: &Client, e: KafkaError) -> Error {
    if let Some((code, why)) = client.client().fatal_error() {
        return match code {
            Code::ProducerFenced | Code::InvalidProducerEpoch | Code::Fenced => fenced(),
            code => Error::new(meaning(code).class, format!("Kafka: {why}")),
        };
    }
    match e.rdkafka_error_code() {
        Some(Code::State) => client.context().broken(),
        _ => failed(e),
    }
}

struct Writer {
    client: Client,
    shared: Arc<Shared>,
    load: Arc<Load>,
    cancel: Cancel,
    rows: u64,
    key: Vec<u8>,
    value: Vec<u8>,
}

/// The ranks of a batch.
fn ranks(batch: &RecordBatch, column: usize, ty: &ColumnType) -> Result<Vec<Rank>> {
    let array = batch.column(column);
    if *ty == ColumnType::NumericText {
        let text = array.as_string::<i32>().iter();
        return Ok(text.map(|t| t.map_or(Rank::Lowest, |t| Rank::Number(t.into()))).collect());
    }
    let failed = |e| Error::fatal(format!("ranking rows: {e}"));
    let field = SortField::new(array.data_type().clone());
    let rows = RowConverter::new(vec![field]).map_err(failed)?;
    let rows = rows.convert_columns(std::slice::from_ref(array)).map_err(failed)?;
    let rank = |(i, row): (usize, elver_sdk::arrow::row::Row)| match array.is_null(i) {
        true => Rank::Lowest,
        false => Rank::Bytes(row.as_ref().into()),
    };
    Ok(rows.iter().enumerate().map(rank).collect())
}

impl Writer {
    fn put(
        &mut self,
        row: usize,
        keys: &[Part],
        values: &[Part],
        deleted: Option<&BooleanArray>,
        rank: Option<Rank>,
    ) -> Result<()> {
        let load = &self.load;
        self.key.clear();
        let has_key = !keys.is_empty();
        if has_key {
            if load.merge {
                if let Some(at) = keys.iter().position(|k| k.cells.is_null(row)) {
                    let why = format!("null in {:?}, a column of the key", load.key_names[at]);
                    return Err(Error::new(ErrorClass::BadData, why));
                }
            }
            object(keys, row, &mut self.key)?;
        }
        let key = has_key.then_some(&self.key[..]);
        let value = if load.merge && deleted.is_some_and(|d| d.value(row)) {
            None
        } else {
            self.value.clear();
            object(values, row, &mut self.value)?;
            Some(&self.value[..])
        };
        let topic = &self.shared.topic;
        let (Some(rank), Some(key)) = (rank, key) else {
            return send(&self.client, topic, key, value, &self.cancel);
        };
        // Held while sending, so that the last message of a key is the one that counts.
        let mut ranks = self.shared.shard(key).lock().unwrap();
        match ranks.get_mut(key) {
            Some(highest) if rank.compare(highest) == Ordering::Less => return Ok(()),
            Some(highest) => *highest = rank,
            None => _ = ranks.insert(key.into(), rank),
        }
        send(&self.client, topic, Some(key), value, &self.cancel)
    }
}

impl StageWriter for Writer {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.cancel.check()?;
        let load = self.load.clone();
        let keys = columns(&load.key_names, &batch, &load.key_from);
        let values = columns(&load.names, &batch, &load.from);
        let deleted = match load.changes {
            true => batch.column_by_name(DELETED).map(|c| c.as_boolean()),
            false => None,
        };
        let mut all = match load.rank {
            Some(column) => {
                let name = batch.schema_ref().field(column).name();
                let field = load.schema.fields.iter().find(|f| f.name == *name);
                let ty = field.map_or(ColumnType::Int64, |f| f.ty.clone());
                ranks(&batch, column, &ty)?
            }
            None => vec![],
        }
        .into_iter();
        for row in 0..batch.num_rows() {
            self.put(row, &keys, &values, deleted, all.next())?;
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        Ok(self.rows)
    }
}

/// Reads the settings of the sink.
pub fn new(config: &elver_sdk::Config) -> Result<Topics> {
    let all = config.all()?;
    let options = config.each(|c: &Value| {
        let number = |name: &str| c[name].as_i64().map(|n| n as i32);
        Ok(Options { partitions: number("partitions"), replication: number("replication") })
    })?;
    Ok(Topics {
        cluster: Cluster::new(all)?,
        options,
        compression: all["compression"].as_str().unwrap_or("lz4").into(),
        transaction_timeout: Duration::from_secs(
            all["transaction_timeout"].as_u64().unwrap_or(900),
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use elver_sdk::arrow::array::{ArrayRef, Int64Array, StringArray};

    #[test]
    fn the_highest_rank_is_the_newest() {
        let order = |values: ArrayRef, ty| {
            let batch = RecordBatch::try_from_iter_with_nullable([("c", values, true)]).unwrap();
            let all = ranks(&batch, 0, &ty).unwrap();
            [all[0].compare(&all[1]), all[1].compare(&all[2]), all[2].compare(&all[2])]
        };
        let expected = [Ordering::Less, Ordering::Greater, Ordering::Equal];
        let numbers = Int64Array::from(vec![Some(-5), Some(3), None]);
        assert_eq!(order(Arc::new(numbers), ColumnType::Int64), expected);
        // As text, 9 would be more than 10.
        let text = StringArray::from(vec![Some("9.5"), Some("10"), None]);
        assert_eq!(order(Arc::new(text), ColumnType::NumericText), expected);
        let text = StringArray::from(vec!["9", "1e3", "NaN"]);
        let [first, ..] = order(Arc::new(text), ColumnType::NumericText);
        assert_eq!(first, Ordering::Less);
    }

    #[test]
    fn errors_of_a_transaction() {
        let of = |code| transaction(KafkaError::Global(code));
        assert!(of(Code::ProducerFenced).message.contains("another run"));
        assert!(of(Code::InvalidTransactionTimeout).message.contains("transaction_timeout"));
        assert_eq!(of(Code::OperationTimedOut).class, ErrorClass::Transient);
        assert_eq!(of(Code::TransactionalIdAuthorizationFailed).class, ErrorClass::Config);
    }

    #[test]
    fn schemas_grow_together() {
        let field = Field::new;
        let schema = |fields| Schema { fields };
        let old =
            schema(vec![field("a", ColumnType::Int32, false), field("b", ColumnType::Text, false)]);
        let new =
            schema(vec![field("a", ColumnType::Int64, false), field("c", ColumnType::Bool, true)]);
        let all = together(Some(&old), &new).unwrap();
        let shown: Vec<_> =
            all.fields.iter().map(|f| (f.name.as_str(), f.ty.clone(), f.nullable)).collect();
        let expected = [
            ("a", ColumnType::Int64, false),
            ("b", ColumnType::Text, true),
            ("c", ColumnType::Bool, true),
        ];
        assert_eq!(shown, expected);
    }
}
