//! Topics as the tests write and read them, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use elver_sdk::protocol::{Error, Field, Result};
use elver_testkit::conformance::{Change, Harness, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::type_name;
use elver_testkit::json::{read_cell, to_line, write_cell};
use futures_executor::block_on;
use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{BaseRecord, DefaultProducerContext, Producer, ThreadedProducer};
use rdkafka::types::RDKafkaErrorCode as Code;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde_json::value::RawValue;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-kafka");
pub const PATIENCE: Duration = Duration::from_secs(30);

/// `host:port` of a server, or nothing to test with.
pub fn brokers() -> Option<String> {
    match std::env::var("ELVER_TEST_KAFKA") {
        Ok(brokers) if !brokers.is_empty() => Some(brokers),
        _ => {
            println!("ELVER_TEST_KAFKA is not set, so nothing is tested");
            None
        }
    }
}

pub fn failed(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

pub type Producing = ThreadedProducer<DefaultProducerContext>;

/// Topics with a name of their own on a server that is shared.
pub struct Topics {
    pub brokers: String,
    pub prefix: String,
    admin: AdminClient<DefaultClientContext>,
    seeded: Mutex<(Map<String, Value>, Map<String, Value>)>,
}

/// A message: partition, offset, key, value.
pub type Got = (i32, i64, Option<Vec<u8>>, Option<Vec<u8>>);

impl Topics {
    pub fn new(brokers: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let prefix = format!("t{now}-{}-", NEXT.fetch_add(1, Relaxed));
        let admin = client(brokers).create().unwrap();
        Self { brokers: brokers.into(), prefix, admin, seeded: Default::default() }
    }

    pub fn full(&self, topic: &str) -> String {
        format!("{}{topic}", self.prefix)
    }

    pub fn config(&self) -> Value {
        json!({"brokers": self.brokers, "prefix": self.prefix})
    }

    /// The setting of the connector with others.
    pub fn with(&self, more: Value) -> Value {
        let mut all = self.config();
        for (key, value) in more.as_object().unwrap() {
            all[key] = value.clone();
        }
        all
    }

    pub fn create(&self, topic: &str, partitions: i32, config: &[(&str, &str)]) {
        let name = self.full(topic);
        let mut new = NewTopic::new(&name, partitions, TopicReplication::Fixed(1));
        for (key, value) in config {
            new = new.set(key, value);
        }
        // One that was just deleted takes a while to go.
        wait_for(|| {
            let done = block_on(self.admin.create_topics([&new], &AdminOptions::new())).unwrap();
            done[0].is_ok()
        });
        wait_for(|| self.partitions(topic) == partitions);
    }

    pub fn partitions(&self, topic: &str) -> i32 {
        let consumer: BaseConsumer = client(&self.brokers).create().unwrap();
        let found = consumer.fetch_metadata(Some(&self.full(topic)), PATIENCE).unwrap();
        found.topics()[0].partitions().len() as i32
    }

    pub fn add_partitions(&self, topic: &str, count: usize) {
        let name = self.full(topic);
        let new = NewPartitions::new(&name, count);
        let done = block_on(self.admin.create_partitions([&new], &AdminOptions::new())).unwrap();
        done[0].as_ref().unwrap();
        wait_for(|| self.partitions(topic) == count as i32);
    }

    pub fn delete(&self, topic: &str) {
        let name = self.full(topic);
        let done = block_on(self.admin.delete_topics(&[&name], &AdminOptions::new())).unwrap();
        done[0].as_ref().unwrap();
        wait_for(|| self.partitions(topic) == 0);
    }

    /// What expires, all at once.
    pub fn expire(&self, topic: &str) {
        let mut all = TopicPartitionList::new();
        for partition in 0..self.partitions(topic) {
            all.add_partition_offset(&self.full(topic), partition, Offset::End).unwrap();
        }
        block_on(self.admin.delete_records(&all, &AdminOptions::new())).unwrap();
    }

    pub fn producer(&self) -> Producing {
        let mut config = client(&self.brokers);
        config.set("partitioner", "murmur2_random").set("linger.ms", "1");
        // Or messages that are sent again, as to a topic that is not ready yet, come after later ones.
        config.set("enable.idempotence", "true");
        config.create().unwrap()
    }

    /// One whose messages count once they are committed.
    pub fn transactional(&self, id: &str) -> Producing {
        let mut config = client(&self.brokers);
        config.set("transactional.id", self.full(id)).set("linger.ms", "1");
        let producer: Producing = config.create().unwrap();
        producer.init_transactions(PATIENCE).unwrap();
        producer
    }

    pub fn send(
        &self,
        producer: &Producing,
        topic: &str,
        partition: Option<i32>,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) {
        let name = self.full(topic);
        let mut record = BaseRecord::<[u8], [u8]>::to(&name);
        (record.key, record.payload, record.partition) = (key, value, partition);
        while let Err((e, back)) = producer.send(record) {
            assert_eq!(e.rdkafka_error_code(), Some(Code::QueueFull), "{e}");
            record = back;
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Values without a key into one partition.
    pub fn put(&self, topic: &str, partition: i32, values: &[&str]) {
        let producer = self.producer();
        for value in values {
            self.send(&producer, topic, Some(partition), None, Some(value.as_bytes()));
        }
        producer.flush(PATIENCE).unwrap();
    }

    /// Everything that is committed, or everything. Nothing if there is no such topic.
    pub fn all(&self, topic: &str, committed: bool) -> Result<Option<Vec<Got>>> {
        let name = self.full(topic);
        let mut config = client(&self.brokers);
        let level = if committed { "read_committed" } else { "read_uncommitted" };
        config
            .set("group.id", "test")
            .set("enable.partition.eof", "true")
            .set("enable.auto.commit", "false")
            .set("isolation.level", level);
        let consumer: BaseConsumer = config.create().map_err(failed)?;
        let found = consumer.fetch_metadata(Some(&name), PATIENCE).map_err(failed)?;
        let partitions = found.topics()[0].partitions().len();
        if partitions == 0 {
            return Ok(None);
        }
        let mut all = TopicPartitionList::new();
        for partition in 0..partitions {
            all.add_partition_offset(&name, partition as i32, Offset::Beginning).map_err(failed)?;
        }
        consumer.assign(&all).map_err(failed)?;
        let (mut got, mut ended) = (vec![], HashSet::new());
        while ended.len() < partitions {
            let message = consumer.poll(PATIENCE);
            match message.ok_or_else(|| Error::fatal("the server sends nothing"))? {
                Ok(m) => got.push((
                    m.partition(),
                    m.offset(),
                    m.key().map(Vec::from),
                    m.payload().map(Vec::from),
                )),
                Err(rdkafka::error::KafkaError::PartitionEOF(p)) => _ = ended.insert(p),
                Err(e) => return Err(failed(e)),
            }
        }
        Ok(Some(got))
    }

    fn write(&self, producer: &Producing, table: &TableDef, row: &Row, delete: bool) {
        let key = (!table.key.is_empty()).then(|| key_json(table, row));
        let value = to_line(table, row);
        let value = (!delete).then_some(value.trim_end().as_bytes());
        self.send(producer, &table.name, None, key.as_ref().map(|k| k.as_bytes()), value);
    }
}

impl Drop for Topics {
    fn drop(&mut self) {
        // Hundreds of topics make a small server slow.
        let consumer: BaseConsumer = client(&self.brokers).create().unwrap();
        let Ok(found) = consumer.fetch_metadata(None, PATIENCE) else { return };
        let beside = format!("_elver_{}", self.prefix);
        let names = found.topics().iter().map(|t| t.name());
        let ours = |n: &&str| n.starts_with(&self.prefix) || n.starts_with(&beside);
        let names: Vec<_> = names.filter(ours).collect();
        if !names.is_empty() {
            let _ = block_on(self.admin.delete_topics(&names, &AdminOptions::new()));
        }
    }
}

pub fn client(brokers: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", brokers).set("allow.auto.create.topics", "false");
    config.set("message.max.bytes", "40000000").set("receive.message.max.bytes", "100000000");
    config
}

pub fn wait_for(mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(60), "waited too long");
        std::thread::sleep(Duration::from_millis(50));
    }
}

pub fn key_json(table: &TableDef, row: &Row) -> String {
    let pair = |k: &String| {
        let i = table.column(k).unwrap();
        format!("{}:{}", json!(k), write_cell(&table.schema.fields[i].ty, &row[i]))
    };
    format!("{{{}}}", table.key.iter().map(pair).collect::<Vec<_>>().join(","))
}

/// Tables as topics with JSON, where a key has the last value it was given.
pub struct Kafka {
    pub brokers: String,
}

impl Harness for Kafka {
    fn command(&self) -> Command {
        Command::new(PROGRAM)
    }
    fn sandbox(&self, _: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Topics::new(&self.brokers)))
    }
    fn differs(&self, check: &str) -> Option<String> {
        match check {
            "the lock is exclusive and dies with its owner" => {
                Some("Kafka lets the newer run in and shuts out the older one".into())
            }
            "merge leaves other columns alone" => {
                Some("a message is replaced as a whole, so such a merge is refused".into())
            }
            _ => None,
        }
    }
}

impl Sandbox for Topics {
    fn source_settings(&self) -> Value {
        let seeded = self.seeded.lock().unwrap();
        self.with(json!({
            "value": "json", "changes": true, "types": seeded.0, "key": seeded.1,
        }))
    }
    fn sink_settings(&self) -> Value {
        self.with(json!({"partitions": 3}))
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        {
            let one = |f: &Field| (f.name.clone(), json!(type_name(&f.ty)));
            let types: Map<_, _> = table.schema.fields.iter().map(one).collect();
            let mut seeded = self.seeded.lock().unwrap();
            seeded.0.insert(table.name.clone(), types.into());
            seeded.1.insert(table.name.clone(), json!(table.key));
        }
        self.create(&table.name, 3, &[]);
        let producer = self.producer();
        rows.iter().for_each(|row| self.write(&producer, table, row, false));
        producer.flush(PATIENCE).map_err(failed)
    }
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        let producer = self.producer();
        for change in changes {
            let (old, new) = change.parts();
            if let Some(old) =
                old.filter(|o| new.is_none_or(|n| table.key_of(o) != table.key_of(n)))
            {
                self.write(&producer, table, old, true);
            }
            if let Some(new) = new {
                self.write(&producer, table, new, false);
            }
        }
        producer.flush(PATIENCE).map_err(failed)
    }
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let Some(all) = self.all(&table.name, true)? else { return Ok(None) };
        let compacted = compacted(self, &table.name);
        let mut rows = HashMap::new();
        for (i, (_, _, key, value)) in all.into_iter().enumerate() {
            let key = if compacted { Ok(key) } else { Err(i) };
            match value {
                Some(value) => _ = rows.insert(key, value),
                None => _ = rows.remove(&key),
            }
        }
        rows_of(table, rows.into_values())
    }
    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        let producer = self.producer();
        let (key, value) = (br#"{"id": 1000000}"#, br#"{"v": "torn"#);
        self.send(&producer, &table.name, None, Some(key), Some(value));
        producer.flush(PATIENCE).map_err(failed)?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        self.expire(&table.name);
        Ok(Staged::Done)
    }
}

pub fn compacted(topics: &Topics, topic: &str) -> bool {
    use rdkafka::admin::ResourceSpecifier;
    let name = topics.full(topic);
    let what = ResourceSpecifier::Topic(&name);
    let found = block_on(topics.admin.describe_configs([&what], &AdminOptions::new())).unwrap();
    let found = found.into_iter().next().unwrap();
    let Ok(found) = found else { return false };
    found.get("cleanup.policy").unwrap().value.as_deref() == Some("compact")
}

/// A key that a value lacks is null, but some value must have it, and none may have others.
pub fn rows_of(
    table: &TableDef,
    values: impl Iterator<Item = Vec<u8>>,
) -> Result<Option<Vec<Row>>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    for value in values {
        let object: HashMap<String, Box<RawValue>> =
            serde_json::from_slice(&value).map_err(failed)?;
        if let Some(name) = object.keys().find(|n| table.column(n).is_none()) {
            return Err(Error::fatal(format!("unexpected key {name:?}")));
        }
        let cell =
            |f: &Field| object.get(&f.name).map_or(Ok(Cell::Null), |v| read_cell(&f.ty, v.get()));
        rows.push(table.schema.fields.iter().map(cell).collect::<Result<Row>>()?);
        seen.extend(object.into_keys());
    }
    match table.schema.fields.iter().find(|f| !rows.is_empty() && !seen.contains(&f.name)) {
        Some(f) => Err(Error::fatal(format!("key {:?} is missing", f.name))),
        None => Ok(Some(rows)),
    }
}
