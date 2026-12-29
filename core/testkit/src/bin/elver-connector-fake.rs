//! A tiny but honest connector that can be told to fail at any step.
//!
//! Source: generates ids `0..rows`. Sink: keeps a row count and id sum in one JSON file, replaced
//! atomically, with the receipt inside.

use elver_sdk::arrow::array::{AsArray, Int64Array, StringArray};
use elver_sdk::arrow::datatypes::{Int64Type, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{self, *};
use elver_sdk::{
    serve, Cancel, Config, Connector, LaneWriter, Snapshot, Source, StageWriter, Target,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Fault {
    ReadError,
    ReadPanic,
    ReadExit,
    ReadHang,
    WriteError,
    WritePanic,
    WriteExit,
    WriteLoseRow,
    ExitBeforeCommit,
    ExitAfterCommit,
    PanicAfterCommit,
    WrongReceipt,
}

struct Fake;

impl Connector for Fake {
    fn name(&self) -> &str {
        "fake"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let fault = || Setting::optional("fault", SettingKind::Text, "Where to fail").shared();
        let caps = Capabilities {
            source_settings: vec![
                Setting::required("rows", SettingKind::Int, "How many rows to generate").shared(),
                Setting::optional("batch", SettingKind::Int, "Rows per batch")
                    .default(1000)
                    .shared(),
                fault(),
            ],
            sink_settings: vec![
                Setting::required("dir", SettingKind::Text, "Where to keep the totals").shared(),
                Setting::optional("forgets", SettingKind::Bool, "Keep no receipts")
                    .default(false)
                    .shared(),
                fault(),
            ],
            ..Capabilities::default()
        };
        caps.limit(Feature::Cursor, "generated rows never change")
            .limit(Feature::Resume, "generated rows never change")
            .limit(Feature::ReadTogether, "there is only one stream")
            .limit(Feature::Merge, "only totals are kept")
            .limit(Feature::Deletes, "only totals are kept")
            .limit(Feature::Alter, "only totals are kept")
            .limit(Feature::Chunks, "only totals are kept")
            .limit(Feature::CommitTogether, "each target is its own file")
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let config: SourceConfig = parse(config.all()?.clone())?;
        Ok(Box::new(config))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn elver_sdk::Sink>> {
        let config: SinkConfig = parse(config.all()?.clone())?;
        Ok(Box::new(config))
    }
}

fn parse<T: serde::de::DeserializeOwned>(config: serde_json::Value) -> Result<T> {
    serde_json::from_value(config).map_err(|e| Error::config(e.to_string()))
}

#[derive(Clone, Deserialize)]
struct SourceConfig {
    rows: i64,
    batch: i64,
    fault: Option<Fault>,
}

impl Source for SourceConfig {
    fn check(&self, _: &Cancel) -> Result<()> {
        Ok(())
    }
    fn discover(&self, _: &Cancel) -> Result<Vec<StreamInfo>> {
        Ok(vec![StreamInfo {
            id: StreamId { namespace: None, name: "numbers".into() },
            schema: schema(),
            primary_key: vec!["id".into()],
            est_rows: Some(self.rows as u64),
            est_bytes: None,
            filter: None,
            resume: Default::default(),
            loses: None,
        }])
    }
    fn open(&self, _: &OpenSpec, _: &Cancel) -> Result<Box<dyn Snapshot>> {
        Ok(Box::new(self.clone()))
    }
}

fn schema() -> protocol::Schema {
    let id = Field::new("id", ColumnType::Int64, false);
    protocol::Schema { fields: vec![id, Field::new("label", ColumnType::Text, true)] }
}

impl Snapshot for SourceConfig {
    fn plan(&self, _: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let n = i64::from(spec.target_partitions.max(1));
        let part = |i| Partition {
            index: i as u32,
            descriptor: json!([self.rows * i / n, self.rows * (i + 1) / n]),
        };
        let partitions = (0..n).map(part).collect();
        Ok(StreamPlan { schema: schema(), changes: false, key: vec!["id".into()], partitions })
    }
    fn read(
        &self,
        _: usize,
        p: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let (mut at, end): (i64, i64) = parse(p.descriptor.clone())?;
        let mut first = true;
        while at < end {
            let to = (at + self.batch).min(end);
            let labels = (at..to).map(|i| (i % 5 != 0).then(|| format!("row {i}")));
            let ids = Arc::new(Int64Array::from_iter_values(at..to));
            let labels = Arc::new(labels.collect::<StringArray>());
            out.send(&RecordBatch::try_new(schema.clone(), vec![ids, labels]).expect("valid"))?;
            at = to;
            // Fail part-way through, in one partition only.
            if first && p.index == 0 {
                match self.fault {
                    Some(Fault::ReadError) => return Err(Error::fatal("injected read error")),
                    Some(Fault::ReadPanic) => panic!("injected read panic"),
                    Some(Fault::ReadExit) => std::process::abort(),
                    Some(Fault::ReadHang) => loop {
                        cancel.check()?;
                        std::thread::sleep(Duration::from_millis(5));
                    },
                    _ => {}
                }
            }
            first = false;
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize)]
struct SinkConfig {
    dir: PathBuf,
    /// Without receipts it is like a pipe: what arrived is there, but nobody can tell from which run.
    forgets: bool,
    fault: Option<Fault>,
}

/// The whole destination: data and receipts change together, by renaming one file.
#[derive(Clone, Default, Serialize, Deserialize)]
struct Table {
    rows: u64,
    sum: i64,
    receipts: Vec<CommitReceipt>,
}

struct FakeTarget {
    config: SinkConfig,
    path: PathBuf,
    run_id: String,
    mode: Mutex<Option<WriteMode>>,
    staged: Arc<Mutex<HashMap<u32, (u64, i64)>>>,
    _lock: File,
}

impl elver_sdk::Sink for SinkConfig {
    fn check(&self, _: &Cancel) -> Result<()> {
        Ok(self.dir.metadata().map(drop)?)
    }
    fn lock(
        &self,
        _: &str,
        streams: &[StreamId],
        run_id: &str,
        _: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let stream = &streams[0];
        let lock = File::create(self.dir.join(format!("{}.lock", stream.name)))?;
        lock.try_lock()
            .map_err(|e| Error::new(ErrorClass::Transient, format!("target is locked: {e}")))?;
        Ok(Box::new(FakeTarget {
            config: self.clone(),
            path: self.dir.join(format!("{}.json", stream.name)),
            run_id: run_id.into(),
            mode: Mutex::default(),
            staged: Arc::default(),
            _lock: lock,
        }))
    }
}

impl FakeTarget {
    fn load(&self) -> Result<Table> {
        match std::fs::read(&self.path) {
            Ok(b) => serde_json::from_slice(&b).map_err(|e| Error::fatal(e.to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Table::default()),
            Err(e) => Err(e.into()),
        }
    }
}

impl Target for FakeTarget {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let schema = self.path.exists().then(schema);
        let last_commit = self.load()?.receipts.pop();
        Ok(vec![TargetStatus { schema, last_commit, at_most_once: self.config.forgets }])
    }
    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let mut receipts = self.load()?.receipts.into_iter();
        Ok(vec![receipts.find(|r| r.run_id == run_id && r.chunk == chunk)])
    }
    fn prepare(&self, streams: &[StreamLoad], _: &[SchemaRef]) -> Result<()> {
        *self.mode.lock().unwrap() = Some(streams[0].mode);
        Ok(())
    }
    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        let staged = self.staged.clone();
        Ok(Box::new(Writer { slot, staged, fault: self.config.fault, rows: 0, sum: 0 }))
    }
    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let staged = self.staged.lock().unwrap();
        let rows: u64 = staged.values().map(|s| s.0).sum();
        let expected = spec.streams[0].staged_rows;
        if rows != expected {
            return Err(Error::fatal(format!("staging holds {rows}, not {expected}")));
        }
        let mut table = self.load()?;
        if *self.mode.lock().unwrap() == Some(WriteMode::Replace) {
            (table.rows, table.sum) = (0, 0);
        }
        table.rows += rows;
        table.sum += staged.values().map(|s| s.1).sum::<i64>();
        let mut receipts = spec.receipts(&self.run_id);
        if !self.config.forgets {
            table.receipts.extend(receipts.clone());
        }

        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec(&table).expect("serializable"))?;
        File::open(&tmp)?.sync_all()?;
        if self.config.fault == Some(Fault::ExitBeforeCommit) {
            std::process::abort();
        }
        std::fs::rename(&tmp, &self.path)?;
        File::open(&self.config.dir)?.sync_all()?;
        if self.config.fault == Some(Fault::ExitAfterCommit) {
            std::process::abort();
        }
        assert!(self.config.fault != Some(Fault::PanicAfterCommit), "injected commit panic");
        if self.config.fault == Some(Fault::WrongReceipt) {
            receipts[0].rows += 1;
        }
        Ok(receipts)
    }
    fn abort(&self) {
        self.staged.lock().unwrap().clear();
    }
}

struct Writer {
    slot: Slot,
    staged: Arc<Mutex<HashMap<u32, (u64, i64)>>>,
    fault: Option<Fault>,
    rows: u64,
    sum: i64,
}

impl StageWriter for Writer {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.rows += batch.num_rows() as u64;
        self.sum += batch.column(0).as_primitive::<Int64Type>().values().iter().sum::<i64>();
        match self.fault.filter(|_| self.slot.partition == 0) {
            Some(Fault::WriteError) => Err(Error::fatal("injected write error")),
            Some(Fault::WritePanic) => panic!("injected write panic"),
            Some(Fault::WriteExit) => std::process::abort(),
            _ => Ok(()),
        }
    }
    fn finish(self: Box<Self>) -> Result<u64> {
        let lost = u64::from(self.fault == Some(Fault::WriteLoseRow));
        self.staged.lock().unwrap().insert(self.slot.partition, (self.rows - lost, self.sum));
        Ok(self.rows - lost)
    }
}

fn main() -> ExitCode {
    serve(Fake)
}
