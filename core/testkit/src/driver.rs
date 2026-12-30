//! Driving a connector by hand, for the tests of what only one of them does.

use crate::data::{Row, TableDef};
use crate::peer::{Capture, Feed};
use crate::{lock, unexpected, Load};
use elver_protocol::{client::Client, *};
use serde_json::{json, Value};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;
use tempfile::TempDir;

/// Longest a connector may take to say hello.
const PATIENCE: Duration = Duration::from_secs(60);

/// Starts a connector, usually `env!("CARGO_BIN_EXE_…")`, and configures it for one role.
/// `own` holds the settings of single streams.
pub fn start(program: &str, role: Role, config: &Value, own: &[(&str, Value)]) -> Result<Client> {
    let client = Client::spawn(Command::new(program), PATIENCE)?;
    let own = own.iter().map(|(s, v)| StreamSettings { stream: stream(s), settings: v.clone() });
    configure(|r| client.call(r), role, config.clone(), own.collect())?;
    Ok(client)
}

/// In `config`, `storage` stands for the section of that name in a pipeline file.
pub fn configure(
    mut call: impl FnMut(Request) -> Result<Response>,
    role: Role,
    mut config: Value,
    streams: Vec<StreamSettings>,
) -> Result<Response> {
    if let Some(storage) = config.as_object_mut().and_then(|c| c.remove("storage")) {
        let storage = serde_json::from_value(storage).expect("a storage section");
        call(Request::Storage { storage })?;
    }
    call(Request::Configure { role, config, streams })
}

/// A stream without a namespace.
pub fn stream(name: &str) -> StreamId {
    StreamId { namespace: None, name: name.into() }
}

/// A directory for lane sockets.
pub struct Lanes(TempDir);

impl Lanes {
    pub fn new() -> Self {
        // Short, because socket paths are limited to about 100 bytes.
        Self(tempfile::Builder::new().prefix("elv").tempdir().expect("a temporary directory"))
    }
    pub fn path(&self) -> &std::path::Path {
        self.0.path()
    }
    /// A lane that nothing used before. Its token is unique too.
    pub fn next(&self) -> LaneSpec {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = NEXT.fetch_add(1, Relaxed).to_string();
        LaneSpec::new(self.path(), &name).expect("a lane")
    }
}

impl Default for Lanes {
    fn default() -> Self {
        Self::new()
    }
}

pub fn discover(source: &Client) -> Result<Vec<StreamInfo>> {
    match source.call(Request::Discover)? {
        Response::Streams { streams } => Ok(streams),
        other => unexpected(other),
    }
}

/// Opens these streams, all with the same cursor.
pub fn open(
    source: &Client,
    streams: &[StreamId],
    cursor: Option<&str>,
    mode: ReadMode,
) -> Result<Vec<Option<CursorBounds>>> {
    let open = |s: &StreamId| StreamOpen {
        stream: s.clone(),
        cursor: cursor.map(Into::into),
        repeats: false,
    };
    let streams = streams.iter().map(open).collect();
    match source.call(Request::OpenRead(OpenSpec { streams, mode }))? {
        Response::ReadOpened(opened) => Ok(opened.cursors),
        other => unexpected(other),
    }
}

/// All columns and rows, no bad ones allowed.
pub fn spec(partitions: u32) -> ReadSpec {
    ReadSpec {
        columns: None,
        window: None,
        target_partitions: partitions,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    }
}

/// `stream` is the place among the streams that were opened.
pub fn plan(source: &Client, stream: u32, spec: ReadSpec) -> Result<StreamPlan> {
    match source.call(Request::PlanRead { stream, spec })? {
        Response::ReadPlan(plan) => Ok(plan),
        other => unexpected(other),
    }
}

/// Reads one partition of a planned stream. `schema` is the plan's lane schema.
pub fn read_partition(
    source: &Client,
    stream: u32,
    partition: Partition,
    schema: &Schema,
) -> Result<(Vec<Row>, Rejected)> {
    let lanes = Lanes::new();
    let lane = lanes.next();
    let capture = Capture::bind(&lane)?;
    let waiting = source.send(Request::ReadPartition { stream, partition, lane })?;
    let mut early = None;
    let got = capture
        .accept(|| {
            early = waiting.wait_timeout(Duration::ZERO);
            early.as_ref().and_then(|r| r.as_ref().err().cloned())
        })
        .and_then(|s| capture.read(s, schema));
    let reply = match early {
        Some(reply) => reply,
        None => waiting.wait(),
    };
    match reply? {
        Response::Read { rejected, .. } => Ok((got?, rejected)),
        other => unexpected(other),
    }
}

/// Reads every partition of a planned stream, as many at once as the connector allows. Rows come
/// in the order of the partitions.
pub fn read(source: &Client, stream: u32, plan: &StreamPlan) -> Result<(Vec<Row>, Rejected)> {
    let schema = plan.lane_schema()?;
    let at_once = source.info.capabilities.max_readers.unwrap_or(u32::MAX).max(1);
    let (mut rows, mut all) = (vec![], Rejected::default());
    for group in plan.partitions.chunks(at_once as usize) {
        std::thread::scope(|scope| {
            let one = |p: Partition| read_partition(source, stream, p, &schema);
            let parts: Vec<_> =
                group.iter().cloned().map(|p| scope.spawn(move || one(p))).collect();
            for part in parts {
                let (more, rejected) = part.join().expect("a reader thread")?;
                rows.extend(more);
                all.count += rejected.count;
                all.samples.extend(rejected.samples);
            }
            Ok::<_, Error>(())
        })?;
    }
    Ok((rows, all))
}

pub fn finish(source: &Client) -> Result<ReadEnd> {
    match source.call(Request::FinishRead)? {
        Response::ReadFinished(end) => Ok(end),
        other => unexpected(other),
    }
}

/// A whole read of one stream.
#[derive(Debug)]
pub struct Got {
    pub schema: Schema,
    pub rows: Vec<Row>,
    pub rejected: Rejected,
    pub end: ReadEnd,
    pub partitions: usize,
}

/// Reads the first open stream as planned, and finishes the read.
pub fn read_to_end(source: &Client, plan: StreamPlan) -> Result<Got> {
    let (rows, rejected) = read(source, 0, &plan)?;
    let end = finish(source)?;
    let partitions = plan.partitions.len();
    Ok(Got { schema: plan.schema, rows, rejected, end, partitions })
}

/// One stream as a whole table, from a source that has nothing open.
pub fn read_table(source: &Client, name: &str, partitions: u32, max_rejected: u64) -> Result<Got> {
    open(source, &[stream(name)], None, ReadMode::Table)?;
    let plan = plan(source, 0, ReadSpec { max_rejected, ..spec(partitions) })?;
    read_to_end(source, plan)
}

/// What a stream has since `position`. `repeats` as in [`StreamOpen`].
pub fn resume(
    source: &Client,
    name: &str,
    position: Option<Value>,
    max_rows: Option<u64>,
    repeats: bool,
) -> Result<Got> {
    let streams = vec![StreamOpen { stream: stream(name), cursor: None, repeats }];
    let mode = ReadMode::Resume { position, max_rows };
    source.call(Request::OpenRead(OpenSpec { streams, mode }))?;
    read_to_end(source, plan(source, 0, spec(3))?)
}

/// A bad row: its source, line, column, content and header.
pub type BadRow = (String, Option<i64>, String, String, String);

/// Reads a table with bad rows kept: how many rows were good, and the bad ones, sorted.
pub fn bad_rows(
    source: &Client,
    name: &str,
    columns: Option<&[&str]>,
    required: &[&str],
) -> Result<(usize, Vec<BadRow>)> {
    open(source, &[stream(name)], None, ReadMode::Table)?;
    let list = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
    let spec = ReadSpec {
        columns: columns.map(list),
        max_rejected: u64::MAX,
        required: list(required),
        keep_rejected: true,
        ..spec(2)
    };
    let plan = plan(source, 0, spec)?;
    let good = read_to_end(source, plan)?.rows.len();
    let lanes = Lanes::new();
    let tuple = |k: crate::errors::Kept| {
        let text = Option::unwrap_or_default;
        (text(k.source), k.line, text(k.column), text(k.raw), text(k.header))
    };
    let mut rows: Vec<_> =
        crate::errors::kept(source, lanes.path())?.into_iter().map(tuple).collect();
    rows.sort();
    Ok((good, rows))
}

/// Loads tables from a source into a sink as they are, as the runner would.
pub fn copy(
    source: &Client,
    sink: &Client,
    names: &[&str],
    mode: WriteMode,
    run_id: &str,
    partitions: u32,
) -> Result<()> {
    let streams: Vec<_> = names.iter().map(|n| stream(n)).collect();
    let lanes = Lanes::new();
    let load = Load {
        source,
        sink,
        streams: &streams,
        run_id,
        mode,
        resume: None,
        partitions,
        max_rejected: 0,
        lanes: lanes.path(),
    };
    load.run().map(drop)
}

/// How a table is loaded, given what the sink found when it locked the target.
pub fn stream_load(table: &TableDef, mode: WriteMode, status: &TargetStatus) -> Result<StreamLoad> {
    let alter = match &status.schema {
        Some(existing) => table.schema.changes_for(existing)?,
        None => vec![],
    };
    Ok(StreamLoad {
        schema: table.schema.clone(),
        mode,
        key: table.key.clone(),
        changes: false,
        alter,
        dedup_cursor: None,
        errors: false,
        chunks: true,
    })
}

/// A load of one stream, step by step, in the way of one run.
pub struct Loader {
    pub client: Client,
    run: String,
    lanes: Lanes,
    partitions: std::cell::Cell<u32>,
}

impl Loader {
    /// Locks the target on a configured sink.
    pub fn lock(sink: Client, name: &str, run: &str) -> Result<(Self, TargetStatus)> {
        let status = lock(&sink, &[stream(name)], run)?.remove(0);
        let (run, lanes) = (run.into(), Lanes::new());
        Ok((Self { client: sink, run, lanes, partitions: Default::default() }, status))
    }

    /// For any number of chunks.
    pub fn prepare(&self, table: &TableDef, mode: WriteMode, status: &TargetStatus) -> Result<()> {
        self.prepare_for(table, mode, status, true)
    }

    fn prepare_for(
        &self,
        table: &TableDef,
        mode: WriteMode,
        status: &TargetStatus,
        chunks: bool,
    ) -> Result<()> {
        let streams = vec![StreamLoad { chunks, ..stream_load(table, mode, status)? }];
        self.client.call(Request::Prepare { streams }).map(drop)
    }

    /// Writes one lane of a chunk. Every lane is a partition of its own.
    pub fn write(&self, table: &TableDef, chunk: u32, rows: &[Row]) -> Result<()> {
        let partition = self.partitions.replace(self.partitions.get() + 1);
        let lane = self.lanes.next();
        self.client.call(Request::BindLane { lane: lane.clone() })?;
        let slot = Slot { stream: 0, partition, chunk };
        let waiting = self.client.send(Request::WriteLane { lane: lane.clone(), slot })?;
        let fed = Feed::connect(&lane, &table.schema).and_then(|mut feed| {
            feed.send(rows)?;
            feed.finish()
        });
        // The sink's reason for refusing says more than our broken pipe.
        waiting.wait()?;
        fed.map(drop)
    }

    pub fn send_commit(&self, chunk: u32, last: bool, rows: usize) -> Result<client::InFlight> {
        let state = json!({"run": self.run});
        let streams = vec![StreamCommit { staged_rows: rows as u64, state }];
        self.client.send(Request::Commit(CommitSpec { chunk, last, streams }))
    }

    pub fn commit(&self, chunk: u32, last: bool, rows: usize) -> Result<()> {
        self.send_commit(chunk, last, rows)?.wait().map(drop)
    }
}

/// One whole load into a configured sink.
pub fn load(
    sink: Client,
    run: &str,
    mode: WriteMode,
    table: &TableDef,
    rows: &[Row],
) -> Result<()> {
    let (loader, status) = Loader::lock(sink, &table.name, run)?;
    loader.prepare_for(table, mode, &status, false)?;
    loader.write(table, 0, rows)?;
    loader.commit(0, true, rows.len())
}
