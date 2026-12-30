//! Drives a connector the way the runner does, one step at a time, so a check can act in between.

use super::{ensure, Ctx, Harness, MARK};
use crate::data::{Row, TableDef};
use crate::driver::configure;
use crate::peer::{Capture, Feed};
use elver_protocol::{client::Client, *};
use serde_json::{json, Value};
use std::fs::OpenOptions;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

/// Longest a well-behaved connector may take to answer anything in these tests.
pub const LIMIT: Duration = Duration::from_secs(20);

pub fn hello(harness: &dyn Harness) -> Result<ConnectorInfo> {
    let mut command = harness.command();
    command.stderr(std::process::Stdio::null());
    Ok(Client::spawn(command, LIMIT)?.info.clone())
}

/// A connector process.
pub struct Conn {
    pub client: Client,
    dir: std::path::PathBuf,
    lanes: AtomicU32,
}

impl Conn {
    pub fn spawn(ctx: &Ctx) -> Result<Self> {
        let log = OpenOptions::new().create(true).append(true).open(ctx.dir.join("stderr.log"))?;
        let mut command = ctx.harness.command();
        command.env(MARK, &ctx.mark).stderr(log);
        let client = Client::spawn(command, LIMIT)?;
        // Each process gets its own range of lane names.
        static SPAWNED: AtomicU32 = AtomicU32::new(0);
        let lanes = AtomicU32::new(SPAWNED.fetch_add(1, Relaxed) << 16);
        Ok(Self { client, dir: ctx.dir.clone(), lanes })
    }

    pub fn source(ctx: &Ctx) -> Result<Self> {
        Self::source_with(ctx, vec![])
    }

    /// With settings of single streams.
    pub fn source_with(ctx: &Ctx, streams: Vec<StreamSettings>) -> Result<Self> {
        let conn = Self::spawn(ctx)?;
        let config = ctx.sandbox.source_settings();
        configure(|r| conn.call(r), Role::Source, config, streams)?;
        Ok(conn)
    }

    pub fn sink(ctx: &Ctx) -> Result<Self> {
        let conn = Self::spawn(ctx)?;
        let config = ctx.sandbox.sink_settings();
        configure(|r| conn.call(r), Role::Sink, config, vec![])?;
        Ok(conn)
    }

    pub fn wait(&self, waiting: client::InFlight) -> Result<Response> {
        waiting.wait_timeout(LIMIT).unwrap_or_else(|| {
            self.client.kill();
            Err(Error::fatal(format!("the connector did not answer within {LIMIT:?}")))
        })
    }

    pub fn call(&self, request: Request) -> Result<Response> {
        self.wait(self.client.send(request)?)
    }

    pub fn lane(&self) -> Result<LaneSpec> {
        Ok(LaneSpec::new(&self.dir, &format!("{}", self.lanes.fetch_add(1, Relaxed)))?)
    }
}

fn unexpected<T>(r: Response) -> Result<T> {
    Err(Error::fatal(format!("unexpected response: {r:?}")))
}

pub use crate::driver::{spec as read_spec, stream as stream_id};

/// What to load into one target.
pub struct Put {
    pub table: TableDef,
    pub mode: WriteMode,
    pub changes: bool,
    pub dedup: Option<String>,
    /// Lanes, each a list of batches. Change rows end with the deleted flag and the sequence.
    pub lanes: Vec<Vec<Vec<Row>>>,
}

impl Put {
    pub fn new(table: &TableDef, mode: WriteMode, rows: Vec<Row>) -> Self {
        let table = table.clone();
        Self { table, mode, changes: false, dedup: None, lanes: vec![vec![rows]] }
    }
    pub fn changes(mut self) -> Self {
        self.changes = true;
        self
    }
    pub fn lanes(mut self, lanes: Vec<Vec<Vec<Row>>>) -> Self {
        self.lanes = lanes;
        self
    }
    pub fn lane_schema(&self) -> Result<Schema> {
        lane_schema(&self.table.schema, &self.table.key, self.changes)
    }
    pub fn rows(&self) -> u64 {
        self.lanes.iter().flatten().map(|b| b.len() as u64).sum()
    }
}

pub fn lock(sink: &Conn, names: &[&str], run_id: &str) -> Result<Vec<TargetStatus>> {
    lock_for("conformance", sink, names, run_id)
}

pub fn lock_for(
    pipeline: &str,
    sink: &Conn,
    names: &[&str],
    run_id: &str,
) -> Result<Vec<TargetStatus>> {
    let streams = names.iter().map(|n| stream_id(n)).collect();
    let request = Request::LockTarget {
        pipeline: pipeline.into(),
        streams,
        run_id: run_id.into(),
        at_most_once: true,
    };
    match sink.call(request)? {
        Response::Locked { streams } => Ok(streams),
        other => unexpected(other),
    }
}

/// Retries while the previous holder's lock is still being noticed as gone.
pub fn lock_after_crash(sink: &Conn, names: &[&str], run_id: &str) -> Result<Vec<TargetStatus>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match lock(sink, names, run_id) {
            Err(e) if e.class == ErrorClass::Transient => {
                ensure!(std::time::Instant::now() < deadline, "the lock outlived its process: {e}");
                std::thread::sleep(Duration::from_millis(5));
            }
            other => return other,
        }
    }
}

pub fn prepare(sink: &Conn, puts: &[Put], status: &[TargetStatus]) -> Result<()> {
    let mut loads = vec![];
    for (put, target) in puts.iter().zip(status) {
        let alter = match &target.schema {
            Some(existing) => put.table.schema.changes_for(existing)?,
            None => vec![],
        };
        loads.push(StreamLoad {
            schema: put.table.schema.clone(),
            mode: put.mode,
            key: put.table.key.clone(),
            changes: put.changes,
            alter,
            dedup_cursor: put.dedup.clone(),
            errors: false,
            chunks: true,
        });
    }
    sink.call(Request::Prepare { streams: loads }).map(drop)
}

/// Binds a lane and tells the sink to write it.
pub fn open_lane(sink: &Conn, slot: Slot) -> Result<(LaneSpec, client::InFlight)> {
    let lane = sink.lane()?;
    sink.call(Request::BindLane { lane: lane.clone() })?;
    let waiting = sink.client.send(Request::WriteLane { lane: lane.clone(), slot })?;
    Ok((lane, waiting))
}

/// Sends one lane's batches and returns the rows the sink says it staged.
pub fn write_lane(sink: &Conn, slot: Slot, schema: &Schema, batches: &[Vec<Row>]) -> Result<u64> {
    let (lane, waiting) = open_lane(sink, slot)?;
    let sent = (|| {
        let mut feed = Feed::connect(&lane, schema)?;
        batches.iter().try_for_each(|b| feed.send(b))?;
        feed.finish()
    })();
    // The sink's reason for refusing says more than our broken pipe.
    match sink.wait(waiting)? {
        Response::Written(w) => {
            let sent = sent?;
            ensure!(w.rows == sent, "{sent} rows sent but {} reported as staged", w.rows);
            Ok(w.rows)
        }
        other => unexpected(other),
    }
}

pub fn write_all(sink: &Conn, puts: &[Put], chunk: u32) -> Result<Vec<u64>> {
    let mut staged = vec![];
    for (stream, put) in (0..).zip(puts) {
        let schema = put.lane_schema()?;
        let mut rows = 0;
        for (partition, batches) in (0..).zip(&put.lanes) {
            rows += write_lane(sink, Slot { stream, partition, chunk }, &schema, batches)?;
        }
        staged.push(rows);
    }
    Ok(staged)
}

pub fn commit_spec(chunk: u32, last: bool, staged: &[u64], state: &Value) -> CommitSpec {
    let stream =
        |staged_rows: &u64| StreamCommit { staged_rows: *staged_rows, state: state.clone() };
    CommitSpec { chunk, last, streams: staged.iter().map(stream).collect() }
}

/// Commits and checks the receipts say exactly what was asked.
pub fn commit(sink: &Conn, run_id: &str, spec: CommitSpec) -> Result<Vec<CommitReceipt>> {
    let expected = spec.receipts(run_id);
    match sink.call(Request::Commit(spec))? {
        Response::Committed { receipts } => {
            ensure!(receipts == expected, "commit returned {receipts:?}, expected {expected:?}");
            Ok(receipts)
        }
        other => unexpected(other),
    }
}

/// Whether this target keeps no receipts.
pub fn at_most_once(ctx: &Ctx, name: &str) -> Result<bool> {
    Ok(lock(&Conn::sink(ctx)?, &[name], "look")?[0].at_most_once)
}

pub fn lookup(sink: &Conn, run_id: &str, chunk: u32) -> Result<Option<Vec<CommitReceipt>>> {
    match sink.call(Request::LookupCommit { run_id: run_id.into(), chunk })? {
        Response::Lookup { receipts } => Ok(receipts),
        other => unexpected(other),
    }
}

/// Lock, prepare, write and commit in one new process, as one whole load.
pub fn load(ctx: &Ctx, run_id: &str, puts: &[Put]) -> Result<Vec<CommitReceipt>> {
    load_with(&Conn::sink(ctx)?, run_id, puts)
}

pub fn load_with(sink: &Conn, run_id: &str, puts: &[Put]) -> Result<Vec<CommitReceipt>> {
    let names: Vec<_> = puts.iter().map(|p| p.table.name.as_str()).collect();
    let status = lock(sink, &names, run_id)?;
    prepare(sink, puts, &status)?;
    let staged = write_all(sink, puts, 0)?;
    for (put, rows) in puts.iter().zip(&staged) {
        ensure!(*rows == put.rows(), "{} rows sent, {rows} staged", put.rows());
    }
    commit(sink, run_id, commit_spec(0, true, &staged, &json!({"run": run_id})))
}

/// The streams of an open read, found by name in what the source discovers.
pub fn open(
    source: &Conn,
    tables: &[&TableDef],
    cursor: Option<&str>,
    mode: ReadMode,
) -> Result<Vec<Option<CursorBounds>>> {
    let found = discover(source)?;
    let mut streams = vec![];
    for table in tables {
        let info = found.iter().find(|s| s.id.name == table.name);
        ensure!(info.is_some(), "discover does not list {:?}", table.name);
        let stream = info.map(|s| s.id.clone()).unwrap_or_else(|| stream_id(&table.name));
        streams.push(StreamOpen { stream, cursor: cursor.map(String::from), repeats: false });
    }
    match source.call(Request::OpenRead(OpenSpec { streams, mode }))? {
        Response::ReadOpened(opened) => Ok(opened.cursors),
        other => unexpected(other),
    }
}

pub fn discover(source: &Conn) -> Result<Vec<StreamInfo>> {
    match source.call(Request::Discover)? {
        Response::Streams { streams } => Ok(streams),
        other => unexpected(other),
    }
}

pub fn plan(source: &Conn, stream: u32, spec: ReadSpec) -> Result<StreamPlan> {
    match source.call(Request::PlanRead { stream, spec })? {
        Response::ReadPlan(plan) => {
            let mut seen: Vec<_> = plan.partitions.iter().map(|p| p.index).collect();
            seen.sort_unstable();
            seen.dedup();
            ensure!(seen.len() == plan.partitions.len(), "partition numbers repeat");
            Ok(plan)
        }
        other => unexpected(other),
    }
}

/// Reads one partition into the test sink.
pub fn read_partition(
    source: &Conn,
    stream: u32,
    partition: Partition,
    schema: &Schema,
) -> Result<(Vec<Row>, Rejected)> {
    let lane = source.lane()?;
    let capture = Capture::bind(&lane)?;
    let waiting = source.client.send(Request::ReadPartition { stream, partition, lane })?;
    let mut early = None;
    let rows = capture
        .accept(|| {
            early = waiting.wait_timeout(Duration::ZERO);
            // An error before connecting is the end; a success may still have data queued.
            early.as_ref().and_then(|r| r.as_ref().err().cloned())
        })
        .and_then(|stream| capture.read(stream, schema));
    let reply = match early {
        Some(reply) => reply,
        None => source.wait(waiting),
    };
    match reply? {
        Response::Read { rows: sent, rejected } => {
            let rows = rows?;
            ensure!(sent == rows.len() as u64, "{sent} rows reported, {} sent", rows.len());
            Ok((rows, rejected))
        }
        other => unexpected(other),
    }
}

/// Reads all partitions at once, as far as the connector allows.
pub fn read_partitions(
    source: &Conn,
    stream: u32,
    plan: &StreamPlan,
) -> Result<(Vec<Vec<Row>>, Rejected)> {
    let schema = plan.lane_schema()?;
    let at_once = source.client.info.capabilities.max_readers.unwrap_or(u32::MAX).max(1);
    let (mut parts, mut rejected) = (vec![], Rejected::default());
    for group in plan.partitions.chunks(at_once as usize) {
        let results: Vec<_> = std::thread::scope(|scope| {
            let running: Vec<_> = group
                .iter()
                .map(|p| scope.spawn(|| read_partition(source, stream, p.clone(), &schema)))
                .collect();
            running.into_iter().map(|t| t.join().expect("reader thread")).collect()
        });
        for result in results {
            let (rows, more) = result?;
            parts.push(rows);
            rejected.count += more.count;
            rejected.samples.extend(more.samples);
        }
    }
    Ok((parts, rejected))
}

/// The rows rejected so far, as the errors schema has them.
pub fn read_rejected(source: &Conn, stream: u32) -> Result<Vec<Row>> {
    let lane = source.lane()?;
    let capture = Capture::bind(&lane)?;
    let request = Request::ReadRejected { stream, lane, run_id: "r".into() };
    let reply = source.client.send(request)?;
    let rows = capture.read(capture.accept(|| None)?, &errors_schema())?;
    match source.wait(reply)? {
        Response::Read { .. } => Ok(rows),
        other => unexpected(other),
    }
}

pub fn finish(source: &Conn) -> Result<ReadEnd> {
    match source.call(Request::FinishRead)? {
        Response::ReadFinished(end) => Ok(end),
        other => unexpected(other),
    }
}
