//! Testing connectors from the outside: the [`conformance`] suite that judges them, and [`Load`],
//! a minimal, strict load driver. The real runner adds retries, chunking and persistent state on
//! top of the same sequence. A connector's own tests take [`driver`] for single steps, [`files`] if
//! it is for files, and [`text`] and [`json`](mod@json) to write and read values.

pub mod conformance;
pub mod data;
pub mod driver;
pub mod errors;
pub mod files;
pub mod json;
pub mod peer;
pub mod text;

use elver_protocol::{client::Client, *};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::mpsc::channel;

pub struct Load<'a> {
    pub source: &'a Client,
    pub sink: &'a Client,
    /// Read from one consistent view and committed together.
    pub streams: &'a [StreamId],
    pub run_id: &'a str,
    pub mode: WriteMode,
    /// Continue from the position stored in the destination, at most this many rows.
    /// `None` reads whole tables.
    pub resume: Option<Option<u64>>,
    pub partitions: u32,
    pub max_rejected: u64,
    /// Private directory for lane sockets. Keep it short: socket paths are limited to ~100 bytes.
    pub lanes: &'a Path,
}

#[derive(Debug)]
pub struct Loaded {
    pub receipts: Vec<CommitReceipt>,
    pub rejected: Rejected,
    pub more: bool,
}

fn unexpected<T>(r: Response) -> Result<T> {
    Err(Error::fatal(format!("unexpected response: {r:?}")))
}

pub fn lock(sink: &Client, streams: &[StreamId], run_id: &str) -> Result<Vec<TargetStatus>> {
    let (pipeline, streams) = ("testkit".into(), streams.to_vec());
    match sink.call(Request::LockTarget {
        pipeline,
        streams,
        run_id: run_id.into(),
        at_most_once: true,
    })? {
        Response::Locked { streams } => Ok(streams),
        other => unexpected(other),
    }
}

/// Needs the lock, which also proves that the run being looked up is no longer active.
pub fn lookup(sink: &Client, run_id: &str, chunk: u32) -> Result<Option<Vec<CommitReceipt>>> {
    match sink.call(Request::LookupCommit { run_id: run_id.into(), chunk })? {
        Response::Lookup { receipts } => Ok(receipts),
        other => unexpected(other),
    }
}

impl Load<'_> {
    pub fn run(&self) -> Result<Loaded> {
        let result = self.attempt();
        if result.is_err() {
            for side in [self.source, self.sink] {
                let _ = side.call(Request::Cancel);
                let _ = side.call(Request::Abort);
            }
        }
        result
    }

    fn attempt(&self) -> Result<Loaded> {
        // Lock before reading state, and before opening a view that depends on it.
        let status = lock(self.sink, self.streams, self.run_id)?;
        let mode = match self.resume {
            None => ReadMode::Table,
            Some(max_rows) => {
                let last = status[0].last_commit.as_ref();
                let position = last.map(|c| c.state["position"].clone());
                if let Some(position) = position.clone() {
                    // The previous run may have died between its commit and this.
                    self.source.call(Request::Acknowledge { position })?;
                }
                ReadMode::Resume { position, max_rows }
            }
        };
        let open = |s: &StreamId| StreamOpen { stream: s.clone(), cursor: None, repeats: false };
        let streams = self.streams.iter().map(open).collect();
        self.source.call(Request::OpenRead(OpenSpec { streams, mode }))?;

        let mut plans = vec![];
        for stream in 0..self.streams.len() as u32 {
            let target_partitions = self.partitions;
            let max_rejected = self.max_rejected;
            let spec = ReadSpec { max_rejected, ..driver::spec(target_partitions) };
            match self.source.call(Request::PlanRead { stream, spec })? {
                Response::ReadPlan(plan) => plans.push(plan),
                other => return unexpected(other),
            }
        }
        let mut loads = vec![];
        for (plan, target) in plans.iter().zip(&status) {
            let alter = match &target.schema {
                Some(existing) => plan.schema.changes_for(existing)?,
                None => vec![],
            };
            let (schema, key) = (plan.schema.clone(), plan.key.clone());
            let (mode, changes) = (self.mode, plan.changes);
            loads.push(StreamLoad {
                schema,
                mode,
                key,
                changes,
                alter,
                dedup_cursor: None,
                errors: false,
                chunks: false,
            });
        }
        self.sink.call(Request::Prepare { streams: loads })?;

        let (staged, rejected) = self.move_rows(plans)?;
        let end = match self.source.call(Request::FinishRead)? {
            Response::ReadFinished(end) => end,
            other => return unexpected(other),
        };
        let state = json!({"by": self.run_id, "position": end.position});
        let receipts = self.commit(staged, state)?;
        if let Some(position) = end.position {
            self.source.call(Request::Acknowledge { position })?;
        }
        Ok(Loaded { receipts, rejected, more: end.more })
    }

    /// Returns the rows staged for each stream.
    fn move_rows(&self, plans: Vec<StreamPlan>) -> Result<(Vec<u64>, Rejected)> {
        let (tx, rx) = channel();
        let (mut sent, mut staged) = (vec![0; plans.len()], vec![0; plans.len()]);
        let mut expected = 0;
        for (stream, plan) in (0..).zip(plans) {
            for partition in plan.partitions {
                let slot = Slot { stream, partition: partition.index, chunk: 0 };
                let name = format!("{}-{stream}-{}", self.run_id, slot.partition);
                let lane = LaneSpec::new(self.lanes, &name)?;
                self.sink.call(Request::BindLane { lane: lane.clone() })?;
                let write = self.sink.send(Request::WriteLane { lane: lane.clone(), slot })?;
                let read = Request::ReadPartition { stream, partition, lane };
                let read = self.source.send(read)?;
                for waiting in [write, read] {
                    let tx = tx.clone();
                    std::thread::spawn(move || {
                        let _ = tx.send((stream as usize, waiting.wait()));
                    });
                    expected += 1;
                }
            }
        }
        let mut all = Rejected::default();
        // The first failure ends the load; `run` then cancels whatever is still going.
        for (stream, reply) in rx.iter().take(expected) {
            match reply? {
                Response::Written(w) => staged[stream] += w.rows,
                Response::Read { rows, rejected } => {
                    sent[stream] += rows;
                    all.count += rejected.count;
                    all.samples.extend(rejected.samples);
                }
                other => return unexpected(other),
            }
        }
        if sent != staged {
            return Err(Error::fatal(format!("{sent:?} rows read but {staged:?} staged")));
        }
        Ok((staged, all))
    }

    fn commit(&self, staged: Vec<u64>, state: Value) -> Result<Vec<CommitReceipt>> {
        let stream = |staged_rows| StreamCommit { staged_rows, state: state.clone() };
        let streams = staged.into_iter().map(stream).collect();
        match self.sink.call(Request::Commit(CommitSpec { chunk: 0, last: true, streams })) {
            Ok(Response::Committed { receipts }) => Ok(receipts),
            Ok(other) => unexpected(other),
            // Dying during a commit leaves its outcome unknown.
            Err(e) if e.class == ErrorClass::Disconnected => {
                Err(Error::new(ErrorClass::CommitUnknown, e.message))
            }
            Err(e) => Err(e),
        }
    }
}
