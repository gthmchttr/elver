//! A minimal, strict load driver used to test connectors. The real runner adds planning, retries
//! and persistent state on top of the same sequence.

use elver_protocol::{client::Client, *};
use serde_json::Value;
use std::path::Path;
use std::sync::mpsc::channel;

pub struct Load<'a> {
    pub source: &'a Client,
    pub sink: &'a Client,
    pub stream: StreamId,
    pub run_id: &'a str,
    pub mode: WriteMode,
    pub partitions: u32,
    pub state: Value,
    /// Private directory for lane sockets. Keep it short: socket paths are limited to ~100 bytes.
    pub lanes: &'a Path,
}

fn unexpected<T>(r: Response) -> Result<T> {
    Err(Error::fatal(format!("unexpected response: {r:?}")))
}

pub fn lock(sink: &Client, stream: &StreamId, run_id: &str) -> Result<TargetStatus> {
    let (pipeline, stream) = ("testkit".into(), stream.clone());
    match sink.call(Request::LockTarget { pipeline, stream, run_id: run_id.into() })? {
        Response::Locked(status) => Ok(status),
        other => unexpected(other),
    }
}

/// Needs the lock, which also proves that the run being looked up is no longer active.
pub fn lookup(sink: &Client, run_id: &str, chunk: u32) -> Result<Option<CommitReceipt>> {
    match sink.call(Request::LookupCommit { run_id: run_id.into(), chunk })? {
        Response::Lookup { receipt } => Ok(receipt),
        other => unexpected(other),
    }
}

impl Load<'_> {
    pub fn run(&self) -> Result<CommitReceipt> {
        let result = self.stage().and_then(|rows| self.commit(rows));
        if result.is_err() {
            for side in [self.source, self.sink] {
                let _ = side.call(Request::Cancel);
                let _ = side.call(Request::Abort);
            }
        }
        result
    }

    fn stage(&self) -> Result<u64> {
        // Lock before reading state, and before opening a snapshot that depends on it.
        lock(self.sink, &self.stream, self.run_id)?;
        self.source.call(Request::OpenRead { stream: self.stream.clone(), cursor: None })?;
        let target_partitions = self.partitions;
        let spec = ReadSpec { columns: None, window: None, target_partitions };
        let (schema, partitions) = match self.source.call(Request::PlanRead(spec))? {
            Response::ReadPlan { schema, partitions } => (schema, partitions),
            other => return unexpected(other),
        };
        let spec = LoadSpec { schema, mode: self.mode, key: vec![], dedup_cursor: None };
        self.sink.call(Request::Prepare(spec))?;

        let (tx, rx) = channel();
        let mut expected = 0;
        for partition in partitions {
            let slot = Slot { partition: partition.index, chunk: 0 };
            let lane = LaneSpec::new(self.lanes, &format!("{}-{}", self.run_id, slot.partition))?;
            self.sink.call(Request::BindLane { lane: lane.clone() })?;
            let write = self.sink.send(Request::WriteLane { lane: lane.clone(), slot })?;
            let read = self.source.send(Request::ReadPartition { partition, lane })?;
            for (is_sink, waiting) in [(true, write), (false, read)] {
                let tx = tx.clone();
                std::thread::spawn(move || tx.send((is_sink, waiting.wait())));
                expected += 1;
            }
        }
        let (mut sent, mut staged) = (0, 0);
        // The first failure ends the load; `run` then cancels whatever is still going.
        for (is_sink, reply) in rx.iter().take(expected) {
            match (is_sink, reply?) {
                (true, Response::Written(w)) => staged += w.rows,
                (false, Response::Read { rows }) => sent += rows,
                (_, other) => return unexpected(other),
            }
        }
        if sent != staged {
            return Err(Error::fatal(format!("{sent} rows read but {staged} staged")));
        }
        Ok(staged)
    }

    fn commit(&self, staged_rows: u64) -> Result<CommitReceipt> {
        let spec = CommitSpec { chunk: 0, last: true, staged_rows, state: self.state.clone() };
        match self.sink.call(Request::Commit(spec)) {
            Ok(Response::Committed(receipt)) => Ok(receipt),
            Ok(other) => unexpected(other),
            // Dying during a commit leaves its outcome unknown.
            Err(e) if e.class == ErrorClass::Disconnected => {
                Err(Error::new(ErrorClass::CommitUnknown, e.message))
            }
            Err(e) => Err(e),
        }
    }
}
