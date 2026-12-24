use crate::protocol::{self, *};
use crate::{Cancel, LaneWriter, Result};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use serde_json::Value;

/// Entry point of a connector program.
pub trait Connector: Send + Sync {
    fn name(&self) -> &str;
    fn version(&self) -> &str;
    fn source_caps(&self) -> Option<SourceCaps> {
        None
    }
    fn sink_caps(&self) -> Option<SinkCaps> {
        None
    }
    fn source(&self, _config: Value) -> Result<Box<dyn Source>> {
        Err(Error::config(format!("{} cannot be used as a source", self.name())))
    }
    fn sink(&self, _config: Value) -> Result<Box<dyn Sink>> {
        Err(Error::config(format!("{} cannot be used as a sink", self.name())))
    }
}

pub trait Source: Send + Sync {
    fn check(&self, cancel: &Cancel) -> Result<()>;
    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>>;
    /// Fixes one consistent view of the stream. It lasts until the returned value is dropped, and
    /// every partition must read from it.
    fn open(
        &self,
        stream: &StreamId,
        cursor: Option<&str>,
        cancel: &Cancel,
    ) -> Result<Box<dyn Snapshot>>;
}

pub trait Snapshot: Send + Sync {
    /// `None` when no cursor was asked for.
    fn bounds(&self) -> Option<CursorBounds>;
    /// Partitions must be disjoint and together cover exactly the requested window.
    fn plan(&self, spec: &ReadSpec) -> Result<(protocol::Schema, Vec<Partition>)>;
    /// Called concurrently for different partitions. Returning `Ok` promises all rows were sent.
    fn read(
        &self,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()>;
}

pub trait Sink: Send + Sync {
    fn check(&self, cancel: &Cancel) -> Result<()>;
    /// Takes an exclusive lock on the target, held until the returned value is dropped, and
    /// clears staging left by crashed runs. The lock must not outlive this process.
    fn lock(
        &self,
        pipeline: &str,
        stream: &StreamId,
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn Target>>;
}

pub trait Target: Send + Sync {
    /// Read after the lock was taken, never before.
    fn status(&self) -> Result<TargetStatus>;
    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Option<CommitReceipt>>;
    fn prepare(&self, spec: &LoadSpec, schema: SchemaRef) -> Result<()>;
    /// Called concurrently, up to `SinkCaps::max_writers`.
    fn writer(&self, slot: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>>;
    /// Applies staged rows, state and receipt in one atomic step.
    ///
    /// Check the real staged row count against `spec.staged_rows` inside that step. If the outcome
    /// is unknown (say, the connection dropped mid-commit), fail with
    /// [`ErrorClass::CommitUnknown`](crate::ErrorClass::CommitUnknown).
    fn commit(&self, spec: &CommitSpec) -> Result<CommitReceipt>;
    /// Best effort: whatever survives is cleared by the next `lock`.
    fn abort(&self);
}

/// Stages rows where nobody can see them. Dropping it without `finish` discards them.
pub trait StageWriter: Send {
    fn write(&mut self, batch: RecordBatch) -> Result<()>;
    /// Returns the number of rows staged.
    fn finish(self: Box<Self>) -> Result<u64>;
}
