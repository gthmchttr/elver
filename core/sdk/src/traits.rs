use crate::protocol::*;
use crate::{Cancel, Config, LaneWriter, Result};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use serde_json::Value;

/// Entry point of a connector program. One connector is both the source and the sink for its
/// system, and supports every [`Feature`] unless that system makes it impossible.
pub trait Connector: Send + Sync {
    fn name(&self) -> &str;
    fn version(&self) -> &str;
    fn capabilities(&self) -> Capabilities;
    /// `config` has been validated against `source_settings`, with defaults filled in. Take what
    /// single streams may have for themselves from [`Config::each`].
    fn source(&self, config: &Config) -> Result<Box<dyn Source>>;
    /// `config` has been validated against `sink_settings`, with defaults filled in.
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>>;
    /// A sink for rejected rows, configured like the one for the data beside it. Only needed if a
    /// sink may have a place for just one stream.
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        self.sink(config)
    }
    /// Reads what [`errors`](Self::errors) or the sink has saved. `config` has those settings of
    /// the sink that `source_settings` has too, and defaults for the others.
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        self.source(config)
    }
}

pub trait Source: Send + Sync {
    fn check(&self, cancel: &Cancel) -> Result<()>;
    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>>;
    /// Fixes one consistent view of all requested streams. It lasts until the returned value is
    /// dropped, and every partition must read from it. If the position is too old to continue
    /// from, fail with [`ErrorClass::PositionLost`](crate::ErrorClass::PositionLost).
    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>>;
    /// The destination has committed everything up to `position`, so it may be released: advance a
    /// replication slot, delete queue messages. Must be safe to repeat, and to be given an older
    /// position than last time.
    fn acknowledge(&self, _position: &Value, _cancel: &Cancel) -> Result<()> {
        Ok(())
    }
}

/// `stream` is always an index into [`OpenSpec::streams`].
pub trait Snapshot: Send + Sync {
    /// `None` when no cursor was asked for.
    fn bounds(&self, _stream: usize) -> Option<CursorBounds> {
        None
    }
    /// Partitions must be disjoint and together cover exactly the requested window.
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan>;
    /// Called concurrently for different partitions. Returning `Ok` promises every row was either
    /// sent or passed to [`LaneWriter::reject`]. Build batches with `schema`, which includes the
    /// two extra columns if the plan said `changes`.
    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()>;
    /// Called once all partitions were read. A resumed read must return its new position.
    fn finish(&self) -> Result<ReadEnd> {
        Ok(ReadEnd::default())
    }
}

pub trait Sink: Send + Sync {
    fn check(&self, cancel: &Cancel) -> Result<()>;
    /// Takes an exclusive lock on every target, always in the same order to avoid deadlocks, held
    /// until the returned value is dropped, and clears staging left by crashed runs. The lock must
    /// not outlive this process.
    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn Target>>;
    /// Lets go of what it kept open to be faster at the next `lock`: after an abort there may be
    /// none for a while.
    fn release(&self) {}
}

/// One or more locked targets that commit together. `Slot::stream` and every list follow the order
/// given to [`Sink::lock`].
pub trait Target: Send + Sync {
    /// Read after the lock was taken, never before.
    fn status(&self) -> Result<Vec<TargetStatus>>;
    /// The stored receipt of each target, if it has one for this chunk. All but the newest may have
    /// lost their state, and very old ones may be gone. Never called for a target that commits
    /// [at most once](TargetStatus::at_most_once).
    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>>;
    /// `schemas` are the exact batches each target's writers will receive. Apply
    /// [`StreamLoad::alter`] here only if it cannot be part of the commit.
    fn prepare(&self, streams: &[StreamLoad], schemas: &[SchemaRef]) -> Result<()>;
    /// Called concurrently, up to [`Capabilities::max_writers`].
    fn writer(&self, slot: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>>;
    /// Applies staged rows, state and receipts of all targets in one atomic step. Store and return
    /// exactly [`CommitSpec::receipts`].
    ///
    /// Check each real staged row count against `staged_rows` inside that step. If the outcome
    /// is unknown (say, the connection dropped mid-commit), fail with
    /// [`ErrorClass::CommitUnknown`](crate::ErrorClass::CommitUnknown).
    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>>;
    /// Best effort: whatever survives is cleared by the next `lock`.
    fn abort(&self);
}

/// Stages rows where nobody can see them. Dropping it without `finish` discards them.
pub trait StageWriter: Send {
    fn write(&mut self, batch: RecordBatch) -> Result<()>;
    /// Returns the number of rows staged.
    fn finish(self: Box<Self>) -> Result<u64>;
}
