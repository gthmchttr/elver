use crate::{Error, Schema};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub major: u32,
    pub minor: u32,
}

impl Version {
    /// The version both sides can speak, if any.
    pub fn negotiate(self, other: Self) -> Option<Self> {
        (self.major == other.major)
            .then(|| Self { major: self.major, minor: self.minor.min(other.minor) })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestEnvelope {
    pub id: u64,
    pub request: Request,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResponseEnvelope {
    pub id: u64,
    pub result: Result<Response, Error>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    Hello {
        protocol: Version,
    },
    Configure {
        role: Role,
        config: Value,
    },
    Check,
    Discover,

    /// Source: fix a consistent snapshot and report cursor bounds seen inside it.
    OpenRead {
        stream: StreamId,
        cursor: Option<String>,
    },
    /// Source: split the window into partitions, within the open snapshot.
    PlanRead(ReadSpec),
    /// Source: stream one partition into a lane. Answers when the lane is finished.
    ReadPartition {
        partition: Partition,
        lane: LaneSpec,
    },

    /// Sink: take the target lock. State is only ever returned while holding it.
    LockTarget {
        pipeline: String,
        stream: StreamId,
        run_id: String,
    },
    Prepare(LoadSpec),
    /// Sink: start listening. Must be answered before the source is told to connect.
    BindLane {
        lane: LaneSpec,
    },
    /// Sink: stage everything from a bound lane. Answers when the lane is finished.
    WriteLane {
        lane: LaneSpec,
        slot: Slot,
    },
    /// Sink: make staged rows, state and receipt visible in one atomic step.
    Commit(CommitSpec),
    /// Sink: was this chunk committed? Resolves `commit_unknown`. Requires the lock.
    LookupCommit {
        run_id: String,
        chunk: u32,
    },
    Abort,

    /// Stops all work as soon as possible. Abort, LookupCommit and Shutdown still work.
    Cancel,
    Shutdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Response {
    Ok,
    Hello(ConnectorInfo),
    Streams { streams: Vec<StreamInfo> },
    ReadOpened(ReadOpened),
    ReadPlan { schema: Schema, partitions: Vec<Partition> },
    Read { rows: u64 },
    Locked(TargetStatus),
    Written(WriteReceipt),
    Committed(CommitReceipt),
    Lookup { receipt: Option<CommitReceipt> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Source,
    Sink,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorInfo {
    pub name: String,
    pub version: String,
    pub protocol: Version,
    pub source: Option<SourceCaps>,
    pub sink: Option<SinkCaps>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SourceCaps {
    pub incremental: bool,
    /// `None` means no limit.
    pub max_readers: Option<u32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SinkCaps {
    pub modes: Vec<WriteMode>,
    pub max_writers: Option<u32>,
    /// Can commit one load as several atomic chunks.
    pub chunked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StreamId {
    pub namespace: Option<String>,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamInfo {
    pub id: StreamId,
    pub schema: Schema,
    pub primary_key: Vec<String>,
    pub est_rows: Option<u64>,
    pub est_bytes: Option<u64>,
}

/// Cursor positions are exact; floats are not valid cursors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum CursorValue {
    Int(i64),
    Decimal(String),
    /// Days since 1970-01-01.
    Date(i32),
    TimestampMicros {
        micros: i64,
        utc: bool,
    },
    Text(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadOpened {
    pub cursor: Option<CursorBounds>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CursorBounds {
    pub max: Option<CursorValue>,
    /// True only if the source enforces uniqueness.
    pub unique: bool,
    pub has_nulls: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bound {
    pub value: CursorValue,
    pub inclusive: bool,
}

/// Rows to read. Computed by the runner, so every connector shares one set of cursor rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    pub cursor: String,
    pub lower: Option<Bound>,
    pub upper: Option<Bound>,
    pub include_nulls: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadSpec {
    /// `None` reads every column.
    pub columns: Option<Vec<String>>,
    pub window: Option<Window>,
    pub target_partitions: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Partition {
    pub index: u32,
    /// Only the connector that made it understands this.
    pub descriptor: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaneSpec {
    pub path: PathBuf,
    /// Random, so a sink never accepts data from an unrelated process.
    pub token: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    Append,
    Replace,
    Merge,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetStatus {
    /// `None` if the target does not exist yet.
    pub schema: Option<Schema>,
    pub last_commit: Option<CommitReceipt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoadSpec {
    pub schema: Schema,
    pub mode: WriteMode,
    pub key: Vec<String>,
    /// Among rows sharing a key, the highest value here wins, then the latest position.
    pub dedup_cursor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Slot {
    pub partition: u32,
    pub chunk: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteReceipt {
    pub slot: Slot,
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitSpec {
    pub chunk: u32,
    /// The final chunk. Replace becomes visible only now.
    pub last: bool,
    /// The sink must refuse to commit if its staged row count differs.
    pub staged_rows: u64,
    /// Opaque runner state, stored with the data.
    pub state: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommitReceipt {
    pub run_id: String,
    pub chunk: u32,
    pub last: bool,
    pub rows: u64,
    pub state: Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiates_lowest_minor_and_rejects_other_majors() {
        let v = |major, minor| Version { major, minor };
        assert_eq!(v(1, 4).negotiate(v(1, 2)), Some(v(1, 2)));
        assert_eq!(v(1, 0).negotiate(v(2, 0)), None);
    }

    /// Older peers must tolerate fields added in a later minor version.
    #[test]
    fn unknown_fields_are_ignored() {
        let json = r#"{"id":7,"request":{"op":"lookup_commit","run_id":"r","chunk":2,"added_later":true}}"#;
        let e: RequestEnvelope = serde_json::from_str(json).unwrap();
        assert!(matches!(e.request, Request::LookupCommit { chunk: 2, .. }));
    }

    #[test]
    fn cursor_values_round_trip_exactly() {
        for v in [
            CursorValue::Int(i64::MAX),
            CursorValue::Decimal("12345678901234567890.000000001".into()),
            CursorValue::TimestampMicros { micros: -1, utc: true },
        ] {
            let s = serde_json::to_string(&v).unwrap();
            assert_eq!(serde_json::from_str::<CursorValue>(&s).unwrap(), v);
        }
    }
}
