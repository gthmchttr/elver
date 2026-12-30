use crate::{lane_schema, Error, Result, Schema, SchemaChange, Setting, Storage};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub major: u32,
    pub minor: u32,
}

impl Version {
    /// The version both sides can speak, if any: majors must match and the lower minor is used.
    /// Before 1.0 every minor may break the contract, so there it must match too.
    pub fn negotiate(self, other: Self) -> Option<Self> {
        (self.major == other.major && (self.major > 0 || self.minor == other.minor))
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
    pub result: Result<Response>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    Hello {
        protocol: Version,
    },
    /// How to reach object stores. Comes before `Configure`, and only to a connector that
    /// [uses it](Capabilities::storage).
    Storage {
        storage: Storage,
    },
    /// Standard input of whoever started the runner for a source, standard output for a sink. A
    /// connector's own are for this protocol. Connect to the socket at `path` and take the one open
    /// file that is sent with a single byte. Comes before `Configure`, and only to a connector that
    /// [uses it](Capabilities::stdio), if the pipeline names it.
    ///
    /// A source with a setting [`RUN`] gets a file of no name for the output of that program, which
    /// it runs itself when it needs the rows. The runner keeps the file for later attempts, so that
    /// the program runs once. Its mode says how far that is: [`OUTPUT_NONE`], [`OUTPUT_BEGUN`] or
    /// [`OUTPUT_WHOLE`].
    Stdio {
        path: PathBuf,
    },
    /// May come again between two loads. Then whatever is open or locked is let go first.
    Configure {
        role: Role,
        config: Value,
        /// What single streams have in place of `config`: of the source by the name there, of the
        /// sink by the name of the target.
        #[serde(default)]
        streams: Vec<StreamSettings>,
    },
    Check,
    Discover,

    /// Source: fix one consistent view of all these streams. Later requests name a stream by its
    /// index in this list.
    OpenRead(OpenSpec),
    /// Source: split one stream into partitions, within the open view.
    PlanRead {
        stream: u32,
        spec: ReadSpec,
    },
    /// Source: stream one partition into a lane. Answers when the lane is finished.
    ReadPartition {
        stream: u32,
        partition: Partition,
        lane: LaneSpec,
    },
    /// Source: send the rows of a stream that were rejected since it was planned, and forget them.
    /// The lane has the columns of [`crate::errors_schema`]. Comes after the last partition.
    ReadRejected {
        stream: u32,
        lane: LaneSpec,
        /// Written into every row.
        run_id: String,
    },
    /// Source: where the next read continues. Refused until every planned partition was read.
    FinishRead,
    /// Source: everything up to `position` is committed in the destination and may be released.
    /// Needs no open read. May arrive twice, or late, after a crash.
    Acknowledge {
        position: Value,
    },

    /// Sink: lock all these targets, which will commit together. State is only ever returned while
    /// holding the lock. Later requests name a target by its index in this list.
    LockTarget {
        pipeline: String,
        streams: Vec<StreamId>,
        run_id: String,
        /// The runner keeps to [`TargetStatus::at_most_once`]. One from before that existed does
        /// not send this, and would commit again: the SDK refuses to lock such a target for it.
        #[serde(default)]
        at_most_once: bool,
    },
    /// Sink: one entry per locked target. May be repeated between chunks if a schema changes.
    Prepare {
        streams: Vec<StreamLoad>,
    },
    /// Sink: start listening. Must be answered before the source is told to connect.
    BindLane {
        lane: LaneSpec,
    },
    /// Sink: stage everything from a bound lane. Answers when the lane is finished.
    WriteLane {
        lane: LaneSpec,
        slot: Slot,
    },
    /// Sink: make staged rows, state and receipts of all targets visible in one atomic step.
    Commit(CommitSpec),
    /// Sink: was this chunk committed? Resolves `commit_unknown`. Requires the lock.
    LookupCommit {
        run_id: String,
        chunk: u32,
    },
    /// Rows moved so far. Answered at once, even while lanes are busy.
    Progress,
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
    Streams {
        streams: Vec<StreamInfo>,
    },
    ReadOpened(ReadOpened),
    ReadPlan(StreamPlan),
    Read {
        rows: u64,
        rejected: Rejected,
    },
    ReadFinished(ReadEnd),
    Locked {
        streams: Vec<TargetStatus>,
    },
    Written(WriteReceipt),
    /// One receipt per target.
    Committed {
        receipts: Vec<CommitReceipt>,
    },
    /// Either every target has a receipt for the chunk, or it was never committed.
    Lookup {
        receipts: Option<Vec<CommitReceipt>>,
    },
    Progress {
        rows: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Source,
    Sink,
    /// A sink for nothing but rejected rows, next to the one for the data. Only used if that cannot
    /// commit several targets together.
    Errors,
    /// A source for the rejected rows a sink with the same settings has saved.
    Saved,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorInfo {
    pub name: String,
    pub version: String,
    pub protocol: Version,
    pub capabilities: Capabilities,
}

/// Everything a connector may be asked to do. All of it is expected: a connector that lacks one
/// must say so with a [`Limit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Feature {
    /// Being a source at all.
    Source,
    /// Reading a stream's current rows, as opposed to only what changed.
    ReadTable,
    /// Reporting bounds for, and filtering by, a cursor column.
    Cursor,
    /// Continuing from a position only it understands: a log offset, page token or file list.
    Resume,
    /// Reading several streams from one consistent view.
    ReadTogether,
    /// Being a sink at all.
    Sink,
    Append,
    Replace,
    Merge,
    /// Applying deletes when merging.
    Deletes,
    /// Applying every [`SchemaChange`] to an existing target.
    Alter,
    /// Committing one load as several atomic chunks.
    Chunks,
    /// Committing several targets in one atomic step.
    CommitTogether,
}

impl Feature {
    pub const ALL: [Self; 13] = [
        Self::Source,
        Self::ReadTable,
        Self::Cursor,
        Self::Resume,
        Self::ReadTogether,
        Self::Sink,
        Self::Append,
        Self::Replace,
        Self::Merge,
        Self::Deletes,
        Self::Alter,
        Self::Chunks,
        Self::CommitTogether,
    ];

    fn describe(self) -> &'static str {
        match self {
            Self::Source => "be used as a source",
            Self::ReadTable => "read whole tables",
            Self::Cursor => "read incrementally by cursor",
            Self::Resume => "continue from a saved position",
            Self::ReadTogether => "read several streams from one consistent view",
            Self::Sink => "be used as a sink",
            Self::Append => "append",
            Self::Replace => "replace",
            Self::Merge => "merge",
            Self::Deletes => "apply deletes",
            Self::Alter => "alter an existing target",
            Self::Chunks => "commit a load in chunks",
            Self::CommitTogether => "commit several targets together",
        }
    }
}

/// Something the underlying system cannot do. "Not implemented yet" is not a reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limit {
    pub feature: Feature,
    /// Shown to users, completing "cannot merge: ...".
    pub reason: String,
}

/// The path that means standard input or output. A file of this name is `./-`.
pub const STDIO: &str = "-";

/// The setting that names a program, in place of a path.
pub const RUN: &str = "run";
/// The program has not run yet.
pub const OUTPUT_NONE: u32 = 0o600;
/// It was started. If it is not running any more, the output is not complete.
pub const OUTPUT_BEGUN: u32 = 0o200;
/// It has succeeded, and this is all of its output.
pub const OUTPUT_WHOLE: u32 = 0o400;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Capabilities {
    pub source_settings: Vec<Setting>,
    pub sink_settings: Vec<Setting>,
    /// `None` means no limit.
    pub max_readers: Option<u32>,
    pub max_writers: Option<u32>,
    /// The namespace that is meant where none is given, as `public` in Postgres.
    #[serde(default)]
    pub default_namespace: Option<String>,
    /// The settings name it instead, such as the database in a URL. Streams in it have none then.
    #[serde(default)]
    pub default_in_settings: bool,
    /// As a sink it has no namespaces, so they become a part of the name.
    #[serde(default)]
    pub flat: bool,
    /// Paths may lead to object stores, which `storage` in a pipeline file describes.
    #[serde(default)]
    pub storage: bool,
    /// [`STDIO`] as the setting `path` means standard input, or standard output for a sink.
    #[serde(default)]
    pub stdio: bool,
    /// What a user should know before relying on it, such as that it is new, or terms of use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
    pub limits: Vec<Limit>,
}

impl Capabilities {
    pub fn limit(mut self, feature: Feature, reason: &str) -> Self {
        self.limits.push(Limit { feature, reason: reason.into() });
        self
    }

    pub fn require(&self, feature: Feature) -> Result<()> {
        match self.limits.iter().find(|l| l.feature == feature) {
            None => Ok(()),
            Some(l) => Err(Error::config(format!("cannot {}: {}", feature.describe(), l.reason))),
        }
    }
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
    /// Of the rows that `filter` leaves, like `est_bytes`.
    pub est_rows: Option<u64>,
    pub est_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Filter>,
    #[serde(default, skip_serializing_if = "Resume::says_nothing")]
    pub resume: Resume,
    /// What its values lose when they are read, such as digits that no type of Elver has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loses: Option<String>,
}

/// What a source knows about [`ReadMode::Resume`] for a stream before it is read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resume {
    /// Why it is not possible, and what to do about it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
    /// What to keep in mind, such as how long the server remembers changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl Resume {
    fn says_nothing(&self) -> bool {
        *self == Self::default()
    }
}

/// The settings of a stream say that only some of its rows are read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Filter {
    /// As the user wrote it.
    pub condition: String,
    /// Why the source cannot use it for this stream.
    pub refused: Option<String>,
    /// Why it cannot be used with [`ReadMode::Resume`].
    pub no_resume: Option<String>,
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
pub struct OpenSpec {
    pub streams: Vec<StreamOpen>,
    pub mode: ReadMode,
}

/// Settings of a stream, or of several: the name `*` stands for all, or all in a namespace.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamSettings {
    pub stream: StreamId,
    pub settings: Value,
}

impl StreamId {
    /// Which of `patterns` says most about this stream: its full name, its name in any namespace,
    /// everything in its namespace, or everything. Without namespaces, `sales_*` is all of `sales`.
    pub fn best<'a>(patterns: impl Iterator<Item = &'a Self>, stream: &Self) -> Option<usize> {
        let rank = |p: &Self| match (&p.namespace, &*p.name) {
            _ if p == stream => Some(0),
            (None, "*") => Some(3),
            (None, name) if name == stream.name => Some(1),
            (Some(_), "*") if p.namespace == stream.namespace => Some(2),
            (None, name) if name.strip_suffix('*').is_some_and(|n| stream.name.starts_with(n)) => {
                Some(2)
            }
            _ => None,
        };
        let ranked = patterns.enumerate().filter_map(|(i, p)| Some((rank(p)?, i)));
        ranked.min().map(|(_, i)| i)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamOpen {
    pub stream: StreamId,
    /// Column to report bounds for. Only for [`ReadMode::Table`].
    pub cursor: Option<String>,
    /// Rows that were read before may come again, because the target finds them by their key. Only
    /// for [`ReadMode::Resume`]: a source can then look for corrections to what it has sent.
    #[serde(default)]
    pub repeats: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ReadMode {
    /// Rows as they are now, optionally narrowed to a cursor window.
    Table,
    /// Whatever is new since `position`, or everything if there is none yet. Never waits for more
    /// to arrive; [`ReadEnd::more`] says whether to read again straight away.
    Resume {
        position: Option<Value>,
        /// Stop near this many rows, so an endless log is loaded in bounded commits.
        max_rows: Option<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadOpened {
    /// One entry per stream.
    pub cursors: Vec<Option<CursorBounds>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamPlan {
    pub schema: Schema,
    /// Rows are upserts and deletes, and the lane carries [`crate::DELETED`] and
    /// [`crate::SEQUENCE`]. Upserts are always complete rows. An update that changes the key is a
    /// delete plus an upsert.
    pub changes: bool,
    /// Identifies a row. Required for changes.
    pub key: Vec<String>,
    pub partitions: Vec<Partition>,
}

impl StreamPlan {
    pub fn lane_schema(&self) -> Result<Schema> {
        lane_schema(&self.schema, &self.key, self.changes)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReadEnd {
    /// Set for [`ReadMode::Resume`] only. Stored with the data it follows.
    pub position: Option<Value>,
    pub more: bool,
}

/// Rows the source could not represent and was allowed to skip.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rejected {
    pub count: u64,
    /// Where and why, for the first few.
    pub samples: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Bad rows each partition may skip. Zero fails on the first one.
    pub max_rejected: u64,
    /// Columns that must have a value, whatever the source allows. A row without one is bad. Names
    /// the source does not have mean nothing.
    pub required: Vec<String>,
    /// Remember rejected rows for [`Request::ReadRejected`].
    pub keep_rejected: bool,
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TargetStatus {
    /// `None` if the target does not exist yet.
    pub schema: Option<Schema>,
    pub last_commit: Option<CommitReceipt>,
    /// The target cannot keep receipts, such as a pipe or a program that is fed: what a commit sent
    /// cannot be looked up or taken back. So the runner tries a commit once. If it does not learn
    /// how that ended it says so and stops, and never sends the rows again by itself. An error that
    /// promises that nothing was sent may be retried as everywhere. There is no `last_commit`
    /// either, so every load is a full read in a single commit.
    ///
    /// Only a runner that says in [`Request::LockTarget`] that it knows this gets such a target.
    #[serde(default)]
    pub at_most_once: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamLoad {
    pub schema: Schema,
    pub mode: WriteMode,
    /// Needed for merge and for changes.
    pub key: Vec<String>,
    /// Rows are changes, see [`StreamPlan::changes`]. Merge applies them; append keeps them all as
    /// a history, including the two extra columns.
    pub changes: bool,
    /// What an existing target needs first. Computed by the runner with [`Schema::changes_for`].
    pub alter: Vec<SchemaChange>,
    /// Among rows sharing a key, the highest value here wins, then the latest position.
    pub dedup_cursor: Option<String>,
    /// These are the rejected rows of other streams, which arrive after all of theirs.
    pub errors: bool,
    /// The load may be committed in several chunks.
    #[serde(default)]
    pub chunks: bool,
}

impl StreamLoad {
    pub fn lane_schema(&self) -> Result<Schema> {
        lane_schema(&self.schema, &self.key, self.changes)
    }

    /// Refuses what makes no sense or what the sink cannot do, before any data moves.
    pub fn check(&self, sink: &Capabilities) -> Result<()> {
        sink.require(match self.mode {
            WriteMode::Append => Feature::Append,
            WriteMode::Replace => Feature::Replace,
            WriteMode::Merge => Feature::Merge,
        })?;
        if self.mode == WriteMode::Merge && self.key.is_empty() {
            return Err(Error::config("merge needs a key"));
        }
        if self.mode == WriteMode::Merge && self.changes {
            sink.require(Feature::Deletes)?;
        }
        if self.mode == WriteMode::Replace && self.changes {
            let why = "changes can be merged or appended, not used to replace a table";
            return Err(Error::config(why));
        }
        if !self.alter.is_empty() {
            sink.require(Feature::Alter)?;
        }
        self.lane_schema().map(drop)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Slot {
    pub stream: u32,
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
    /// One entry per target.
    pub streams: Vec<StreamCommit>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamCommit {
    /// The sink must refuse to commit if its staged row count differs.
    pub staged_rows: u64,
    /// Opaque runner state, stored with the data.
    pub state: Value,
}

impl CommitSpec {
    /// The receipts a correct sink stores and returns.
    pub fn receipts(&self, run_id: &str) -> Vec<CommitReceipt> {
        let receipt = |s: &StreamCommit| CommitReceipt {
            run_id: run_id.into(),
            chunk: self.chunk,
            last: self.last,
            rows: s.staged_rows,
            state: s.state.clone(),
        };
        self.streams.iter().map(receipt).collect()
    }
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
        assert_eq!(v(0, 1).negotiate(v(0, 2)), None, "0.x minors are breaking");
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

    #[test]
    fn everything_is_supported_unless_limited_with_a_reason() {
        let csv = Capabilities::default().limit(Feature::Merge, "files have no keys");
        for f in Feature::ALL {
            assert_eq!(csv.require(f).is_ok(), f != Feature::Merge);
        }
        let load = |mode, changes, key: &[&str]| StreamLoad {
            schema: Schema {
                fields: vec![crate::Field::new("id", crate::ColumnType::Int64, false)],
            },
            mode,
            key: key.iter().map(|k| k.to_string()).collect(),
            changes,
            alter: vec![],
            dedup_cursor: None,
            errors: false,
            chunks: false,
        };
        let e = load(WriteMode::Merge, false, &["id"]).check(&csv).unwrap_err();
        assert_eq!(e.message, "cannot merge: files have no keys");
        let all = Capabilities::default();
        assert!(load(WriteMode::Merge, true, &["id"]).check(&all).is_ok());
        assert!(load(WriteMode::Merge, false, &[]).check(&all).is_err());
        assert!(load(WriteMode::Replace, true, &["id"]).check(&all).is_err());
    }
}
