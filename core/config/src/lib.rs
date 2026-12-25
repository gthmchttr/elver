//! What a user writes in a pipeline file, after parsing. The runner depends only on these types.
//!
//! `None` always means "Elver decides, and `plan` says what it chose and why".

mod env;
mod error;
mod parse;
mod yaml;

use elver_protocol::{StreamId, WriteMode};
use serde_json::Value;

pub use error::{Error, Problem};

#[derive(Debug, Clone, PartialEq)]
pub struct Pipeline {
    /// Identifies this pipeline's state. Defaults to the file name without its extension.
    pub name: String,
    pub source: Endpoint,
    pub sink: Endpoint,
    /// Never empty.
    pub streams: Vec<Stream>,
    /// The part of `settings` that applies to the whole load.
    pub options: Options,
}

#[derive(Clone, PartialEq)]
pub struct Endpoint {
    /// Short name, as in `postgres` for the program `elver-connector-postgres`.
    pub connector: String,
    /// Passed to the connector, which validates them. May hold secrets, so never print them.
    pub settings: Value,
}

impl std::fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Endpoint({}, settings hidden)", self.connector)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Stream {
    pub source: StreamId,
    /// Same as `source` unless the user renamed it.
    pub target: StreamId,
    pub read: Option<Read>,
    pub write: Option<WriteMode>,
    /// Overrides the key the source reports.
    pub key: Option<Vec<String>>,
    /// `None` loads every column.
    pub columns: Option<Vec<String>>,
    /// Bad rows to tolerate in the whole stream. Zero by default.
    pub max_rejected: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Read {
    /// The whole table, every time.
    Full,
    /// Rows whose cursor moved since the last run.
    Cursor { column: String },
    /// Whatever changed since the last position the source gave.
    Resume,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Options {
    pub profile: Profile,
    /// Lanes at a time. `None` uses the number of CPUs, within what both connectors allow.
    pub parallelism: Option<u32>,
    /// Read all streams from one moment and commit them together.
    pub together: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Profile {
    #[default]
    Auto,
    /// One commit per stream; a failure starts it again.
    Small,
    /// Several commits; a failure continues after the last one.
    Large,
}
