//! What a user writes in a pipeline file, after parsing. The runner depends only on these types.
//!
//! `None` always means "Elver decides, and `plan` says what it chose and why".

mod env;
mod error;
mod parse;
mod yaml;

use elver_protocol::{
    Capabilities, ConnectorInfo, Request, Role, Storage, StreamId, StreamSettings, WriteMode,
};
use serde_json::Value;

pub use error::{Error, Problem};

#[derive(Debug, Clone, PartialEq)]
pub struct Pipeline {
    /// Identifies this pipeline's state. Defaults to the file name without its extension.
    pub name: String,
    pub source: Endpoint,
    pub sink: Endpoint,
    /// How to reach object stores, for the connectors that use them.
    pub storage: Storage,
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
    /// Bad rows to tolerate in the whole stream. Zero by default, or more if they are saved.
    pub max_rejected: Limit,
    /// Where to save them. [`STREAM_NAME`] in it stands for the target's name.
    pub errors: Option<StreamId>,
    pub own: Own,
}

/// What a stream has in place of the settings of the two connectors. Null if nothing.
#[derive(Clone, PartialEq, Default)]
pub struct Own {
    pub from: Value,
    pub to: Value,
}

impl std::fmt::Debug for Own {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Own({}, {})", !self.from.is_null(), !self.to.is_null())
    }
}

impl Pipeline {
    /// The connector for this role.
    pub fn end(&self, role: Role) -> &Endpoint {
        match role {
            Role::Source => &self.source,
            Role::Sink | Role::Errors | Role::Saved => &self.sink,
        }
    }

    /// Tells the connector for this role all of its settings.
    pub fn configure(&self, role: Role) -> Request {
        let targets = self.streams.iter().map(|s| (s.target.clone(), &s.own.to));
        let errors = self.streams.iter().filter_map(|s| {
            let mut stream = s.errors_target()?;
            if s.target.name == "*" {
                stream.name = "*".into();
            }
            Some((stream, &s.own.to))
        });
        let settings: Vec<_> = match role {
            Role::Source => self.streams.iter().map(|s| (s.source.clone(), &s.own.from)).collect(),
            // Bad rows may be saved in the same commit.
            Role::Sink => targets.chain(errors).collect(),
            Role::Errors | Role::Saved => errors.collect(),
        };
        let own = |(stream, settings): (StreamId, &Value)| StreamSettings {
            stream,
            settings: settings.clone(),
        };
        let mut streams: Vec<_> = settings.into_iter().map(own).collect();
        // Those without any are named too, or they could get what `all` or `schema.*` has.
        // For saved rows they say which to look for.
        if role != Role::Saved && streams.iter().all(|s| s.settings.is_null()) {
            streams.clear();
        }
        Request::Configure { role, config: self.end(role).settings.clone(), streams }
    }

    /// Tells a connector how to reach object stores, if it uses them.
    pub fn storage_for(&self, connector: &Capabilities) -> Option<Request> {
        let wanted = connector.storage && !self.storage.is_empty();
        wanted.then(|| Request::Storage { storage: self.storage.clone() })
    }

    /// An error if `storage` would have no effect.
    pub fn storage_is_used(&self, ends: [&ConnectorInfo; 2]) -> Result<(), elver_protocol::Error> {
        if self.storage.is_empty() || ends.iter().any(|end| end.capabilities.storage) {
            return Ok(());
        }
        let [from, to] = ends.map(|end| end.name.as_str());
        Err(elver_protocol::Error::config(format!(
            "`storage` describes cloud storage (beta), but neither the source {from} nor the \
             destination {to} can use that; leave it out, or load from or to files"
        )))
    }

    /// Every value given to a connector, for hiding them.
    pub fn all_settings(&self) -> impl Iterator<Item = &Value> {
        let own = self.streams.iter().flat_map(|s| [&s.own.from, &s.own.to]);
        let ends = [&self.source.settings, &self.sink.settings];
        ends.into_iter().chain(own).chain(self.storage.all())
    }
}

pub const STREAM_NAME: &str = "{stream}";

impl Stream {
    /// The target for the bad rows of this stream.
    pub fn errors_target(&self) -> Option<StreamId> {
        self.errors.as_ref().map(|e| StreamId {
            namespace: e.namespace.clone().or_else(|| self.target.namespace.clone()),
            name: e.name.replace(STREAM_NAME, &self.target.name),
        })
    }
}

/// How many bad rows a stream may have.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Limit {
    Rows(u64),
    /// Of all rows read.
    Percent(f64),
    All,
}

impl Limit {
    pub const NONE: Self = Self::Rows(0);
    /// If they are saved and the user did not say how many.
    pub const SAVED: Self = Self::Rows(1000);

    /// `rejected` of `read` rows are too many.
    pub fn exceeded(self, rejected: u64, read: u64) -> bool {
        match self {
            Self::Rows(n) => rejected > n,
            Self::Percent(p) => rejected as f64 * 100.0 > p * read as f64,
            Self::All => false,
        }
    }
}

impl std::fmt::Display for Limit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rows(n) => n.fmt(f),
            Self::Percent(p) => write!(f, "{p}%"),
            Self::All => f.write_str("all"),
        }
    }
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
