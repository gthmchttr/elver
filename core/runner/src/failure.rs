//! What a person needs to know when something did not work.

use elver_protocol::{Error, ErrorClass};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Did the failed load alter the destination? The text says what is there, and how we know.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Changed {
    No(String),
    Yes(String),
    /// Even after trying to look the commit up.
    Unknown(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The target concerned. `None` if it concerns the whole pipeline.
    pub stream: Option<String>,
    pub what: String,
    pub class: ErrorClass,
    pub changed: Changed,
    /// What the user should do.
    pub next: String,
}

impl std::error::Error for Failure {}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(stream) = &self.stream {
            write!(f, "{stream}: ")?;
        }
        let (changed, how) = match &self.changed {
            Changed::No(how) => ("no", how),
            Changed::Yes(how) => ("yes", how),
            Changed::Unknown(how) => ("unknown", how),
        };
        writeln!(f, "{}", self.what)?;
        writeln!(f, "  destination changed: {changed}, {how}")?;
        write!(f, "  next: {}", self.next)
    }
}

impl Failure {
    /// Something found before any data moved.
    pub(crate) fn early(stream: Option<&str>, e: Error) -> Self {
        Self {
            stream: stream.map(String::from),
            next: advice(e.class).into(),
            what: e.message,
            class: e.class,
            changed: Changed::No("it was refused before any data moved".into()),
        }
    }
    pub(crate) fn next(mut self, next: impl Into<String>) -> Self {
        self.next = next.into();
        self
    }
}

pub(crate) fn advice(class: ErrorClass) -> &'static str {
    match class {
        ErrorClass::Transient => "wait a little and run again; this kind of problem often passes",
        ErrorClass::BadData => {
            "correct the data in the source. This cannot be skipped with `max_rejected`"
        }
        ErrorClass::BadRows => {
            "correct the data in the source, or raise `max_rejected` to skip rows like this one. \
             With `errors: true`, skipped rows are saved"
        }
        ErrorClass::Config => "correct the pipeline and run again",
        ErrorClass::Schema => {
            "make the columns of the source and the target fit, or drop the target and run again"
        }
        ErrorClass::PositionLost => {
            "the source no longer has everything since the last run, so reload the table: read it \
             in full with `replace`, or drop the target and run again"
        }
        ErrorClass::Fatal | ErrorClass::LaneBroken => {
            "look at the message and the connector's log, then run again"
        }
        ErrorClass::Cancelled => "run again to carry on",
        ErrorClass::CommitUnknown => "run again: the destination's own record is read first",
        ErrorClass::Disconnected => {
            "look at the connector's log for the reason it stopped, then run again"
        }
    }
}
