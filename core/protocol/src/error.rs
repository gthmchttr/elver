use serde::{Deserialize, Serialize};

/// Decides what the runner does next, so connectors must choose it carefully.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorClass {
    /// Worth retrying: network blips, lock timeouts, deadlocks.
    Transient,
    /// The data broke a rule. Retrying gives the same result.
    BadData,
    /// The source could not read more rows than the user allowed.
    BadRows,
    Config,
    Schema,
    /// The source can no longer continue from the given position: a log was trimmed, a token
    /// expired, a table was truncated. Only a full reload helps.
    PositionLost,
    Fatal,
    Cancelled,
    /// A commit may or may not have been applied. Look the run up; never blindly retry.
    CommitUnknown,
    /// The rows of a lane stopped coming or going. This is what the side notices that is *not* to
    /// blame, so the runner looks for the other side's error first.
    LaneBroken,
    /// The connector process went away. Raised by the client, never sent by a connector.
    Disconnected,
}

#[derive(Debug, Clone, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct Error {
    pub class: ErrorClass,
    pub message: String,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn new(class: ErrorClass, message: impl Into<String>) -> Self {
        Self { class, message: message.into() }
    }
    pub fn fatal(message: impl Into<String>) -> Self {
        Self::new(ErrorClass::Fatal, message)
    }
    pub fn config(message: impl Into<String>) -> Self {
        Self::new(ErrorClass::Config, message)
    }
    pub fn cancelled() -> Self {
        Self::new(ErrorClass::Cancelled, "cancelled")
    }
    /// Adds what was being attempted, keeping the class.
    pub fn context(mut self, what: impl std::fmt::Display) -> Self {
        self.message = format!("{what}: {}", self.message);
        self
    }
}

impl From<std::io::Error> for Error {
    /// One of ours that went through a library comes out as it was.
    fn from(e: std::io::Error) -> Self {
        match e.downcast() {
            Ok(ours) => ours,
            Err(e) => Self::fatal(e.to_string()),
        }
    }
}
