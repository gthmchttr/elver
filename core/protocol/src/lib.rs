//! Wire protocol between the Elver runner and its connectors.
//!
//! * Control: one JSON message per line; requests on stdin, responses on stdout. Logs go to stderr.
//! * Data: one Unix socket per lane, directly from source to sink. See [`lane`].

pub mod client;
pub mod error;
pub mod lane;
pub mod message;
pub mod types;

pub use error::{Error, ErrorClass, Result};
pub use message::*;
pub use types::{ColumnType, Field, Schema};

/// Version spoken by this crate. Majors must match; the lower minor is used.
pub const PROTOCOL: Version = Version { major: 0, minor: 1 };
