//! Wire protocol between the Elver runner and its connectors.
//!
//! * Control: one JSON message per line; requests on stdin, responses on stdout. Logs go to stderr.
//! * Data: one Unix socket per lane, directly from source to sink. See [`lane`].

pub mod client;
pub mod error;
pub mod errors;
pub mod lane;
pub mod message;
pub mod settings;
pub mod storage;
pub mod types;

pub use error::{Error, ErrorClass, Result};
pub use errors::errors_schema;
pub use message::*;
pub use settings::{Setting, SettingKind};
pub use storage::Storage;
pub use types::{lane_schema, ColumnType, Field, Schema, SchemaChange, DELETED, SEQUENCE};

/// Version spoken by this crate. See [`Version::negotiate`].
pub const PROTOCOL: Version = Version { major: 0, minor: 2 };
