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

/// Environment variables the runner sets on a connector process that declared
/// [`Capabilities::stdin`] or [`Capabilities::stdout`]. The values are inherited file
/// descriptor numbers, never 0, 1 or 2: those carry the protocol and logs. A connector
/// opens `/dev/fd/<n>` to get its own descriptor for the same pipe or file, so no
/// `unsafe` fd borrowing is needed. The runner removes these variables from every
/// connector it starts and sets them only for the role that asked for them.
pub const STDIN_FD_ENV: &str = "ELVER_STDIN_FD";
pub const STDOUT_FD_ENV: &str = "ELVER_STDOUT_FD";
/// `check` (the descriptor may be inspected, not read or written) or `data`.
pub const STDIO_MODE_ENV: &str = "ELVER_STDIO_MODE";
/// Where the user's stream stood when the runner took it, for regular files.
pub const STDIN_OFFSET_ENV: &str = "ELVER_STDIN_OFFSET";
pub const STDOUT_OFFSET_ENV: &str = "ELVER_STDOUT_OFFSET";
/// `1` if the user's stdout was opened for appending.
pub const STDOUT_APPEND_ENV: &str = "ELVER_STDOUT_APPEND";
