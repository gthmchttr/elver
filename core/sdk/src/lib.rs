//! Shared core for Elver connectors.
//!
//! Implement [`Connector`] plus [`Source`] and/or [`Sink`], then call [`serve`] from `main`.
//! The SDK owns the protocol, lanes, cancellation, panic containment and row accounting, so a
//! connector only reads, stages and commits.

pub mod cancel;
mod config;
pub mod convert;
pub mod file;
pub mod lane;
pub mod reject;
pub mod rows;
mod serve;
pub mod server;
#[cfg(any(feature = "spool", test))]
pub mod spool;
pub mod sql;
mod stdio;
pub mod traits;

pub use arrow;
pub use cancel::Cancel;
pub use config::{ByStream, Config, Own};
pub use elver_protocol as protocol;
pub use lane::LaneWriter;
pub use protocol::{Error, ErrorClass, Result};
pub use reject::{Raw, Reject};
pub use rows::Rows;
pub use serve::serve;
pub use traits::*;
