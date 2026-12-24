//! Shared core for Elver connectors.
//!
//! Implement [`Connector`] plus [`Source`] and/or [`Sink`], then call [`serve`] from `main`.
//! The SDK owns the protocol, lanes, cancellation, panic containment and row accounting, so a
//! connector only reads, stages and commits.

pub mod cancel;
pub mod convert;
pub mod lane;
pub mod rows;
mod serve;
pub mod sql;
pub mod traits;

pub use arrow;
pub use cancel::Cancel;
pub use elver_protocol as protocol;
pub use lane::LaneWriter;
pub use protocol::{Error, ErrorClass, Result};
pub use rows::Rows;
pub use serve::serve;
pub use traits::*;
