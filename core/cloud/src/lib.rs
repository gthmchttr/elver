//! Object stores for connectors that load files: RustFS, MinIO, S3, Google Cloud Storage and
//! Azure. **Beta** for all but RustFS and MinIO: not yet tested on real clouds.
//!
//! - [`Stores`] opens the store of an address, with what `storage` in the pipeline file says.
//! - [`Objects`] is everything Elver asks of a store. Calls block, and stop when cancelled.
//! - [`web::Web`] reads one file from a web address.
//! - [`Held`] loads files into a target so that no row is lost or loaded twice. See [`commit`].
//! - [`parallel`] looks at many objects at once and reads ahead in one.
//! - [`memory`] is a store for tests, in which everything goes wrong that can, and [`testing`] a web
//!   server.
//!
//! Threads are started by the first call to a real store. Loads from and to disk never get there.

pub mod commit;
mod connect;
mod credentials;
#[cfg(test)]
mod live;
#[cfg(test)]
mod logins;
pub mod memory;
mod objects;
pub mod parallel;
mod problem;
mod request;
mod runtime;
mod store;
pub mod testing;
pub mod web;

/// Requests to any web server, for connectors that speak to one themselves.
pub mod http {
    pub use crate::connect::tls;
    pub use crate::problem::{Kind, Problem, Seen, What};
    pub use crate::request::{Patience, Sender};
}

pub use commit::{look, try_out, Commit, Held, Look, Options, Ready, Target, Writer};
pub use elver_sdk::protocol::storage::{Address, Cloud, Storage};
pub use objects::{Found, Object, Objects, Upload, Version, When};
pub use problem::Problem;
pub use runtime::started;
pub use store::Stores;
