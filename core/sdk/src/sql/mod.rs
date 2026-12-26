//! What SQL connectors share. Sources have [`condition`]. Sinks share receipts, staging, and what happens inside the one transaction
//! that makes a load visible.
//!
//! A connector implements [`Dialect`] for one connection to its database and returns
//! [`SqlTarget::open`] from [`Sink::lock`](crate::Sink::lock). Only the SQL differences and the
//! fast way to write rows are required; every other method is a step with a portable default that
//! can be replaced.
//!
//! **Commit.** Each step may fail, and then the whole transaction is rolled back:
//! 1. count the staged rows, and refuse null keys;
//! 2. create the target, or apply the schema changes it still needs, and check the rows now fit;
//! 3. append, merge or replace;
//! 4. write one receipt per target; 5. commit.
//!
//! **Merge** removes duplicates itself, because DuckDB keeps the first one and Postgres fails. The
//! highest sequence (changes) or `dedup_cursor` wins, nulls lose, then the latest position: the
//! highest partition, then the last row in it. For that, staging tables for a merge get one extra
//! column, which this module fills in. Columns of the target that the load lacks keep
//! their values in rows that are updated, and are null in new ones.
//!
//! **Chunked replace** collects committed chunks in a hidden table, which survives a crash if the
//! same run takes the lock again. The last chunk checks it against the receipts and publishes it.
//!
//! **Direct append.** If the dialect can write straight into the target inside the transaction that
//! will commit, a lone append needs no staging. See [`Dialect::direct`].
//!
//! **Staging tables** are named after the target and the run. Taking the lock drops those of other
//! runs for the same target; those of other targets belong to someone who may be alive.

mod apply;
mod dialect;
mod target;
mod window;

pub use apply::{Apply, Assign};
pub use dialect::{Dialect, Stage};
pub use target::SqlTarget;
pub use window::condition;

use crate::protocol::StreamId;

/// Holds the receipts, in the namespace of each target.
pub const RECEIPTS: &str = "_etl_commits";
const STAGING: &str = "_elver_stage_";
/// Staging tables for a merge only: where a row was in the load.
const POSITION: &str = "_elver_pos";

/// An identifier that means exactly `name`, whatever it contains.
pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn list(names: &[String]) -> String {
    names.iter().map(|n| quote(n)).collect::<Vec<_>>().join(", ")
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Table {
    pub namespace: Option<String>,
    pub name: String,
}

impl Table {
    /// Quoted, for use in a statement.
    pub fn sql(&self) -> String {
        match &self.namespace {
            Some(n) => format!("{}.{}", quote(n), quote(&self.name)),
            None => quote(&self.name),
        }
    }

    /// Another table in the same namespace.
    pub fn sibling(&self, name: impl Into<String>) -> Self {
        Self { namespace: self.namespace.clone(), name: name.into() }
    }

    /// Readable and unambiguous: `a.b` is always table b in a, never a table called "a.b".
    pub fn label(&self) -> String {
        let part = |s: &String| match s.contains(['.', '"']) {
            true => quote(s),
            false => s.clone(),
        };
        self.namespace.iter().chain([&self.name]).map(part).collect::<Vec<_>>().join(".")
    }
}

impl From<&StreamId> for Table {
    fn from(s: &StreamId) -> Self {
        Self { namespace: s.namespace.clone(), name: s.name.clone() }
    }
}

/// FNV-1a. Names must stay the same between versions, which the standard hasher does not promise.
fn hash(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_cannot_be_confused_or_escape() {
        let t = |ns: Option<&str>, name: &str| Table {
            namespace: ns.map(Into::into),
            name: name.into(),
        };
        assert_eq!(t(Some("a"), "b\"; DROP").sql(), r#""a"."b""; DROP""#);
        assert_eq!(t(Some("public"), "orders").label(), "public.orders");
        assert_ne!(t(None, "a.b").label(), t(Some("a"), "b").label());
        assert_ne!(t(Some("a.b"), "c").label(), t(Some("a"), "b.c").label());
        assert_eq!(hash("orders"), hash("orders"));
        assert_eq!(hash(""), 0xcbf2_9ce4_8422_2325);
    }
}
