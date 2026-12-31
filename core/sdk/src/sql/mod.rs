//! What SQL connectors share. Sources have [`Where`], [`Cursor`], [`condition`], [`ranges`] and
//! [`not_own`]. Both have [`named`] and [`positional`] for parameters.
//! Sinks share receipts, staging, and what happens inside the one transaction that makes a load
//! visible.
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
//! Where changing a table ends the transaction, `pending.rs` does this in another way. A dialect
//! says so with [`Dialect::ddl`].
//!
//! **Merge** removes duplicates itself, because DuckDB keeps the first one and Postgres fails. The
//! highest sequence (changes) or `dedup_cursor` wins, nulls lose, then the latest position: the
//! highest partition, then the last row in it. For that, staging tables for a merge get one extra
//! column, which this module fills in. Columns of the target that the load lacks keep
//! their values in rows that are updated, and are null in new ones.
//!
//! **Chunked replace** collects committed chunks in the staging table of the first one, which
//! survives a crash if the same run takes the lock again. The last chunk checks it against the
//! receipts and publishes it.
//!
//! **Direct append.** If the dialect can write straight into the target inside the transaction that
//! will commit, a lone append needs no staging. See [`Dialect::direct`].
//!
//! **Staging tables** are named after the target and the run, with a random part, so that no name is
//! ever used twice. Taking the lock drops those of other runs for the same target; those of other
//! targets belong to someone who may be alive.
//!
//! **Without transactions** a database needs a [`Target`](crate::Target) of its own. For that,
//! [`fit`], [`check_history`], [`Numbered`] and [`parse_receipt`] can be used alone.

mod apply;
mod dialect;
mod filter;
mod infinite;
mod params;
mod pending;
mod ranges;
mod tally;
mod target;
mod window;

pub use apply::{Apply, Assign};
pub use dialect::{Ddl, Dialect, Stage, Swap};
pub use filter::Where;
pub use infinite::Infinite;
pub use params::{named, positional};
pub use ranges::{cuts, ranges};
pub use tally::Tally;
pub use target::{check_history, fit, parse_receipt, random, swap, Numbered, SqlTarget};
pub use window::{condition, Cursor};

use crate::protocol::{ColumnType, Field, Schema, SchemaChange, StreamId};

/// Holds the receipts, in the namespace of each target.
pub const RECEIPTS: &str = "_etl_commits";
/// Holds receipts whose commit has not been confirmed yet, see `pending.rs`.
const PENDING: &str = "_etl_pending";
/// How many receipts of a pipeline each target keeps.
const KEPT: u64 = 100;
const STAGING: &str = "_elver_stage_";
/// Staging tables for a merge only: where a row was in the load.
const POSITION: &str = "_elver_pos";

/// An identifier that means exactly `name`, whatever it contains.
pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A text exactly as it is, in a database where only quotes are special in it.
pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Quoted names with commas between them.
pub fn list<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> String {
    names.into_iter().map(|n| quote(n.as_ref())).collect::<Vec<_>>().join(", ")
}

/// The condition for tables that are the user's and not kept by Elver itself. `name` is the column
/// of the catalog with their names.
pub fn not_own(name: &str) -> String {
    format!("substr({name}, 1, 5) <> '_etl_' AND substr({name}, 1, 7) <> '_elver_'")
}

/// What `CREATE TABLE` has in its parentheses.
pub fn definitions(
    schema: &Schema,
    key: &[String],
    type_name: impl Fn(&ColumnType) -> String,
) -> String {
    let column = |f: &Field| {
        let not_null = if f.nullable { "" } else { " NOT NULL" };
        format!("{} {}{not_null}", quote(&f.name), type_name(&f.ty))
    };
    let mut parts: Vec<String> = schema.fields.iter().map(column).collect();
    if !key.is_empty() {
        parts.push(format!("PRIMARY KEY ({})", list(key)));
    }
    parts.join(", ")
}

/// What follows `ALTER TABLE` and its name.
pub fn alteration(change: &SchemaChange, type_name: impl Fn(&ColumnType) -> String) -> String {
    match change {
        SchemaChange::AddColumn { field } => {
            format!("ADD COLUMN {} {}", quote(&field.name), type_name(&field.ty))
        }
        SchemaChange::Widen { column, to } => {
            format!("ALTER COLUMN {} TYPE {}", quote(column), type_name(to))
        }
        SchemaChange::AllowNull { column } => {
            format!("ALTER COLUMN {} DROP NOT NULL", quote(column))
        }
    }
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

/// FNV-1a, for names and locks. These must stay the same between versions, which the standard hasher does not promise.
pub fn hash(s: &str) -> u64 {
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
        assert_eq!(hash("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(hash(""), 0xcbf2_9ce4_8422_2325);
    }
}
