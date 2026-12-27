use super::{list, quote, Table, POSITION};
use crate::protocol::{DELETED, SEQUENCE};

// Aliases that cannot be column names, because those prefixes are reserved.
const T: &str = "_elver_t";
const S: &str = "_elver_s";

/// A staged load and where it goes, as portable statements. A dialect may run others instead, made
/// of the same parts. In all of them the alias of the staged table is `_elver_s`, and that of the
/// target `_elver_t`.
#[derive(Debug, Clone)]
pub struct Apply {
    pub target: Table,
    pub staged: Table,
    /// Every column of the target that the load has.
    pub columns: Vec<Assign>,
    pub key: Vec<String>,
    /// Rows are upserts and deletes.
    pub changes: bool,
    /// This load created the target, so it has no rows yet.
    pub fresh: bool,
    /// `ORDER BY` terms that put the row to keep first.
    pub newest_first: String,
}

#[derive(Debug, Clone)]
pub struct Assign {
    pub column: String,
    /// Reads the staged value from alias `_elver_s`, cast to the type of the target.
    pub value: String,
}

impl Apply {
    pub(super) fn staged_column(name: &str) -> String {
        format!("{S}.{}", quote(name))
    }

    pub(super) fn position_order() -> String {
        format!("{} DESC", quote(POSITION))
    }

    /// The staged values of all columns, in the order of [`names`](Self::names).
    pub fn values(&self) -> String {
        self.columns.iter().map(|c| c.value.as_str()).collect::<Vec<_>>().join(", ")
    }

    pub fn names(&self) -> String {
        self.columns.iter().map(|c| quote(&c.column)).collect::<Vec<_>>().join(", ")
    }

    /// Joins both tables. Uses the cast value, so both sides have the same type.
    pub fn same_key(&self) -> String {
        let keys = self.columns.iter().filter(|c| self.key.contains(&c.column));
        let same = keys.map(|c| format!("{T}.{} = {}", quote(&c.column), c.value));
        same.collect::<Vec<_>>().join(" AND ")
    }

    /// ` AND` and what is true for staged rows that are not deletes, or nothing.
    pub fn kept(&self) -> String {
        match self.changes {
            true => format!(" AND NOT {S}.{}", quote(DELETED)),
            false => String::new(),
        }
    }

    /// Every staged row.
    pub fn insert(&self) -> String {
        let (target, staged) = (self.target.sql(), self.staged.sql());
        format!(
            "INSERT INTO {target} ({}) SELECT {} FROM {staged} AS {S}",
            self.names(),
            self.values()
        )
    }

    /// Leaves one staged row per key. Only sorts keys, not whole rows.
    pub fn remove_duplicates(&self) -> String {
        let (staged, key, pos) = (self.staged.sql(), list(&self.key), quote(POSITION));
        format!(
            "DELETE FROM {staged} WHERE {pos} IN (SELECT {pos} FROM (SELECT {pos}, row_number() \
             OVER (PARTITION BY {key} ORDER BY {}) AS _elver_n FROM {staged}) AS _elver_d \
             WHERE _elver_n > 1)",
            self.newest_first
        )
    }

    /// Needs unique staged keys, like all that follow.
    pub fn delete(&self) -> Option<String> {
        let keys = self.key.iter().filter_map(|k| self.columns.iter().find(|c| c.column == *k));
        let values = keys.map(|c| c.value.as_str()).collect::<Vec<_>>().join(", ");
        let (target, staged, key) = (self.target.sql(), self.staged.sql(), list(&self.key));
        (self.changes && !self.fresh).then(|| {
            format!(
                "DELETE FROM {target} WHERE ({key}) IN \
                 (SELECT {values} FROM {staged} AS {S} WHERE {S}.{})",
                quote(DELETED)
            )
        })
    }

    /// Updating, rather than deleting and inserting again, leaves foreign keys to the row alone, and
    /// columns that only the target has: users add their own.
    pub fn update(&self) -> Option<String> {
        let loaded = self.columns.iter().filter(|c| !self.key.contains(&c.column));
        let loaded = loaded.map(|c| format!("{} = {}", quote(&c.column), c.value));
        let set = loaded.collect::<Vec<_>>().join(", ");
        (!set.is_empty() && !self.fresh).then(|| {
            format!(
                "UPDATE {} AS {T} SET {set} FROM {} AS {S} WHERE {}{}",
                self.target.sql(),
                self.staged.sql(),
                self.same_key(),
                self.kept()
            )
        })
    }

    /// A join instead of `NOT EXISTS`, which SQLite runs once per row if the key has no index.
    pub fn insert_missing(&self) -> String {
        if self.fresh {
            let kept = self.kept().replacen(" AND", " WHERE", 1);
            return self.insert() + &kept;
        }
        format!(
            "{} LEFT JOIN {} AS {T} ON {} WHERE {T}.{} IS NULL{}",
            self.insert(),
            self.target.sql(),
            self.same_key(),
            quote(&self.key[0]),
            self.kept()
        )
    }

    /// `cursor` is the term for the `dedup_cursor`.
    pub(super) fn newest_first(changes: bool, cursor: Option<String>) -> String {
        let cursor = cursor.filter(|_| !changes).map(|c| c + ", ");
        let sequence = changes.then(|| format!("{} DESC, ", quote(SEQUENCE)));
        let first = sequence.or(cursor).unwrap_or_default();
        first + &Self::position_order()
    }
}
