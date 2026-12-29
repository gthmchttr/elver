//! What tables there are, from `system.tables` and `system.columns`.

use crate::client::{literal, sql, Client};
use crate::types::{column, Column};
use elver_sdk::protocol::{Error, ErrorClass, Result, Schema};
use elver_sdk::sql::{not_own, Table};
use elver_sdk::Cancel;

#[derive(Debug, Clone)]
pub struct Relation {
    /// Always with its database as namespace, whatever the stream called it.
    pub table: Table,
    pub engine: String,
    pub sorting_key: String,
    pub comment: String,
    /// What follows `ENGINE =`, and the whole statement that would create the table.
    pub engine_full: String,
    pub create: String,
    pub columns: Vec<Column>,
    pub est_rows: Option<u64>,
    pub est_bytes: Option<u64>,
}

impl Relation {
    /// The columns that can be read.
    pub fn readable(&self) -> impl Iterator<Item = &Column> {
        self.columns.iter().filter(|c| c.kind != "EPHEMERAL")
    }

    /// The schema a sink sees: columns that can be written.
    pub fn writable_schema(&self) -> Schema {
        let written = self.columns.iter().filter(|c| c.is_written());
        Schema { fields: written.map(Column::target_field).collect() }
    }

    pub fn column(&self, name: &str) -> Result<&Column> {
        self.columns.iter().find(|c| c.field.name == name).ok_or_else(|| {
            Error::new(
                ErrorClass::Schema,
                format!("table {} has no column {name:?}", self.table.label()),
            )
        })
    }

    pub fn is_merge_tree(&self) -> bool {
        self.engine.ends_with("MergeTree")
    }

    pub fn is_view(&self) -> bool {
        self.engine.contains("View")
    }

    /// Whether the engine combines rows with the same sorting key whenever it merges parts, so that
    /// only `FINAL` says what the table holds.
    pub fn is_folding(&self) -> bool {
        let kind = self.engine.trim_start_matches("Replicated").trim_start_matches("Shared");
        self.is_merge_tree() && kind != "MergeTree"
    }

    /// Whether every row that was inserted stays until somebody deletes it.
    pub fn keeps_rows(&self) -> bool {
        self.engine == "MergeTree" && !self.create.contains(" TTL ")
    }

    /// The table in a `FROM` that sees each row as it counts.
    pub fn from(&self) -> String {
        format!("{}{}", sql(&self.table), if self.is_folding() { " FINAL" } else { "" })
    }
}

const OWN_DATABASES: &str =
    "database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')";

/// Every table and view the user might mean: in `database` if one was named, else in
/// every database that is not ClickHouse's own. Elver's own tables are left out.
pub fn list(
    client: &mut Client,
    cancel: &Cancel,
    database: Option<&str>,
) -> Result<Vec<(String, String)>> {
    let of = match database {
        Some(database) => format!("database = {}", literal(database)),
        None => OWN_DATABASES.to_string(),
    };
    let statement = format!(
        "SELECT database, name FROM system.tables WHERE {of} AND {} ORDER BY database, name",
        not_own("name")
    );
    let rows = client.query(cancel, &statement)?;
    Ok(rows
        .into_iter()
        .filter_map(|row| match &row[..] {
            [Some(database), Some(name)] => Some((database.clone(), name.clone())),
            _ => None,
        })
        .collect())
}

/// One table, or `None` if there is no such table.
pub fn relation(
    client: &mut Client,
    cancel: &Cancel,
    database: &str,
    name: &str,
) -> Result<Option<Relation>> {
    let statement = format!(
        "SELECT engine, sorting_key, comment, total_rows, total_bytes, \
                engine_full, create_table_query FROM system.tables WHERE database = {} AND name = {}",
        literal(database),
        literal(name)
    );
    let rows = client.query(cancel, &statement)?;
    let Some(row) = rows.into_iter().next() else { return Ok(None) };
    let text = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
    let number = |i: usize| text(i).parse().ok();
    let statement = format!(
        "SELECT name, type, comment, default_kind, greatest(is_in_partition_key, \
         is_in_sorting_key, is_in_primary_key, is_in_sampling_key) FROM system.columns \
         WHERE database = {} AND table = {} ORDER BY position",
        literal(database),
        literal(name)
    );
    let mut columns = vec![];
    for row in client.query(cancel, &statement)? {
        let cell = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
        let column = column(&cell(0), &cell(1), &cell(2))?;
        columns.push(Column { kind: cell(3), key: cell(4) == "1", ..column });
    }
    Ok(Some(Relation {
        table: Table { namespace: Some(database.into()), name: name.into() },
        engine: text(0),
        sorting_key: text(1),
        comment: text(2),
        engine_full: text(5),
        create: text(6),
        columns,
        est_rows: number(3),
        est_bytes: number(4),
    }))
}

/// The active parts of a MergeTree table: a snapshot is this list, because parts are
/// immutable and a read can name exactly the parts it means.
pub fn parts(
    client: &mut Client,
    cancel: &Cancel,
    database: &str,
    name: &str,
) -> Result<Vec<(String, u64)>> {
    let statement = format!(
        "SELECT name, rows FROM system.parts \
         WHERE database = {} AND table = {} AND active ORDER BY name",
        literal(database),
        literal(name)
    );
    let rows = client.query(cancel, &statement)?;
    Ok(rows
        .into_iter()
        .filter_map(|row| match &row[..] {
            [Some(part), Some(rows)] => Some((part.clone(), rows.parse().unwrap_or(0))),
            _ => None,
        })
        .collect())
}
