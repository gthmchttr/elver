//! What tables there are, from `system.tables` and `system.columns`.

use crate::client::{literal, Client};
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
    pub partition_key: String,
    pub comment: String,
    pub columns: Vec<Column>,
    /// `default_kind` of each column, in the same order: MATERIALIZED and ALIAS
    /// columns can be read but never written.
    pub kinds: Vec<String>,
    pub est_rows: Option<u64>,
    pub est_bytes: Option<u64>,
}

impl Relation {
    pub fn schema(&self) -> Schema {
        Schema { fields: self.columns.iter().map(|c| c.field.clone()).collect() }
    }

    /// The schema a sink sees: columns that can be written.
    pub fn writable_schema(&self) -> Schema {
        let fields = self
            .columns
            .iter()
            .zip(&self.kinds)
            .filter(|(_, kind)| !matches!(kind.as_str(), "MATERIALIZED" | "ALIAS" | "EPHEMERAL"))
            .map(|(c, _)| c.field.clone())
            .collect();
        Schema { fields }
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
    let sql = format!(
        "SELECT database, name FROM system.tables WHERE {of} AND {} ORDER BY database, name",
        not_own("name")
    );
    let rows = client.query(cancel, &sql)?;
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
    let sql = format!(
        "SELECT engine, sorting_key, partition_key, comment, total_rows, total_bytes \
         FROM system.tables WHERE database = {} AND name = {}",
        literal(database),
        literal(name)
    );
    let rows = client.query(cancel, &sql)?;
    let Some(row) = rows.into_iter().next() else { return Ok(None) };
    let text = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
    let number = |i: usize| text(i).parse().ok();
    let sql = format!(
        "SELECT name, type, comment, default_kind FROM system.columns \
         WHERE database = {} AND table = {} ORDER BY position",
        literal(database),
        literal(name)
    );
    let mut columns = vec![];
    let mut kinds = vec![];
    for row in client.query(cancel, &sql)? {
        let cell = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
        columns.push(column(&cell(0), &cell(1), &cell(2))?);
        kinds.push(cell(3));
    }
    Ok(Some(Relation {
        table: Table { namespace: Some(database.into()), name: name.into() },
        engine: text(0),
        sorting_key: text(1),
        partition_key: text(2),
        comment: text(3),
        columns,
        kinds,
        est_rows: number(4),
        est_bytes: number(5),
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
    let sql = format!(
        "SELECT name, rows FROM system.parts \
         WHERE database = {} AND table = {} AND active ORDER BY name",
        literal(database),
        literal(name)
    );
    let rows = client.query(cancel, &sql)?;
    Ok(rows
        .into_iter()
        .filter_map(|row| match &row[..] {
            [Some(part), Some(rows)] => Some((part.clone(), rows.parse().unwrap_or(0))),
            _ => None,
        })
        .collect())
}
