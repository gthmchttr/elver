//! What the server knows about its tables.

use crate::wire::{garbled, Connection};
use elver_sdk::sql::{literal, not_own, quote, Table};
use elver_sdk::{Error, ErrorClass, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// The key that Elver gives to tables which have none. Nobody sees it who does not ask for it.
pub const ROW: &str = "_elver_row";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Column {
    pub name: String,
    /// Such as `int`, in lower case.
    pub kind: String,
    /// All of it, such as `int unsigned`.
    pub ty: String,
    #[serde(skip_serializing_if = "is_no")]
    pub nullable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub charset: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub precision: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scale: Option<u32>,
    /// Digits of a second.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fraction: Option<u32>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub comment: String,
    /// The server fills it in if a row does not have it.
    #[serde(skip_serializing_if = "is_no")]
    pub filled: bool,
    #[serde(skip_serializing_if = "is_no")]
    pub generated: bool,
    /// The kind of coordinates that MySQL insists on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub srid: Option<u32>,
    /// A check of the table makes sure that it is JSON, which is how MariaDB has that type.
    #[serde(skip_serializing_if = "is_no")]
    pub is_json: bool,
    /// Until when a row was valid, in a table of MariaDB that keeps its old rows.
    #[serde(skip_serializing_if = "is_no")]
    pub is_end: bool,
}

fn is_no(v: &bool) -> bool {
    !v
}

#[derive(Debug, Clone)]
pub struct Index {
    /// MariaDB keeps it as a hidden column behind all others.
    pub is_hidden_column: bool,
    pub unique: bool,
    /// With how much of each is indexed, if not all of it.
    pub columns: Vec<(String, Option<u32>)>,
}

#[derive(Debug, Clone)]
pub struct Relation {
    pub table: Table,
    pub is_view: bool,
    /// What the user, or Elver, wrote about it.
    pub comment: String,
    /// Keeps old versions of its rows, so that it can be read as it was at one moment.
    pub has_snapshots: bool,
    pub columns: Vec<Column>,
    /// [`ROW`], if there is one.
    pub row: Option<Column>,
    /// How many columns come before it.
    pub row_at: usize,
    pub primary_key: Vec<String>,
    pub indexes: Vec<Index>,
    /// Keeps its old rows, as MariaDB calls it: system versioned.
    pub has_history: bool,
    /// What the server does to its rows because of another table, if anything.
    pub cascades: Option<String>,
    /// About how many.
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
}

impl Relation {
    pub fn column(&self, name: &str) -> Result<&Column> {
        self.columns.iter().find(|c| c.name == name).ok_or_else(|| {
            let why = format!("table {} has no column {name:?}", self.table.label());
            Error::new(ErrorClass::Schema, why)
        })
    }

    /// Every column in the order of the table, also those that are hidden.
    pub fn stored(&self) -> Vec<Column> {
        let mut all = self.columns.clone();
        if let Some(row) = &self.row {
            all.insert(self.row_at, row.clone());
        }
        all
    }

    /// The columns that tell its rows apart: the primary key, or an index that is as good.
    pub fn identity(&self) -> Option<Vec<String>> {
        if !self.primary_key.is_empty() {
            return Some(self.primary_key.clone());
        }
        let is_set = |name: &String| self.columns.iter().any(|c| c.name == *name && !c.nullable);
        let fits = |i: &&Index| {
            let whole = |(name, part): &(String, Option<u32>)| part.is_none() && is_set(name);
            i.unique && i.columns.iter().all(whole)
        };
        let shortest = self.indexes.iter().filter(fits).min_by_key(|i| i.columns.len());
        shortest.map(|i| i.columns.iter().map(|c| c.0.clone()).collect())
    }

    /// Whether the server makes sure that no two rows have the same value here.
    pub fn is_unique(&self, column: &str) -> bool {
        let is_it = |i: &&Index| i.unique && matches!(&i.columns[..], [(c, None)] if c == column);
        self.indexes.iter().any(|i| is_it(&i))
    }
}

type Row = std::vec::IntoIter<Option<String>>;

fn text(row: &mut Row) -> String {
    row.next().flatten().unwrap_or_default()
}

fn number<N: std::str::FromStr>(row: &mut Row) -> Option<N> {
    row.next().flatten()?.parse().ok()
}

fn yes(row: &mut Row) -> bool {
    row.next().flatten().is_some_and(|v| v == "1" || v == "YES")
}

/// Every table and view of this database, or of all that are not the server's own.
pub fn list(db: &mut Connection, database: Option<&str>) -> Result<Vec<Relation>> {
    let of = |column: &str| match database {
        Some(name) => format!("{column} = {}", literal(name)),
        None => {
            format!("{column} NOT IN ('mysql', 'sys', 'information_schema', 'performance_schema')")
        }
    };
    read(db, of, None)
}

/// `None` if there is no such table.
pub fn look_for(db: &mut Connection, table: &Table) -> Result<Option<Relation>> {
    let database = table.namespace.as_deref().unwrap_or_default();
    let of = |column: &str| format!("{column} = {}", literal(database));
    let found = read(db, of, Some(&table.name))?;
    // The catalog may ignore case where the tables do not.
    let one = found.len() == 1;
    let mut found = found.into_iter();
    let same = found.clone().position(|r| r.table == *table);
    match same {
        Some(i) => Ok(found.nth(i)),
        None if one && ignores_case(db)? => Ok(found.next()),
        None => Ok(None),
    }
}

pub fn find(db: &mut Connection, table: &Table) -> Result<Relation> {
    look_for(db, table)?.ok_or_else(|| {
        let why = format!("there is no table {}, or the user may not see it", table.label());
        Error::config(why)
    })
}

/// Whether names of tables and databases that differ in case mean the same.
pub fn ignores_case(db: &mut Connection) -> Result<bool> {
    let row = db.query("SELECT @@lower_case_table_names", &[])?;
    Ok(row.into_iter().flatten().flatten().next().is_some_and(|v| v != "0"))
}

/// `of` says which databases to look in, given the name of the column with theirs.
fn read(
    db: &mut Connection,
    of: impl Fn(&str) -> String,
    table: Option<&str>,
) -> Result<Vec<Relation>> {
    let of = |database: &str, name: &str| match table {
        Some(table) => format!("{} AND {name} = {}", of(database), literal(table)),
        None => format!("{} AND {}", of(database), not_own(name)),
    };
    let here = of("table_schema", "table_name");
    let sql = format!(
        "SELECT table_schema, table_name, table_type, engine, table_rows, data_length, \
         table_comment \
         FROM information_schema.tables WHERE {here} AND table_type IN \
         ('BASE TABLE', 'VIEW', 'SYSTEM VERSIONED') ORDER BY table_schema, table_name"
    );
    let maria = db.version.is_maria();
    let mut relations = vec![];
    let mut in_memory = vec![];
    let mut places = HashMap::new();
    for row in db.query(&sql, &[])? {
        let mut row = row.into_iter();
        let table = Table { namespace: Some(text(&mut row)), name: text(&mut row) };
        let kind = text(&mut row);
        let is_view = kind == "VIEW";
        let engine = text(&mut row);
        in_memory.push(engine.eq_ignore_ascii_case("MEMORY"));
        places.insert(table.clone(), relations.len());
        relations.push(Relation {
            table,
            is_view,
            has_snapshots: is_view || engine.eq_ignore_ascii_case("InnoDB"),
            columns: vec![],
            row: None,
            row_at: 0,
            primary_key: vec![],
            indexes: vec![],
            has_history: kind == "SYSTEM VERSIONED",
            cascades: None,
            rows: number(&mut row),
            bytes: number(&mut row),
            comment: text(&mut row),
        });
    }
    if relations.is_empty() {
        return Ok(relations);
    }
    let place = |row: &mut Row| {
        let table = Table { namespace: Some(text(row)), name: text(row) };
        places.get(&table).copied()
    };

    let srid = if maria { "NULL" } else { "srs_id" };
    let sql = format!(
        "SELECT table_schema, table_name, column_name, data_type, column_type, is_nullable, \
         character_set_name, collation_name, numeric_precision, numeric_scale, \
         datetime_precision, column_comment, \
         column_default IS NOT NULL AND column_default <> 'NULL', extra, \
         generation_expression = 'ROW END', {srid} \
         FROM information_schema.columns WHERE {here} \
         ORDER BY table_schema, table_name, ordinal_position"
    );
    for row in db.query(&sql, &[])? {
        let mut row = row.into_iter();
        // Made since the first query.
        let Some(i) = place(&mut row) else { continue };
        let mut column = Column {
            name: text(&mut row),
            kind: text(&mut row).to_lowercase(),
            ty: text(&mut row),
            nullable: yes(&mut row),
            charset: row.next().flatten(),
            collation: row.next().flatten(),
            precision: number(&mut row),
            scale: number(&mut row),
            fraction: number(&mut row),
            comment: text(&mut row),
            filled: yes(&mut row),
            ..Column::default()
        };
        let extra = text(&mut row).to_uppercase();
        column.is_end = yes(&mut row);
        column.srid = number(&mut row);
        // `DEFAULT_GENERATED` only means that the default is an expression.
        column.generated = extra.contains(" GENERATED");
        column.filled |= column.generated || extra.contains("AUTO_INCREMENT");
        match column.name == ROW {
            true => {
                relations[i].row_at = relations[i].columns.len();
                relations[i].row = Some(column);
            }
            false => relations[i].columns.push(column),
        }
    }

    let sql = format!(
        "SELECT table_schema, table_name, index_name, non_unique, column_name, sub_part, \
         index_type = 'HASH' \
         FROM information_schema.statistics WHERE {here} \
         ORDER BY table_schema, table_name, index_name, seq_in_index"
    );
    let mut last = None;
    for row in db.query(&sql, &[])? {
        let mut row = row.into_iter();
        let Some(i) = place(&mut row) else { continue };
        let name = text(&mut row);
        let unique = !yes(&mut row);
        // An expression has no name, and one that nobody knows is as good as any.
        let column = (text(&mut row), number(&mut row));
        if name == "PRIMARY" && column.0 != ROW {
            relations[i].primary_key.push(column.0.clone());
        }
        let this = Some((i, name));
        let indexes = &mut relations[i].indexes;
        if last != this {
            // Only an index on long text or bytes is of this kind here.
            let is_hidden_column = unique && yes(&mut row) && maria && !in_memory[i];
            indexes.push(Index { is_hidden_column, unique, columns: vec![] });
        }
        last = this;
        indexes.last_mut().ok_or_else(garbled)?.columns.push(column);
    }

    let native = "SELECT 1 FROM performance_schema.global_variables WHERE variable_name = \
                  'innodb_native_foreign_keys' AND variable_value = 'OFF'";
    // From 9.6 on, MySQL can do this above the storage engine, and then the log has it.
    let logged = db.version.number >= (9, 6, 0) && !db.version.is_maria();
    if !(logged && db.query(native, &[]).is_ok_and(|rows| !rows.is_empty())) {
        let here = of("constraint_schema", "table_name");
        let sql = format!(
            "SELECT constraint_schema, table_name, constraint_name, referenced_table_name \
             FROM information_schema.referential_constraints WHERE {here} \
             AND (delete_rule IN ('CASCADE', 'SET NULL', 'SET DEFAULT') \
             OR update_rule IN ('CASCADE', 'SET NULL', 'SET DEFAULT'))"
        );
        for row in db.query(&sql, &[])? {
            let mut row = row.into_iter();
            let Some(i) = place(&mut row) else { continue };
            let (name, other) = (text(&mut row), text(&mut row));
            relations[i].cascades = Some(format!("foreign key {name} to {other}"));
        }
    }

    if maria {
        let here = of("constraint_schema", "table_name");
        let sql = format!(
            "SELECT constraint_schema, table_name, constraint_name, check_clause \
             FROM information_schema.check_constraints WHERE {here} AND level = 'Column'"
        );
        for row in db.query(&sql, &[])? {
            let mut row = row.into_iter();
            let Some(i) = place(&mut row) else { continue };
            let (name, clause) = (text(&mut row), text(&mut row));
            let is_json = [quote(&name), format!("`{}`", name.replace('`', "``"))]
                .iter()
                .any(|name| clause == format!("json_valid({name})"));
            let columns = &mut relations[i].columns;
            if let Some(column) = columns.iter_mut().find(|c| c.name == name && is_json) {
                column.is_json = true;
            }
        }
    }
    Ok(relations)
}
