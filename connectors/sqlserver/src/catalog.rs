//! What the server knows about its tables.

use crate::connection::{garbled, Connection};
use elver_sdk::sql::{quote, Table};
use elver_sdk::{Error, ErrorClass, Result};
use std::collections::HashMap;

/// The name of the extended property that says what a column holds, where the server has no type
/// for it.
pub const MARK: &str = "elver_type";
/// Columns that hold numbers of any size, and JSON.
pub const NUMERIC: &str = "numeric";
pub const JSON: &str = "json";

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Column {
    pub name: String,
    /// Its number, which no other column of the table ever gets.
    pub id: i32,
    /// Such as `nvarchar`. Of a type that users made, the one it is made of.
    pub kind: String,
    /// In bytes, or -1 for no limit.
    pub length: i32,
    pub precision: u8,
    pub scale: u8,
    pub nullable: bool,
    pub collation: Option<String>,
    /// See [`MARK`].
    pub mark: Option<String>,
    /// A check of the table makes sure that it is JSON.
    pub is_json: bool,
    pub is_identity: bool,
    /// The server alone says what it holds.
    pub is_computed: bool,
    /// The server fills it in if a row does not have it.
    pub is_filled: bool,
    /// `SELECT *` leaves it out.
    pub is_hidden: bool,
    /// The user only sees a mask, not the values.
    pub is_masked: bool,
    /// The server cannot read it itself.
    pub is_encrypted: bool,
}

impl Column {
    /// The most characters, or bytes, that it holds. `None` if there is no limit.
    pub fn limit(&self) -> Option<i32> {
        let size = if matches!(&*self.kind, "nchar" | "nvarchar") { 2 } else { 1 };
        let limited = matches!(
            &*self.kind,
            "char" | "varchar" | "nchar" | "nvarchar" | "binary" | "varbinary"
        );
        (limited && self.length >= 0).then_some(self.length / size)
    }

    /// Its type as a statement writes it, without a collation.
    pub fn ty(&self) -> String {
        let (kind, p, s) = (&self.kind, self.precision, self.scale);
        match &**kind {
            "char" | "varchar" | "nchar" | "nvarchar" | "binary" | "varbinary" => {
                match self.limit() {
                    Some(limit) => format!("{kind}({limit})"),
                    None => format!("{kind}(max)"),
                }
            }
            "decimal" | "numeric" => format!("{kind}({p},{s})"),
            "time" | "datetime2" | "datetimeoffset" => format!("{kind}({s})"),
            _ => kind.clone(),
        }
    }

    /// Text in a code page, which has few characters.
    pub fn has_code_page(&self) -> bool {
        let utf8 = self.collation.as_ref().is_some_and(|c| c.to_uppercase().ends_with("_UTF8"));
        matches!(&*self.kind, "char" | "varchar" | "text") && !utf8
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Index {
    pub name: String,
    pub is_unique: bool,
    pub is_primary: bool,
    /// The rows of the table are in its order.
    pub is_clustered: bool,
    /// Only some of the rows are in it.
    pub is_partial: bool,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Tracked {
    /// The number of the table that holds the changes. It is a new one if tracking was off meanwhile.
    pub log: i64,
    /// The version of the database when tracking began, or when the table was last emptied.
    pub since: i64,
    /// When the table was altered or emptied for the last time.
    pub modified: String,
    /// Whether the user may read the changes.
    pub is_allowed: bool,
}

#[derive(Debug, Clone)]
pub struct Relation {
    pub table: Table,
    /// The number of the object. Another table of the same name has another.
    pub id: i64,
    pub is_view: bool,
    /// Held in memory, where locks and versions work in another way.
    pub in_memory: bool,
    /// How its changes are tracked, if they are.
    pub tracked: Option<Tracked>,
    /// Without the hidden ones.
    pub columns: Vec<Column>,
    pub hidden: Vec<Column>,
    pub primary_key: Vec<String>,
    pub indexes: Vec<Index>,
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

    /// Whether the server makes sure that no two rows have the same value here.
    pub fn is_unique(&self, column: &str) -> bool {
        let is_it = |i: &Index| i.is_unique && !i.is_partial && i.columns == [column];
        self.indexes.iter().any(is_it)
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
    row.next().flatten().is_some_and(|v| v == "1")
}

/// Every table and view that is the user's.
pub fn list(db: &mut Connection) -> Result<Vec<Relation>> {
    // `LIKE` would take the underscores for something else.
    read(db, "LEFT(o.name, 5) <> '_etl_' AND LEFT(o.name, 7) <> '_elver_'", &[])
}

/// `None` if there is no such table.
pub fn look_for(db: &mut Connection, table: &Table) -> Result<Option<Relation>> {
    let schema = table.namespace.as_deref().unwrap_or_default();
    // The catalog compares names as everything else on this server does.
    let mut found = read(db, "s.name = @P1 AND o.name = @P2", &[schema, &table.name])?;
    let exact = found.iter().position(|r| r.table == *table);
    let only = (found.len() == 1).then_some(0);
    Ok(exact.or(only).map(|i| found.swap_remove(i)))
}

pub fn find(db: &mut Connection, table: &Table) -> Result<Relation> {
    look_for(db, table)?.ok_or_else(|| {
        let why = format!("there is no table {}, or the user may not see it", table.label());
        Error::config(why)
    })
}

/// Whether names that differ only in case mean the same.
pub fn ignores_case(db: &mut Connection) -> Result<bool> {
    let sql = "SELECT CASE WHEN N'a' = N'A' COLLATE CATALOG_DEFAULT THEN 1 ELSE 0 END";
    Ok(db.value(sql, &[])?.as_deref() == Some("1"))
}

fn read(db: &mut Connection, which: &str, params: &[&str]) -> Result<Vec<Relation>> {
    let from = "FROM sys.objects AS o JOIN sys.schemas AS s ON s.schema_id = o.schema_id";
    let which = format!("o.type IN ('U', 'V') AND o.is_ms_shipped = 0 AND {which}");
    let sql = format!(
        "SELECT CAST(o.object_id AS bigint), s.name, o.name, \
         CAST(CASE o.type WHEN 'V' THEN 1 ELSE 0 END AS bit), t.is_memory_optimized, \
         CAST(l.object_id AS bigint), c.begin_version, CONVERT(nvarchar(30), o.modify_date, 126), \
         HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + QUOTENAME(o.name), 'OBJECT', \
          'VIEW CHANGE TRACKING'), \
         (SELECT sum(p.rows) FROM sys.partitions AS p \
          WHERE p.object_id = o.object_id AND p.index_id IN (0, 1)), \
         (SELECT sum(a.used_pages) * 8192 FROM sys.partitions AS p \
          JOIN sys.allocation_units AS a ON a.container_id = \
          CASE a.type WHEN 2 THEN p.partition_id ELSE p.hobt_id END \
          WHERE p.object_id = o.object_id AND p.index_id IN (0, 1)) \
         {from} LEFT JOIN sys.tables AS t ON t.object_id = o.object_id \
         LEFT JOIN sys.change_tracking_tables AS c ON c.object_id = o.object_id \
         LEFT JOIN sys.internal_tables AS l ON l.parent_object_id = c.object_id \
         AND l.internal_type = 209 \
         WHERE {which} ORDER BY s.name, o.name"
    );
    let mut relations = vec![];
    let mut places = HashMap::new();
    for row in db.query(&sql, params)? {
        let mut row = row.into_iter();
        let id = number(&mut row).ok_or_else(garbled)?;
        places.insert(id, relations.len());
        relations.push(Relation {
            id,
            table: Table { namespace: Some(text(&mut row)), name: text(&mut row) },
            is_view: yes(&mut row),
            in_memory: yes(&mut row),
            tracked: tracked(&mut row),
            columns: vec![],
            hidden: vec![],
            primary_key: vec![],
            indexes: vec![],
            rows: number(&mut row),
            bytes: number(&mut row),
        });
    }
    if relations.is_empty() {
        return Ok(relations);
    }

    // Since SQL Server 2022, the right to see behind masks can be given for one column.
    let own = match db.version >= 16 || db.is_azure {
        true => {
            "HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + QUOTENAME(o.name), 'OBJECT', 'UNMASK', \
             c.name, 'COLUMN')"
        }
        false => "0",
    };
    let sql = format!(
        "SELECT CAST(o.object_id AS bigint), c.name, c.column_id, \
         CASE c.system_type_id WHEN 240 THEN t.name ELSE TYPE_NAME(c.system_type_id) END, \
         CAST(c.max_length AS int), c.precision, c.scale, c.is_nullable, c.collation_name, \
         CAST(p.value AS nvarchar(100)), \
         CAST(CASE WHEN EXISTS (SELECT 1 FROM sys.check_constraints AS k \
          WHERE k.parent_object_id = c.object_id AND k.is_disabled = 0 \
          AND k.is_not_trusted = 0 AND LOWER(k.definition) IN \
          (N'(isjson(' + LOWER(QUOTENAME(c.name)) + N')=(1))', \
           N'(isjson(' + LOWER(QUOTENAME(c.name)) + N')>(0))')) THEN 1 ELSE 0 END AS bit), \
         c.is_identity, c.is_computed, \
         CAST(CASE WHEN c.default_object_id <> 0 OR c.is_identity = 1 OR c.is_computed = 1 \
          OR c.generated_always_type <> 0 OR c.system_type_id = 189 THEN 1 ELSE 0 END AS bit), \
         c.is_hidden, \
         CAST(CASE WHEN c.is_masked = 1 AND \
          coalesce(HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'UNMASK'), 0) = 0 AND \
          coalesce({own}, 0) = 0 THEN 1 ELSE 0 END AS bit), \
         CAST(CASE WHEN c.encryption_type IS NULL THEN 0 ELSE 1 END AS bit), \
         c.generated_always_type \
         {from} JOIN sys.all_columns AS c ON c.object_id = o.object_id \
         JOIN sys.types AS t ON t.user_type_id = c.user_type_id \
         LEFT JOIN sys.extended_properties AS p ON p.class = 1 AND p.major_id = o.object_id \
         AND p.minor_id = c.column_id AND p.name = N'{MARK}' \
         WHERE {which} ORDER BY o.object_id, c.column_id"
    );
    for row in db.query(&sql, params)? {
        let mut row = row.into_iter();
        // Made since the first query.
        let Some(i) = place(&places, &mut row) else { continue };
        let mut column = Column {
            name: text(&mut row),
            id: number(&mut row).unwrap_or(0),
            kind: text(&mut row).to_lowercase(),
            length: number(&mut row).unwrap_or(-1),
            precision: number(&mut row).unwrap_or(0),
            scale: number(&mut row).unwrap_or(0),
            nullable: yes(&mut row),
            collation: row.next().flatten(),
            mark: row.next().flatten(),
            is_json: yes(&mut row),
            is_identity: yes(&mut row),
            is_computed: yes(&mut row),
            is_filled: yes(&mut row),
            is_hidden: yes(&mut row),
            is_masked: yes(&mut row),
            is_encrypted: yes(&mut row),
        };
        // When a row of a temporal table was valid, and the number of a `rowversion`.
        let generated = number::<u8>(&mut row).is_some_and(|kind| kind != 0);
        column.is_computed |= generated || column.kind == "timestamp";
        match column.is_hidden {
            true => relations[i].hidden.push(column),
            false => relations[i].columns.push(column),
        }
    }

    let sql = format!(
        "SELECT CAST(o.object_id AS bigint), coalesce(i.name, N''), i.is_unique, \
         i.is_primary_key, CAST(CASE i.type WHEN 1 THEN 1 ELSE 0 END AS bit), i.has_filter, c.name \
         {from} JOIN sys.indexes AS i ON i.object_id = o.object_id \
         JOIN sys.index_columns AS x ON x.object_id = i.object_id AND x.index_id = i.index_id \
         JOIN sys.all_columns AS c ON c.object_id = x.object_id AND c.column_id = x.column_id \
         WHERE {which} AND i.is_disabled = 0 AND i.is_hypothetical = 0 AND x.key_ordinal > 0 \
         ORDER BY o.object_id, i.index_id, x.key_ordinal"
    );
    for row in db.query(&sql, params)? {
        let mut row = row.into_iter();
        let Some(i) = place(&places, &mut row) else { continue };
        let index = Index {
            name: text(&mut row),
            is_unique: yes(&mut row),
            is_primary: yes(&mut row),
            is_clustered: yes(&mut row),
            is_partial: yes(&mut row),
            columns: vec![],
        };
        let column = text(&mut row);
        let relation = &mut relations[i];
        if index.is_primary {
            relation.primary_key.push(column.clone());
        }
        // An index has a name if it has columns, and no other of its table has the same.
        if relation.indexes.last().is_none_or(|last| last.name != index.name) {
            relation.indexes.push(index);
        }
        relation.indexes.last_mut().ok_or_else(garbled)?.columns.push(column);
    }
    Ok(relations)
}

fn tracked(row: &mut Row) -> Option<Tracked> {
    let (log, since) = (number(row), number(row));
    let (modified, is_allowed) = (text(row), yes(row));
    Some(Tracked { log: log?, since: since?, modified, is_allowed })
}

fn place(places: &HashMap<i64, usize>, row: &mut Row) -> Option<usize> {
    places.get(&number(row)?).copied()
}

/// A quoted name inside a text, such as for a procedure that takes the name of a table.
pub fn named(table: &Table) -> String {
    elver_sdk::sql::literal(&match &table.namespace {
        Some(schema) => format!("{}.{}", bracket(schema), bracket(&table.name)),
        None => bracket(&table.name),
    })
}

fn bracket(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

/// A text in Unicode.
pub fn literal(text: &str) -> String {
    format!("N{}", elver_sdk::sql::literal(text))
}

/// The names of `columns`, quoted, after an alias.
pub fn of(alias: &str, column: &str) -> String {
    format!("{alias}.{}", quote(column))
}
