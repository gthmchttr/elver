//! What the server's catalog says about tables.

use crate::types::PgType;
use crate::wire::{Connection, Rows};
use elver_sdk::protocol::ColumnType;
use elver_sdk::sql::{not_own, Table, Where};
use elver_sdk::{Error, ErrorClass, Result};
use std::collections::HashMap;

/// A table, view or anything else that holds rows.
#[derive(Debug, Clone)]
pub struct Relation {
    pub oid: u32,
    pub table: Table,
    /// `r` table, `p` partitioned, `v` view, `m` materialized view, `f` foreign table.
    pub kind: char,
    pub columns: Vec<Column>,
    /// Without those that Elver could not tell from a real one: see [`UNIQUE`].
    pub primary_key: Vec<String>,
    /// Columns that are unique on their own.
    pub unique: Vec<String>,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    /// The user wants only these rows.
    pub filter: Option<Where>,
}

#[derive(Debug, Clone)]
pub struct Column {
    pub number: i16,
    pub name: String,
    pub ty: PgType,
    /// Type and modifier before domains are taken off, as the log names them.
    pub declared: (u32, i32),
    /// The transaction that last changed the column itself.
    pub changed: u32,
    pub nullable: bool,
    /// Infinity is read as an empty value.
    pub empties: bool,
    /// The server fills it in if it is left out.
    pub filled: bool,
    /// Existing rows may have got a value when the column was added.
    pub backfilled: bool,
    /// `s` stored or `v` virtual, computed from other columns.
    pub generated: Option<char>,
    /// `GENERATED ALWAYS AS IDENTITY`: takes a value only when told to.
    pub identity: bool,
}

impl Column {
    pub fn read_type(&self) -> ColumnType {
        self.ty.read().0
    }
}

impl Relation {
    /// `condition`, for the rows that are read at all.
    pub fn narrowed(&self, condition: &str) -> String {
        Where::and(self.filter.as_ref(), condition)
    }

    pub fn column(&self, name: &str) -> Result<&Column> {
        let found = self.columns.iter().find(|c| c.name == name);
        found.ok_or_else(|| {
            let why = format!("{} has no column {name:?}", self.table.sql());
            Error::new(ErrorClass::Schema, why)
        })
    }
}

/// Columns of any relation. Domains are replaced by the type below them. A NOT NULL that was never
/// checked against old rows, or does not apply to child tables, says nothing.
const COLUMNS: &str = "
WITH RECURSIVE domains(oid, base, typmod) AS (
    SELECT oid, typbasetype, typtypmod FROM pg_type WHERE typtype = 'd'
    UNION ALL
    SELECT d.oid, t.typbasetype, t.typtypmod
    FROM domains d JOIN pg_type t ON t.oid = d.base AND t.typtype = 'd'
)
SELECT a.attrelid::text, a.attnum::text, a.attname::text, t.oid::text,
    coalesce(d.typmod, a.atttypmod)::text,
    CASE WHEN d.oid IS NULL THEN format_type(a.atttypid, a.atttypmod)
        ELSE format_type(t.oid, d.typmod) END,
    CASE WHEN t.typinput = 'pg_catalog.array_in'::regproc THEN 'a' ELSE t.typtype::text END,
    (a.attnotnull AND c.relkind IN ('r', 'p') {checked})::text,
    (a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> '')::text,
    (a.atthasdef OR a.atthasmissing OR a.attidentity <> '' OR a.attgenerated <> '')::text,
    nullif(a.attgenerated::text, ''), (a.attidentity = 'a')::text,
    a.atttypid::text, a.atttypmod::text, a.xmin::text,
    EXISTS (SELECT FROM pg_cast WHERE castsource = t.oid AND casttarget = 25
        AND castmethod = 'f')::text
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
LEFT JOIN domains d ON d.oid = a.atttypid
    AND NOT EXISTS (SELECT FROM pg_type b WHERE b.oid = d.base AND b.typtype = 'd')
JOIN pg_type t ON t.oid = coalesce(d.base, a.atttypid)
WHERE a.attrelid = ANY ($1::oid[]) AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attrelid, a.attnum";

const CHECKED: &str = "AND NOT EXISTS (SELECT FROM pg_constraint n WHERE n.conrelid = a.attrelid
    AND n.contype = 'n' AND n.conkey = ARRAY[a.attnum]
    AND (NOT n.convalidated OR n.connoinherit))";

/// Indexes that guarantee no two rows have the same columns: complete, checked at once, over plain
/// columns, for every row, compared as the columns themselves are. A table with children that
/// inherit from it has no such guarantee, because each child only knows its own rows.
pub const UNIQUE: &str = "i.indisunique AND i.indisvalid AND i.indimmediate AND i.indpred IS NULL
    AND i.indexprs IS NULL AND NOT i.indisexclusion
    AND NOT EXISTS (SELECT FROM pg_inherits h WHERE h.inhparent = c.oid AND c.relkind = 'r')
    AND NOT EXISTS (
        SELECT FROM generate_series(0, i.indnkeyatts - 1) AS k
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]
        WHERE a.attcollation <> i.indcollation[k])";

fn number<N: std::str::FromStr>(value: Option<String>) -> Result<N> {
    let bad = || Error::fatal("the server's catalog holds something unexpected");
    value.and_then(|v| v.parse().ok()).ok_or_else(bad)
}

fn is(value: Option<String>) -> bool {
    value.as_deref() == Some("true")
}

pub fn columns(db: &mut Connection, oids: &[u32]) -> Result<HashMap<u32, Vec<Column>>> {
    let list = format!("{{{}}}", oids.iter().map(u32::to_string).collect::<Vec<_>>().join(","));
    let sql = COLUMNS.replace("{checked}", if db.version >= 18 { CHECKED } else { "" });
    let mut found: HashMap<u32, Vec<Column>> = HashMap::new();
    for row in db.query(&sql, &[&list])? {
        let mut row = row.into_iter();
        let mut next = || row.next().flatten();
        let relation = number(next())?;
        let (number_, name) = (number(next())?, next().unwrap_or_default());
        let mut ty = PgType {
            oid: number(next())?,
            typmod: number(next())?,
            name: next().unwrap_or_default(),
            kind: next().and_then(|k| k.chars().next()).unwrap_or('b'),
            own_text: false,
        };
        let nullable = !is(next());
        let (filled, backfilled) = (is(next()), is(next()));
        let (generated, identity) = (next().and_then(|g| g.chars().next()), is(next()));
        let declared = (number(next())?, number(next())?);
        let changed = number(next())?;
        ty.own_text = is(next());
        found.entry(relation).or_default().push(Column {
            number: number_,
            name,
            ty,
            declared,
            changed,
            nullable,
            empties: false,
            filled,
            backfilled,
            generated,
            identity,
        });
    }
    Ok(found)
}

/// Relations that match `condition` on `c` (pg_class) and `n` (pg_namespace).
fn relations(db: &mut Connection, condition: &str, params: &[&str]) -> Result<Vec<Relation>> {
    let sql = format!(
        "SELECT c.oid::text, n.nspname::text, c.relname::text, c.relkind::text,
            (SELECT array_to_json(array_agg(a.attname ORDER BY k)) FROM pg_index i,
                generate_series(0, i.indnkeyatts - 1) AS k, pg_attribute a
                WHERE i.indrelid = c.oid AND i.indisprimary AND {UNIQUE}
                AND a.attrelid = c.oid AND a.attnum = i.indkey[k])::text,
            (SELECT array_to_json(array_agg(a.attname)) FROM pg_index i, pg_attribute a
                WHERE i.indrelid = c.oid AND i.indnkeyatts = 1 AND {UNIQUE}
                AND a.attrelid = c.oid AND a.attnum = i.indkey[0])::text,
            s.rows::text, s.bytes::text
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         CROSS JOIN LATERAL (
            SELECT CASE WHEN bool_and(p.reltuples >= 0) THEN sum(p.reltuples)::int8 END AS rows,
                sum(pg_table_size(p.oid))::int8 AS bytes
            FROM (SELECT c.oid WHERE c.relkind IN ('r', 'm') UNION ALL
                SELECT relid FROM pg_partition_tree(c.oid) WHERE c.relkind = 'p' AND isleaf) AS o
            JOIN pg_class p ON p.oid = o.oid
         ) AS s
         WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND {condition}
         ORDER BY 2, 3"
    );
    let rows: Rows = db.query(&sql, params)?;
    let names = |v: Option<String>| -> Vec<String> {
        v.and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default()
    };
    let mut all = vec![];
    for row in rows {
        let mut row = row.into_iter();
        let mut next = || row.next().flatten();
        all.push(Relation {
            oid: number(next())?,
            table: Table { namespace: next(), name: next().unwrap_or_default() },
            kind: next().and_then(|k| k.chars().next()).unwrap_or('r'),
            columns: vec![],
            primary_key: names(next()),
            unique: names(next()),
            rows: next().and_then(|v| v.parse().ok()),
            bytes: next().and_then(|v| v.parse().ok()),
            filter: None,
        });
    }
    let oids: Vec<u32> = all.iter().map(|r| r.oid).collect();
    let mut columns = columns(db, &oids)?;
    for relation in &mut all {
        relation.columns = columns.remove(&relation.oid).unwrap_or_default();
    }
    Ok(all)
}

/// Everything worth offering: not the system's own tables, not single partitions, whose rows come
/// with the table they belong to, not what an extension brought, and nothing that may not be read.
pub fn list(db: &mut Connection) -> Result<Vec<Relation>> {
    let condition = format!(
        "n.nspname NOT LIKE 'pg\\_%' AND n.nspname <> 'information_schema' \
         AND n.nspname NOT LIKE '\\_timescaledb%' AND c.relpersistence <> 't' \
         AND NOT c.relispartition AND {} \
         AND NOT EXISTS (SELECT FROM pg_depend d WHERE d.classid = 'pg_class'::regclass \
             AND d.objid = c.oid AND d.deptype = 'e') \
         AND has_schema_privilege(n.oid, 'USAGE') AND has_any_column_privilege(c.oid, 'SELECT')",
        not_own("c.relname")
    );
    relations(db, &condition, &[])
}

/// The number of a relation, which is far cheaper to ask for than the rest.
pub fn oid(db: &mut Connection, table: &Table) -> Result<Option<u32>> {
    let schema = table.namespace.as_deref().unwrap_or("public");
    let sql = "SELECT c.oid::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
               WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p', 'v', 'm', 'f')";
    let found = db.query(sql, &[schema, &table.name])?.into_iter().next();
    found.map(|row| number(row.into_iter().next().flatten())).transpose()
}

pub fn look_for(db: &mut Connection, table: &Table) -> Result<Option<Relation>> {
    if oid(db, table)?.is_none() {
        return Ok(None);
    }
    let schema = table.namespace.as_deref().unwrap_or("public");
    let found = relations(db, "n.nspname = $1 AND c.relname = $2", &[schema, &table.name]);
    Ok(found?.pop())
}

pub fn find(db: &mut Connection, table: &Table) -> Result<Relation> {
    let schema = table.namespace.as_deref().unwrap_or("public");
    look_for(db, table)?.ok_or_else(|| {
        let name = Table { namespace: Some(schema.into()), name: table.name.clone() }.sql();
        Error::config(format!("there is no table or view {name}"))
    })
}
