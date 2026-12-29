//! Statements that make and change tables, and what values go through on their way into one.

use crate::catalog::{self, named, Column, Index, Relation, MARK};
use crate::connection::Connection;
use crate::types::{self, CLUSTERED, EXACT};
use elver_sdk::protocol::{ColumnType as T, Field, Schema, SchemaChange};
use elver_sdk::sql::{list, quote, Stage, Table};
use elver_sdk::{Error, ErrorClass, Result};

/// `key` becomes the primary key.
pub fn create(table: &Table, schema: &Schema, key: &[String]) -> String {
    let (columns, bytes) = columns(schema, key);
    let mut parts: Vec<_> = columns.collect();
    if !key.is_empty() {
        let order = if bytes <= CLUSTERED { "CLUSTERED" } else { "NONCLUSTERED" };
        parts.push(format!("PRIMARY KEY {order} ({})", list(key)));
    }
    format!("CREATE TABLE {} ({})", table.sql(), parts.join(", "))
}

/// The columns, and the most bytes that those of the key have together.
fn columns<'a>(
    schema: &'a Schema,
    key: &'a [String],
) -> (impl Iterator<Item = String> + 'a, usize) {
    let of_key = |f: &&Field| key.contains(&f.name);
    let name = move |f: &Field| {
        let others = schema.fields.iter().filter(of_key).filter(|o| o.name != f.name);
        types::key_name(&f.ty, &others.map(|o| &o.ty).collect::<Vec<_>>())
    };
    let bytes = schema.fields.iter().filter(of_key).map(|f| name(f).1).sum();
    let column = move |f: &Field| {
        let ty = if key.contains(&f.name) { name(f).0 } else { types::name(&f.ty) };
        definition(f, &ty)
    };
    (schema.fields.iter().map(column), bytes)
}

fn definition(f: &Field, ty: &str) -> String {
    format!("{} {ty} {}", quote(&f.name), if f.nullable { "NULL" } else { "NOT NULL" })
}

/// For a merge. A key gets the length that it has in the target, so that a longer one is refused at
/// once, but all that differ stay so.
pub fn create_stage(stage: &Stage, target: Option<&Relation>) -> String {
    let Some(target) = target else { return create_without_key(stage) };
    let column = |f: &Field| {
        let there = target.columns.iter().find(|c| c.name == f.name);
        let limit = there.filter(|_| stage.key.contains(&f.name)).and_then(Column::limit);
        let ty = match (limit, &f.ty) {
            (Some(limit), T::Binary) => format!("varbinary({limit})"),
            (Some(limit @ ..=2000), T::Text | T::Json) => {
                format!("nvarchar({limit}) COLLATE {EXACT}")
            }
            (Some(limit), ty) if types::is_long_number(ty) => {
                format!("varchar({limit}) COLLATE {EXACT}")
            }
            _ if stage.key.contains(&f.name) && f.ty == T::Text => {
                format!("nvarchar(max) COLLATE {EXACT}")
            }
            (_, ty) => types::name(ty),
        };
        definition(f, &ty)
    };
    let columns: Vec<_> = stage.schema.fields.iter().map(column).collect();
    format!("CREATE TABLE {} ({})", stage.table.sql(), columns.join(", "))
}

fn create_without_key(stage: &Stage) -> String {
    let columns: Vec<_> = columns(&stage.schema, &stage.key).0.collect();
    format!("CREATE TABLE {} ({})", stage.table.sql(), columns.join(", "))
}

/// The most bytes of a value that has a limit. The server allows twice as many, but the library then
/// says that a text has none.
pub const SHORT: usize = 4000;

/// Makes a temporary table like this one, for rows whose values all have at most [`SHORT`] bytes.
/// `None` if that would make no difference.
pub fn create_short(name: &str, relation: &Relation) -> Option<String> {
    let column = |c: &Column| {
        let has_limit = !["varchar", "nvarchar", "varbinary"].contains(&&*c.kind) || c.length >= 0;
        let length = if has_limit { c.length } else { SHORT as i32 };
        let ty = full_type(&Column { length, ..c.clone() });
        let null = if c.nullable { "NULL" } else { "NOT NULL" };
        (format!("{} {ty} {null}", quote(&c.name)), has_limit)
    };
    let (columns, have_limits): (Vec<_>, Vec<_>) = relation.columns.iter().map(column).unzip();
    let differs = have_limits.contains(&false);
    differs.then(|| format!("CREATE TABLE {name} ({})", columns.join(", ")))
}

/// Whether the server can keep the rows of this table in the order of its key.
pub fn fits_index(relation: &Relation, key: &[String]) -> bool {
    let of_key = relation.columns.iter().filter(|c| key.contains(&c.name));
    let mut bytes = 0;
    for c in of_key {
        if c.length < 0 {
            return false;
        }
        bytes += c.length as usize;
    }
    // More is allowed as long as no value makes use of it, but then an error comes late.
    bytes <= CLUSTERED
}

/// Its type with all that a statement which changes the column must repeat.
pub fn full_type(c: &Column) -> String {
    match &c.collation {
        Some(collation) => format!("{} COLLATE {collation}", c.ty()),
        None => c.ty(),
    }
}

/// Statements that change the columns of a table.
pub fn alterations(relation: &Relation, changes: &[SchemaChange]) -> Result<Vec<String>> {
    let table = relation.table.sql();
    let null = |is: bool| if is { "NULL" } else { "NOT NULL" };
    // One statement for each column, although it may change in two ways.
    let mut altered: Vec<(&Column, String, bool)> = vec![];
    let mut steps = vec![];
    for change in changes {
        let name = match change {
            SchemaChange::AddColumn { field } => {
                let ty = types::name(&field.ty);
                steps.push(format!("ALTER TABLE {table} ADD {} {ty} NULL", quote(&field.name)));
                continue;
            }
            SchemaChange::Widen { column, .. } | SchemaChange::AllowNull { column } => column,
        };
        let column = relation.column(name)?;
        let i = altered.iter().position(|a| a.0.name == *name).unwrap_or_else(|| {
            altered.push((column, full_type(column), column.nullable));
            altered.len() - 1
        });
        match change {
            SchemaChange::Widen { to, .. } => altered[i].1 = types::name(to),
            _ => altered[i].2 = true,
        }
    }
    // The server changes no column that is part of the key.
    let is_key = |a: &(&Column, String, bool)| relation.primary_key.contains(&a.0.name);
    let index = relation.indexes.iter().find(|i| i.is_primary);
    let index = index.filter(|_| altered.iter().any(is_key));
    if let Some(key) = altered.iter().find(|a| is_key(a) && a.2) {
        let why =
            format!("column {:?} is part of the primary key, so it cannot be null", key.0.name);
        return Err(Error::new(ErrorClass::Schema, why));
    }
    steps.extend(index.map(|i| format!("ALTER TABLE {table} DROP CONSTRAINT {}", quote(&i.name))));
    steps.extend(altered.iter().map(|(c, ty, nullable)| {
        format!("ALTER TABLE {table} ALTER COLUMN {} {ty} {}", quote(&c.name), null(*nullable))
    }));
    steps.extend(index.map(|i| add_key(&relation.table, i)));
    Ok(steps)
}

/// Makes this primary key once more.
pub fn add_key(table: &Table, key: &Index) -> String {
    let order = if key.is_clustered { "CLUSTERED" } else { "NONCLUSTERED" };
    let (table, name, columns) = (table.sql(), quote(&key.name), list(&key.columns));
    format!("ALTER TABLE {table} ADD CONSTRAINT {name} PRIMARY KEY {order} ({columns})")
}

/// Writes on a column what it holds.
pub fn mark(table: &Table, column: &str, mark: &str) -> String {
    let schema = catalog::literal(table.namespace.as_deref().unwrap_or_default());
    format!(
        "IF NOT EXISTS (SELECT 1 FROM sys.extended_properties WHERE class = 1 AND name = \
         N'{MARK}' AND major_id = OBJECT_ID({}) AND minor_id = COLUMNPROPERTY(major_id, {column}, \
         'ColumnId')) EXEC sys.sp_addextendedproperty N'{MARK}', N'{mark}', N'SCHEMA', {schema}, \
         N'TABLE', {}, N'COLUMN', {column}",
        named(table),
        catalog::literal(&table.name),
        column = catalog::literal(column),
    )
}

/// How a staged value goes into a column.
#[derive(Debug, PartialEq)]
pub struct Fit {
    /// Has the type of the column wherever the server would not choose it itself.
    pub value: String,
    /// Is true if the value would not stay what it is. The server fails by itself if it is too
    /// large, but rounds, replaces letters and cuts spaces without a word.
    pub changes: Option<String>,
}

pub fn fit(c: &Column, value: &str) -> Result<Fit> {
    let refused =
        |why: &str| Err(Error::config(format!("column {:?} of type {} {why}", c.name, c.ty())));
    if c.is_computed {
        return refused("is filled in by the server; leave it out of the load");
    }
    if c.is_encrypted {
        return refused("is encrypted with a key that only its clients have");
    }
    let as_is = || Fit { value: value.into(), changes: None };
    let cast = |ty: &str| Fit { value: format!("CAST({value} AS {ty})"), changes: None };
    let ty = c.ty();
    let too_long = |value: &str, unit: i32| {
        c.limit().map(|limit| format!("DATALENGTH({value}) > {}", limit * unit))
    };
    let collation = c.collation.as_deref().unwrap_or(EXACT);
    Ok(match &*c.kind {
        "nchar" | "nvarchar" => Fit {
            value: match collation == EXACT {
                true => value.into(),
                false => format!("{value} COLLATE {collation}"),
            },
            changes: too_long(value, 2),
        },
        // A number that is a text already.
        "varchar" if c.mark.is_some() => Fit { value: value.into(), changes: too_long(value, 1) },
        "char" | "varchar" | "text" => {
            let whole = format!("CAST({value} COLLATE {collation} AS varchar(max))");
            let bytes = |v: &str| format!("CAST({v} AS varbinary(max))");
            let lost = c.has_code_page().then(|| {
                let back = bytes(&format!("CAST({whole} AS nvarchar(max))"));
                format!("{back} <> {}", bytes(&format!("CAST({value} AS nvarchar(max))")))
            });
            let checks: Vec<_> = lost.into_iter().chain(too_long(&whole, 1)).collect();
            Fit {
                value: if c.kind == "text" {
                    whole
                } else {
                    format!("CAST({value} COLLATE {collation} AS {ty})")
                },
                changes: (!checks.is_empty()).then(|| checks.join(" OR ")),
            }
        }
        "binary" | "varbinary" => Fit { value: value.into(), changes: too_long(value, 1) },
        "time" | "datetime2" | "datetimeoffset" if c.scale < 6 => rounds(value, &ty, &c.kind, 6),
        "datetime" => rounds(value, &ty, "datetime2", 3),
        "smalldatetime" => rounds(value, &ty, "datetime2", 0),
        "xml" | "json" => cast(&ty),
        "hierarchyid" => Fit { value: format!("hierarchyid::Parse({value})"), changes: None },
        "sql_variant" => Fit {
            value: format!("CAST({value} AS nvarchar(4000))"),
            changes: Some(format!("DATALENGTH({value}) > 8000")),
        },
        "geometry" | "geography" => {
            return refused("needs a reference system, which a load does not have")
        }
        _ => as_is(),
    })
}

/// A time with fewer digits, or the thirds of a hundredth of a second that `datetime` has. `back` is
/// a type that holds each of them as it is read.
fn rounds(value: &str, ty: &str, back: &str, digits: u8) -> Fit {
    let cast = format!("CAST({value} AS {ty})");
    let back = format!("CAST(TRY_CAST({value} AS {ty}) AS {back}({digits}))");
    let changes = format!("{value} IS NOT NULL AND ({back} IS NULL OR {back} <> {value})");
    Fit { value: cast, changes: Some(changes) }
}

/// Whether one table can take the place of the other as far as its columns go.
pub fn same_columns(old: &Relation, new: &Relation) -> bool {
    let same = |(old, new): (&Column, &Column)| {
        let as_old = Column { id: old.id, nullable: old.nullable, ..new.clone() };
        *old == as_old && (old.nullable || !new.nullable) && !old.is_filled && !old.is_identity
    };
    old.hidden.is_empty()
        && !old.in_memory
        && old.tracked.is_none()
        && old.columns.len() == new.columns.len()
        && old.columns.iter().zip(&new.columns).all(same)
}

/// Whether something belongs to a table that another would not have in its place.
pub fn is_special(db: &mut Connection, old: &Relation, new: &Relation) -> Result<bool> {
    if !sees_dependencies(db)? {
        return Ok(true);
    }
    let id = old.id;
    let mut has = vec![
        format!("sys.foreign_keys WHERE parent_object_id = {id} OR referenced_object_id = {id}"),
        format!("sys.triggers WHERE parent_id = {id}"),
        format!("sys.check_constraints WHERE parent_object_id = {id}"),
        format!("sys.indexes WHERE object_id = {id} AND index_id > 0"),
        format!(
            "sys.columns WHERE object_id = {id} AND (is_masked = 1 OR rule_object_id <> 0 OR \
             is_sparse = 1 OR is_rowguidcol = 1 OR user_type_id <> system_type_id)"
        ),
        format!("sys.database_audit_specification_details WHERE class = 1 AND major_id = {id}"),
        // Whoever has less may not see all of this.
        format!(
            "(SELECT 1 AS x) AS o WHERE coalesce(HAS_PERMS_BY_NAME({}, 'OBJECT', 'CONTROL'), 0) = 0",
            named(&old.table)
        ),
        format!("sys.stats WHERE object_id = {id} AND user_created = 1"),
        format!("sys.database_permissions WHERE class = 1 AND major_id = {id}"),
        format!("sys.sql_expression_dependencies WHERE referenced_id = {id} AND is_schema_bound_reference = 1"),
        format!(
            "sys.extended_properties WHERE class IN (1, 7) AND major_id = {id} AND name <> N'{MARK}'"
        ),
        format!("sys.security_predicates WHERE target_object_id = {id}"),
        // Partitions, compression, and where the rows are kept.
        format!(
            "sys.partitions WHERE object_id = {id} AND (partition_number > 1 OR data_compression \
             <> 0)"
        ),
        format!(
            "sys.indexes AS a JOIN sys.indexes AS b ON a.data_space_id <> b.data_space_id WHERE \
             a.object_id = {id} AND b.object_id = {} AND a.index_id = 0 AND b.index_id = 0",
            new.id
        ),
        format!(
            "sys.tables WHERE object_id = {id} AND (temporal_type <> 0 OR is_replicated = 1 OR \
             is_merge_published = 1 OR is_tracked_by_cdc = 1 OR is_filetable = 1 OR lock_escalation \
             <> 0 OR principal_id IS NOT NULL OR text_in_row_limit <> 0 OR \
             large_value_types_out_of_row = 1)"
        ),
    ];
    if db.version >= 15 || db.is_azure {
        has.push(format!("sys.sensitivity_classifications WHERE major_id = {id}"));
    }
    any(db, &has)
}

/// Whether the server refuses to empty the table at once, or somebody would want to see each row go.
pub fn keeps_rows(db: &mut Connection, relation: &Relation) -> Result<bool> {
    if !sees_dependencies(db)? {
        return Ok(true);
    }
    let id = relation.id;
    any(
        db,
        &[
            format!("sys.foreign_keys WHERE referenced_object_id = {id}"),
            format!("sys.triggers WHERE parent_id = {id}"),
            format!("sys.sql_expression_dependencies WHERE referenced_id = {id} AND is_schema_bound_reference = 1"),
            format!(
                "sys.tables WHERE object_id = {id} AND (temporal_type <> 0 OR is_replicated = 1 OR \
                 is_merge_published = 1 OR is_tracked_by_cdc = 1)"
            ),
            // This would start to count again.
            format!("sys.identity_columns WHERE object_id = {id}"),
            // Needs a right that writing does not.
            format!(
                "(SELECT 1 AS x) AS o WHERE coalesce(HAS_PERMS_BY_NAME({}, 'OBJECT', 'ALTER'), 0) \
                 = 0",
                named(&relation.table)
            ),
        ],
    )
}

/// Whether an index leaves out rows that it has already, instead of an error.
pub fn drops_rows(db: &mut Connection, relation: &Relation) -> Result<bool> {
    any(db, &[format!("sys.indexes WHERE object_id = {} AND ignore_dup_key = 1", relation.id)])
}

/// Whether the user may ask which views depend on a table. The right to change the table is not
/// enough, and a query that names the view of the system fails without it.
fn sees_dependencies(db: &mut Connection) -> Result<bool> {
    let view = "HAS_PERMS_BY_NAME('sys.sql_expression_dependencies', 'OBJECT', 'SELECT')";
    any(db, &[format!("(SELECT 1 AS x) AS o WHERE {view} = 1")])
}

fn any(db: &mut Connection, sources: &[String]) -> Result<bool> {
    let exist: Vec<_> = sources.iter().map(|s| format!("EXISTS (SELECT 1 FROM {s})")).collect();
    let sql = format!("SELECT CASE WHEN {} THEN 1 ELSE 0 END", exist.join(" OR "));
    Ok(db.value(&sql, &[])?.as_deref() == Some("1"))
}

/// A text that sorts as the number does which `column` holds as text, however many digits it has:
/// the sign, how many digits are before the point, and all digits. The digits of negative numbers
/// are turned around.
pub fn number_order(column: &str) -> String {
    let digits = format!("REPLACE({column}, '-', '')");
    let point = format!("CHARINDEX('.', {digits} + '.')");
    let whole = format!("LEFT({digits}, {point} - 1)");
    let fraction = format!("SUBSTRING({digits}, {point} + 1, LEN({digits}))");
    let fraction = format!("REPLACE(RTRIM(REPLACE({fraction}, '0', ' ')), ' ', '0')");
    let all = format!("RIGHT(CONCAT('000000000', LEN({whole})), 10) + {whole} + '.' + {fraction}");
    format!(
        "CASE WHEN {column} LIKE '-%' THEN '0' + TRANSLATE({all}, '0123456789', '9876543210') + \
         ':' ELSE '1' + {all} END COLLATE {EXACT}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(kind: &str, length: i32) -> Column {
        Column { name: "c".into(), kind: kind.into(), length, ..Column::default() }
    }

    #[test]
    fn columns_that_cannot_be_loaded() {
        for odd in [
            Column { is_computed: true, ..column("int", 4) },
            Column { is_encrypted: true, ..column("nvarchar", 20) },
            column("geometry", -1),
        ] {
            assert_eq!(fit(&odd, "v").unwrap_err().class, ErrorClass::Config);
        }
        let as_is = Fit { value: "v".into(), changes: None };
        assert_eq!(fit(&column("int", 4), "v").unwrap(), as_is);
        let exact = Column { collation: Some(EXACT.into()), ..column("nvarchar", -1) };
        assert_eq!(fit(&exact, "v").unwrap(), as_is);
    }

    #[test]
    fn a_column_that_changes_twice_is_altered_once() {
        let column = Column { precision: 10, ..column("int", 4) };
        let relation = Relation {
            table: Table { namespace: Some("dbo".into()), name: "t".into() },
            id: 1,
            is_view: false,
            in_memory: false,
            tracked: None,
            columns: vec![column],
            hidden: vec![],
            primary_key: vec![],
            indexes: vec![],
            rows: None,
            bytes: None,
        };
        let changes = [
            SchemaChange::AllowNull { column: "c".into() },
            SchemaChange::Widen { column: "c".into(), to: T::Int64 },
        ];
        let steps = alterations(&relation, &changes).unwrap();
        assert_eq!(steps, ["ALTER TABLE \"dbo\".\"t\" ALTER COLUMN \"c\" bigint NULL"]);
    }
}
