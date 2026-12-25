//! The sink: the SDK's shared SQL sink, and how DuckDB differs.

use crate::db::{self, Db, Settings};
use crate::types::{self, NUMERIC_COMMENT};
use duckdb::Connection;
use elver_sdk::arrow::compute::{cast_with_options, CastOptions};
use elver_sdk::arrow::datatypes::DataType;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType, Field, Schema, SchemaChange, Slot, StreamId};
use elver_sdk::sql::{quote, Apply, Dialect, SqlTarget, Stage, Table};
use elver_sdk::{Cancel, Error, ErrorClass, Result, Sink, StageWriter, Target};
use std::sync::Arc;

pub struct DuckDbSink(pub Settings);

impl Sink for DuckDbSink {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        let path = &self.0.path;
        if path.exists() {
            return Db::open(&self.0, true, &[]).map(drop);
        }
        // Checking must not create anything.
        let folder = path.parent().filter(|p| !p.as_os_str().is_empty());
        match folder {
            Some(folder) if !folder.is_dir() => {
                Err(Error::config(format!("there is no directory {}", folder.display())))
            }
            _ => Ok(()),
        }
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        _cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let target = SqlTarget::open(self.dialect(streams)?, pipeline, streams, run_id)?;
        Ok(Box::new(target))
    }
}

impl DuckDbSink {
    /// Opening the file for writing is the lock: the operating system gives it to one process and
    /// takes it back when that process dies.
    fn dialect(&self, streams: &[StreamId]) -> Result<DuckDb> {
        let schemas: Vec<_> = streams.iter().filter_map(|s| s.namespace.as_deref()).collect();
        let db = Db::open(&self.0, true, &schemas)?;
        let connection = db.connect()?;
        Ok(DuckDb { connection, db })
    }
}

struct DuckDb {
    /// Holds the transaction.
    connection: Connection,
    db: Db,
}

/// What the catalog says about a column.
struct Column {
    name: String,
    duck: String,
    nullable: bool,
    default: Option<String>,
    comment: Option<String>,
}

impl DuckDb {
    fn columns(&mut self, table: &Table) -> Result<Vec<Column>> {
        let sql = "SELECT column_name, data_type, CAST(is_nullable AS VARCHAR), column_default, \
                   comment FROM duckdb_columns() WHERE database_name = $1 \
                   AND lower(schema_name) = lower($2) AND lower(table_name) = lower($3) \
                   ORDER BY column_index";
        let schema = table.namespace.as_deref().unwrap_or("main");
        let rows = db::query(&self.connection, sql, &[&self.db.catalog, schema, &table.name])?;
        let column = |row: Vec<Option<String>>| {
            let mut row = row.into_iter();
            let mut next = || row.next().flatten();
            Column {
                name: next().unwrap_or_default(),
                duck: next().unwrap_or_default(),
                nullable: next().as_deref() == Some("true"),
                default: next(),
                comment: next(),
            }
        };
        Ok(rows.into_iter().map(column).collect())
    }

    fn in_primary_key(&mut self, table: &Table, column: &str) -> Result<bool> {
        let sql = "SELECT CAST(count(*) AS VARCHAR) FROM duckdb_constraints() \
                   WHERE database_name = $1 AND lower(schema_name) = lower($2) \
                   AND lower(table_name) = lower($3) AND constraint_type = 'PRIMARY KEY' \
                   AND list_contains(constraint_column_names, $4)";
        let schema = table.namespace.as_deref().unwrap_or("main");
        let catalog = self.db.catalog.clone();
        Ok(self.count(sql, &[&catalog, schema, &table.name, column])? > 0)
    }

    /// Columns whose type would silently lose part of a value must not be written.
    fn refuse_lossy(&mut self, load: &Apply) -> Result<()> {
        let columns = self.columns(&load.target)?;
        for assign in &load.columns {
            let lossy = columns.iter().find(|c| {
                c.name == assign.column && ["TIMESTAMP_S", "TIMESTAMP_MS"].contains(&&*c.duck)
            });
            if let Some(c) = lossy {
                let why = format!(
                    "column {:?} is {}, which would cut off fractions of a second; make it TIMESTAMP",
                    c.name, c.duck
                );
                return Err(Error::new(ErrorClass::Schema, why));
            }
        }
        Ok(())
    }

    /// The target has no rows, is nothing more than its columns, and the staged table has the same
    /// ones in the same order.
    fn can_take_place(&mut self, load: &Apply) -> Result<bool> {
        let same = |now: &Column, new: &Column| {
            // The user may have forbidden nulls, which the staged table would allow again.
            let forbids = !now.nullable && new.nullable;
            !forbids && (&now.name, &now.duck, &now.comment) == (&new.name, &new.duck, &new.comment)
        };
        let (now, staged) = (self.columns(&load.target)?, self.columns(&load.staged)?);
        if now.len() != staged.len() || !now.iter().zip(&staged).all(|(a, b)| same(a, b)) {
            return Ok(false);
        }
        let any =
            format!("SELECT CAST(count(*) AS VARCHAR) FROM (FROM {} LIMIT 1)", load.target.sql());
        Ok(self.count(&any, &[])? == 0 && self.can_swap(&load.target)?)
    }

    fn mark_numeric(&mut self, table: &Table, column: &str) -> Result<()> {
        let sql = format!(
            "COMMENT ON COLUMN {}.{} IS {}",
            table.sql(),
            quote(column),
            db::literal(NUMERIC_COMMENT)
        );
        self.execute(&sql, &[])
    }

    fn count(&mut self, sql: &str, params: &[&str]) -> Result<u64> {
        let rows = self.query(sql, params)?;
        let count = rows.first().and_then(|r| r.first()?.as_deref()?.parse().ok());
        count.ok_or_else(|| Error::fatal(format!("no count from: {sql}")))
    }
}

impl Dialect for DuckDb {
    fn execute(&mut self, sql: &str, params: &[&str]) -> Result<()> {
        let done = self.connection.execute(sql, duckdb::params_from_iter(params));
        done.map(drop).map_err(db::failed)
    }

    fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        db::query(&self.connection, sql, params)
    }

    /// The open file is already locked for this process.
    fn lock(&mut self, _targets: &[Table]) -> Result<()> {
        Ok(())
    }

    fn type_name(&self, ty: &ColumnType) -> String {
        types::name(ty)
    }

    fn describe(&mut self, table: &Table) -> Result<Option<Schema>> {
        let columns = self.columns(table)?;
        if columns.is_empty() {
            return Ok(None);
        }
        let view = "SELECT CAST(count(*) AS VARCHAR) FROM duckdb_views() WHERE database_name = $1 \
                    AND lower(schema_name) = lower($2) AND lower(view_name) = lower($3)";
        let schema = table.namespace.as_deref().unwrap_or("main");
        if self.count(view, &[&self.db.catalog.clone(), schema, &table.name])? > 0 {
            let why = format!("{} is a view, so nothing can be loaded into it", table.sql());
            return Err(Error::new(ErrorClass::Schema, why));
        }
        let field = |c: Column| {
            let ty = types::target(&c.duck, c.comment.as_deref());
            Field::new(c.name, ty, c.nullable)
        };
        Ok(Some(Schema { fields: columns.into_iter().map(field).collect() }))
    }

    fn tables(&mut self, like: &Table) -> Result<Vec<Table>> {
        let sql = "SELECT table_name FROM duckdb_tables() WHERE database_name = $1 \
                   AND lower(schema_name) = lower($2) AND starts_with(lower(table_name), lower($3))";
        let schema = like.namespace.as_deref().unwrap_or("main");
        let rows = db::query(&self.connection, sql, &[&self.db.catalog, schema, &like.name])?;
        Ok(rows.into_iter().flatten().flatten().map(|name| like.sibling(name)).collect())
    }

    fn writer(&mut self, stage: &Stage, _: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let connection = self.db.connect()?;
        // One transaction per lane: dropping the writer discards its rows.
        connection.execute_batch("BEGIN").map_err(db::failed)?;
        let interrupt = connection.interrupt_handle();
        Ok(Box::new(Lane {
            connection,
            catalog: self.db.catalog.clone(),
            table: stage.table.clone(),
            cancel: cancel.clone(),
            _interrupt: cancel.on_cancel(move || interrupt.interrupt()),
            rows: 0,
        }))
    }

    fn resolve(&mut self, stream: &StreamId) -> Result<Table> {
        let namespace = stream.namespace.clone().unwrap_or_else(|| "main".into());
        let sql = "SELECT CAST(count(*) AS VARCHAR) FROM duckdb_schemas() \
                   WHERE database_name = $1 AND lower(schema_name) = lower($2)";
        if self.count(sql, &[&self.db.catalog.clone(), &namespace])? == 0 {
            self.execute(&format!("CREATE SCHEMA {}", quote(&namespace)), &[])?;
        }
        Ok(Table { namespace: Some(namespace), name: stream.name.clone() })
    }

    fn ignores_case(&self) -> bool {
        true
    }

    /// A transaction in which a statement failed commits "successfully" by rolling back, so ask it
    /// first whether it is still alive.
    fn commit(&mut self) -> Result<()> {
        self.execute("SELECT 1", &[])?;
        let unknown = |e: Error| Error::new(ErrorClass::CommitUnknown, e.message);
        self.execute("COMMIT", &[]).map_err(unknown)
    }

    fn rollback(&mut self) -> Result<()> {
        match self.execute("ROLLBACK", &[]) {
            Err(e) if !e.message.contains("no transaction is active") => Err(e),
            _ => Ok(()),
        }
    }

    /// Without the key: DuckDB cannot widen a column that is part of one.
    fn create_table(&mut self, table: &Table, schema: &Schema, _key: &[String]) -> Result<()> {
        let column = |f: &Field| {
            let not_null = if f.nullable { "" } else { " NOT NULL" };
            format!("{} {}{not_null}", quote(&f.name), types::name(&f.ty))
        };
        let columns: Vec<_> = schema.fields.iter().map(column).collect();
        self.execute(&format!("CREATE TABLE {} ({})", table.sql(), columns.join(", ")), &[])?;
        for f in schema.fields.iter().filter(|f| f.ty == ColumnType::NumericText) {
            self.mark_numeric(table, &f.name)?;
        }
        Ok(())
    }

    fn alter(
        &mut self,
        table: &Table,
        _now: &Schema,
        _new: &Schema,
        changes: &[SchemaChange],
    ) -> Result<()> {
        for change in changes {
            // A key column cannot allow null, and the key still refuses one that turns up.
            if let SchemaChange::AllowNull { column } = change {
                if self.in_primary_key(table, column)? {
                    continue;
                }
            }
            let (what, numeric) = match change {
                SchemaChange::AddColumn { field } => {
                    let what =
                        format!("ADD COLUMN {} {}", quote(&field.name), types::name(&field.ty));
                    (what, (field.ty == ColumnType::NumericText).then_some(&field.name))
                }
                SchemaChange::Widen { column, to } => {
                    let what = format!("ALTER COLUMN {} TYPE {}", quote(column), types::name(to));
                    (what, (*to == ColumnType::NumericText).then_some(column))
                }
                SchemaChange::AllowNull { column } => {
                    (format!("ALTER COLUMN {} DROP NOT NULL", quote(column)), None)
                }
            };
            let sql = format!("ALTER TABLE {} {what}", table.sql());
            self.execute(&sql, &[]).map_err(|e| {
                let why = format!(
                    "DuckDB cannot change this table, often because of an index, key or view on \
                     it; drop that or change the table yourself: {}",
                    e.message
                );
                Error::new(ErrorClass::Schema, why)
            })?;
            if let Some(column) = numeric {
                self.mark_numeric(table, column)?;
            }
        }
        Ok(())
    }

    /// An empty target takes the staged table instead of a copy of its rows. Its state, the count of
    /// its rows and the receipts are part of the same transaction either way.
    fn append(&mut self, load: &Apply) -> Result<()> {
        self.refuse_lossy(load)?;
        if self.can_take_place(load)? {
            return self.swap(&load.staged, &load.target);
        }
        self.execute(&load.insert(), &[])
    }

    /// Updates in place, which leaves rows that foreign keys point to where they are.
    fn merge(&mut self, load: &Apply) -> Result<()> {
        self.refuse_lossy(load)?;
        self.execute(&load.remove_duplicates(), &[])?;
        let steps = [load.delete(), load.update(), Some(load.insert_missing())];
        steps.into_iter().flatten().try_for_each(|sql| self.execute(&sql, &[]))
    }

    /// Only a table that is nothing more than its columns can be swapped without losing something:
    /// keys, checks, indexes, defaults, comments and the user's own types would go with it. Views
    /// name their tables, so they read the new one.
    fn can_swap(&mut self, target: &Table) -> Result<bool> {
        let columns = self.columns(target)?;
        let ours = |c: &Column| {
            let ty = types::target(&c.duck, c.comment.as_deref());
            let marked = c.comment.as_deref() == Some(NUMERIC_COMMENT);
            c.default.is_none() && (c.comment.is_none() || marked) && types::name(&ty) == c.duck
        };
        if !columns.iter().all(ours) {
            return Ok(false);
        }
        let schema = target.namespace.as_deref().unwrap_or("main");
        let catalog = self.db.catalog.clone();
        let params = [catalog.as_str(), schema, &target.name];
        let constraints = "SELECT CAST(count(*) AS VARCHAR) FROM duckdb_constraints() \
             WHERE database_name = $1 AND lower(schema_name) = lower($2) \
             AND constraint_type <> 'NOT NULL' AND (lower(table_name) = lower($3) \
             OR lower(referenced_table) = lower($3))";
        let indexes = "SELECT CAST(count(*) AS VARCHAR) FROM duckdb_indexes() \
             WHERE database_name = $1 AND lower(schema_name) = lower($2) \
             AND lower(table_name) = lower($3)";
        let comment = "SELECT CAST(count(comment) AS VARCHAR) FROM duckdb_tables() \
             WHERE database_name = $1 AND lower(schema_name) = lower($2) \
             AND lower(table_name) = lower($3)";
        for sql in [constraints, indexes, comment] {
            if self.count(sql, &params)? > 0 {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn swap(&mut self, new: &Table, target: &Table) -> Result<()> {
        // A column that allowed null keeps allowing it, whatever this load holds.
        let old = self.columns(target)?;
        for column in self.columns(new)? {
            let was_nullable = old.iter().any(|c| c.name == column.name && c.nullable);
            if was_nullable && !column.nullable {
                let sql = format!(
                    "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL",
                    new.sql(),
                    quote(&column.name)
                );
                self.execute(&sql, &[])?;
            }
        }
        self.drop_table(target)?;
        self.rename(new, target)
    }

    fn clear(&mut self, target: &Table) -> Result<()> {
        self.execute(&format!("DELETE FROM {}", target.sql()), &[]).map_err(|e| {
            if !e.message.contains("foreign key") {
                return e;
            }
            let why = format!(
                "DuckDB cannot empty {} while a foreign key points to its rows; use merge, or \
                 drop the foreign key: {}",
                target.sql(),
                e.message
            );
            Error::new(ErrorClass::Schema, why)
        })
    }

    /// Orders exact decimal text by value: DuckDB has no decimal type wide enough to cast it to.
    fn sort_key(&self, column: &str, ty: &ColumnType) -> String {
        if *ty != ColumnType::NumericText {
            return column.into();
        }
        let fraction = format!("rtrim(split_part({column}, '.', 2), '0')");
        format!(
            "CASE WHEN {column} IS NOT NULL THEN {{'positive': NOT starts_with({column}, '-'), \
             'whole': CAST(split_part({column}, '.', 1) AS BIGNUM), \
             'fraction': CASE WHEN starts_with({column}, '-') \
             THEN translate({fraction}, '0123456789', '9876543210') || ':' \
             ELSE {fraction} END}} END"
        )
    }
}

/// Appends one lane to its staging table.
struct Lane {
    connection: Connection,
    catalog: String,
    table: Table,
    cancel: Cancel,
    _interrupt: elver_sdk::cancel::HookGuard,
    rows: u64,
}

impl StageWriter for Lane {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.cancel.check()?;
        let rows = batch.num_rows() as u64;
        let batch = fit_decimals(batch)?;
        let schema = self.table.namespace.as_deref().unwrap_or("main");
        let mut appender = self
            .connection
            .appender_to_catalog_and_db(&self.table.name, &self.catalog, schema)
            .map_err(db::failed)?;
        appender.append_record_batch(batch).map_err(db::failed)?;
        appender.flush().map_err(db::failed)?;
        self.rows += rows;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        self.connection.execute_batch("COMMIT").map_err(db::failed)?;
        Ok(self.rows)
    }
}

/// Matches decimals that DuckDB declares differently, see [`types::decimal`].
fn fit_decimals(batch: RecordBatch) -> Result<RecordBatch> {
    let unfit = |ty: &DataType| match ty {
        DataType::Decimal128(p, s) => {
            let (precision, scale) = types::decimal(*p, *s);
            (precision, scale as i8) != (*p, *s)
        }
        _ => false,
    };
    let schema = batch.schema();
    if !schema.fields().iter().any(|f| unfit(f.data_type())) {
        return Ok(batch);
    }
    let bad =
        |e: elver_sdk::arrow::error::ArrowError| Error::new(ErrorClass::Schema, e.to_string());
    // Arrow's own error would show the value.
    let too_long = |name: &str, ty: &DataType| {
        let why = format!("column {name:?}: a number has too many digits for {ty} in DuckDB");
        Error::new(ErrorClass::Schema, why)
    };
    let options = CastOptions { safe: false, ..CastOptions::default() };
    let mut fields = vec![];
    let mut columns = vec![];
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let (mut field, mut column) = (field.as_ref().clone(), column.clone());
        if let DataType::Decimal128(p, s) = field.data_type() {
            let (precision, scale) = types::decimal(*p, *s);
            let ty = DataType::Decimal128(precision, scale as i8);
            column = cast_with_options(&column, &ty, &options)
                .map_err(|_| too_long(field.name(), &ty))?;
            field = field.with_data_type(ty);
        }
        fields.push(field);
        columns.push(column);
    }
    let schema = Arc::new(elver_sdk::arrow::datatypes::Schema::new(fields));
    RecordBatch::try_new(schema, columns).map_err(bad)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transaction_that_failed_is_never_reported_as_committed() {
        let path = std::env::temp_dir().join(format!("elver-commit-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let settings = Settings::new(&serde_json::json!({ "path": path })).unwrap();
        let mut db = DuckDbSink(settings).dialect(&[]).unwrap();
        db.rollback().unwrap();
        db.execute("CREATE TABLE t (id INTEGER NOT NULL)", &[]).unwrap();
        db.begin().unwrap();
        db.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
        assert!(db.execute("INSERT INTO t VALUES (NULL)", &[]).is_err());
        // DuckDB itself answers COMMIT here without an error, having rolled back.
        let refused = db.commit().unwrap_err();
        assert_ne!(refused.class, ErrorClass::CommitUnknown);
        db.rollback().unwrap();
        assert_eq!(db.count("SELECT CAST(count(*) AS VARCHAR) FROM t", &[]).unwrap(), 0);
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
