//! The source. The file is opened for reading only, so no process can change it while this one has
//! it open: every partition of every stream sees the same rows, whichever connection reads them.

use crate::db::{self, Db, Settings};
use crate::types::{self, Read, Shape};
use duckdb::Connection;
use elver_sdk::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use elver_sdk::arrow::compute::{
    cast_with_options, concat_batches, filter_record_batch, nullif, CastOptions,
};
use elver_sdk::arrow::datatypes::{
    DataType, Date32Type, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{
    Bound, ColumnType as T, CursorBounds, CursorValue, Field, OpenSpec, Partition, ReadMode,
    ReadSpec, Schema, StreamId, StreamInfo, StreamPlan, Window,
};
use elver_sdk::reject::{json_object, json_value};
use elver_sdk::rows::is_json;
use elver_sdk::sql::{condition, literal, not_own, quote, Cursor, Infinite, Table, Where};
use elver_sdk::{
    ByStream, Cancel, Error, ErrorClass, LaneWriter, Reject, Result, Snapshot, Source,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// A batch is sent once it has this many rows or bytes.
const BATCH_ROWS: usize = 32_768;
const BATCH_BYTES: usize = 16 << 20;
/// DuckDB works in vectors of this many rows; partitions are not cut finer.
const VECTOR: u64 = 2048;

pub struct DuckDbSource {
    pub settings: Settings,
    pub filters: ByStream<Option<Where>>,
    pub infinite: ByStream<Infinite>,
}

/// A table or view as it is in the file.
struct Relation {
    table: Table,
    columns: Vec<Column>,
    view: bool,
    filter: Option<Where>,
}

struct Column {
    name: String,
    duck: String,
    nullable: bool,
    /// Infinity is read as an empty value.
    empties: bool,
    /// `None` if Elver cannot carry the type.
    read: Option<Read>,
}

impl Column {
    fn refusal(&self, table: &Table) -> Error {
        let why = format!(
            "column {:?} of {} is {}, which Elver cannot carry exactly; leave it out of the \
             selected columns, or read it through a view that converts it",
            self.name,
            table.sql(),
            self.duck
        );
        Error::new(ErrorClass::Schema, why)
    }
}

impl Source for DuckDbSource {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        Db::open(&self.settings, false, &[]).map(drop)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let db = Db::open(&self.settings, false, &[])?;
        let connection = db.connect()?;
        let interrupt = connection.interrupt_handle();
        let _guard = cancel.on_cancel(move || interrupt.interrupt());
        let mut found = vec![];
        for (table, rows) in relations(&db, &connection)? {
            cancel.check()?;
            let relation = match describe(&db, &connection, &table) {
                Ok(relation) => relation,
                // A view over a file or table that has gone must not hide all the others.
                Err(e) => {
                    eprintln!("{} is not listed: {}", table.sql(), e.message);
                    continue;
                }
            };
            let field = |c: &Column| {
                // Listed all the same, so that selecting it fails instead of silently lacking it.
                let ty = c.read.as_ref().map_or(T::Text, |r| r.ty.clone());
                Field::new(&c.name, ty, c.nullable)
            };
            let rounds = |c: &&Column| {
                let nested = c.read.as_ref().is_some_and(|r| r.shape == Shape::Nested);
                nested && c.duck.contains("JSON")
            };
            let rounded: Vec<_> =
                relation.columns.iter().filter(rounds).map(|c| quote(&c.name)).collect();
            let loses = (!rounded.is_empty()).then(|| {
                format!(
                    "DuckDB rounds decimals in JSON inside a list or struct to about 17 digits, in \
                     {}; a view that casts them to VARCHAR keeps all digits",
                    rounded.join(", ")
                )
            });
            let schema = Schema { fields: relation.columns.iter().map(field).collect() };
            let primary_key = keys(&db, &connection, &table, "= 'PRIMARY KEY'")?;
            let id = StreamId { namespace: table.namespace.clone(), name: table.name.clone() };
            let filter = self.filters.of(&id)?.as_ref();
            let filter = filter.map(|f| f.told(check(&connection, &table, f))).transpose()?;
            found.push(StreamInfo {
                id,
                schema,
                primary_key: primary_key.into_iter().next().unwrap_or_default(),
                // How many a filter leaves only reading them would tell.
                est_rows: rows.filter(|_| filter.is_none()),
                est_bytes: None,
                filter,
                resume: Default::default(),
                loses,
            });
        }
        Ok(found)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        if spec.mode != ReadMode::Table {
            return Err(Error::config("DuckDB keeps no change log to continue from"));
        }
        let schemas: Vec<_> =
            spec.streams.iter().filter_map(|s| s.stream.namespace.as_deref()).collect();
        let db = Db::open(&self.settings, false, &schemas)?;
        let connection = db.connect()?;
        let interrupt = connection.interrupt_handle();
        let _guard = cancel.on_cancel(move || interrupt.interrupt());
        let mut relations = vec![];
        let mut bounds = vec![];
        for stream in &spec.streams {
            let mut relation = describe(&db, &connection, &(&stream.stream).into())?;
            relation.filter = self.filters.of(&stream.stream)?.clone();
            if let Some(filter) = &relation.filter {
                check(&connection, &relation.table, filter)?;
            }
            let id = &stream.stream;
            infinite(&db, &connection, self.infinite.of(id)?, &mut relation)?;
            bounds.push(match &stream.cursor {
                Some(cursor) => Some(cursor_bounds(&db, &connection, &relation, cursor)?),
                None => None,
            });
            relations.push(relation);
        }
        Ok(Box::new(View { db: std::sync::Mutex::new(db), relations, bounds }))
    }
}

/// Marks the columns that read infinity as an empty value.
fn infinite(
    db: &Db,
    connection: &Connection,
    rules: &Infinite,
    relation: &mut Relation,
) -> Result<()> {
    let kind = |c: &Column| match c.read.as_ref()?.ty {
        T::Date => Some(false),
        T::Timestamp { .. } => Some(true),
        _ => None,
    };
    let columns = relation.columns.iter().map(|c| (c.name.as_str(), kind(c), c.nullable));
    let elsewhere = |name: &str, timestamp: bool| {
        let types = match timestamp {
            true => "'TIMESTAMP', 'TIMESTAMP_S', 'TIMESTAMP_MS', 'TIMESTAMP WITH TIME ZONE'",
            false => "'DATE'",
        };
        let sql = format!(
            "SELECT 'true' FROM duckdb_columns() WHERE database_name = $1 AND column_name = $2 \
             AND data_type IN ({types}) LIMIT 1"
        );
        Ok(!db::query(connection, &sql, &[&db.catalog, name])?.is_empty())
    };
    let emptied = rules.emptied(&relation.table.sql(), columns, elsewhere)?;
    for (column, empties) in relation.columns.iter_mut().zip(emptied) {
        column.empties = empties;
    }
    Ok(())
}

/// Every table and view, with DuckDB's estimate of its rows.
fn relations(db: &Db, connection: &Connection) -> Result<Vec<(Table, Option<u64>)>> {
    // What Elver itself keeps is not data.
    let sql = format!(
        "SELECT schema_name, table_name, CAST(estimated_size AS VARCHAR) \
         FROM duckdb_tables() WHERE database_name = $1 AND NOT internal AND {} \
         UNION ALL SELECT schema_name, view_name, NULL FROM duckdb_views() \
         WHERE database_name = $1 AND NOT internal AND {} ORDER BY 1, 2",
        not_own("table_name"),
        not_own("view_name")
    );
    let relation = |row: Vec<Option<String>>| {
        let mut row = row.into_iter();
        let namespace = row.next().flatten();
        let name = row.next().flatten().unwrap_or_default();
        (Table { namespace, name }, row.next().flatten().and_then(|n| n.parse().ok()))
    };
    Ok(db::query(connection, &sql, &[&db.catalog])?.into_iter().map(relation).collect())
}

fn describe(db: &Db, connection: &Connection, table: &Table) -> Result<Relation> {
    let namespace = table.namespace.as_deref().unwrap_or("main");
    let params = [db.catalog.as_str(), namespace, &table.name];
    let found = "SELECT schema_name, table_name, 'false' FROM duckdb_tables() \
                 WHERE database_name = $1 AND lower(schema_name) = lower($2) \
                 AND lower(table_name) = lower($3) \
                 UNION ALL SELECT schema_name, view_name, 'true' FROM duckdb_views() \
                 WHERE database_name = $1 AND lower(schema_name) = lower($2) \
                 AND lower(view_name) = lower($3)";
    let Some(row) = db::query(connection, found, &params)?.into_iter().next() else {
        let why = format!("there is no table or view {}", table.sql());
        return Err(Error::config(why));
    };
    let view = row[2].as_deref() == Some("true");
    if view {
        // Binds it, so that a broken view fails here and its columns are current.
        let sql = format!("DESCRIBE {}", table.sql());
        db::query(connection, &sql, &[])?;
    }
    let columns = "SELECT column_name, data_type, CAST(is_nullable AS VARCHAR), comment \
                   FROM duckdb_columns() WHERE database_name = $1 \
                   AND lower(schema_name) = lower($2) AND lower(table_name) = lower($3) \
                   ORDER BY column_index";
    let column = |row: Vec<Option<String>>| {
        let mut row = row.into_iter();
        let mut next = || row.next().flatten();
        let name = next().unwrap_or_default();
        let duck = next().unwrap_or_default();
        // A view cannot promise it.
        let nullable = next().as_deref() == Some("true") || view;
        let read = types::of(&duck, next().as_deref());
        Column { name, duck, nullable, empties: false, read }
    };
    let columns = db::query(connection, columns, &params)?.into_iter().map(column).collect();
    Ok(Relation { table: table.clone(), columns, view, filter: None })
}

/// Is this a condition for the rows of the table?
fn check(connection: &Connection, table: &Table, filter: &Where) -> Result<()> {
    filter.check(&table.sql(), |sql| {
        // Preparing several statements would run all but the last, so DuckDB only parses it first.
        let parse = "SELECT s ->> 'error_type', s ->> 'error_message', \
                     CAST(json_array_length(s, 'statements') AS VARCHAR) \
                     FROM (SELECT json_serialize_sql($1::VARCHAR) AS s)";
        let parsed = db::query(connection, parse, &[sql])?.pop().unwrap_or_default();
        match &parsed[..] {
            [Some(kind), Some(why), _] if kind == "parser" => {
                return Err(Error::config(why.clone()));
            }
            [None, _, Some(n)] if n == "1" => {}
            _ => return Err(Error::config("it is more than one condition")),
        }
        let statement = connection.prepare(sql).map_err(db::failed)?;
        match statement.parameter_count() {
            0 => Ok(()),
            _ => Err(Error::config("it has parameters, which nothing gives a value")),
        }
    })?;
    // DuckDB would turn any other value into true or false, or fail once it reads the rows.
    let describe = format!("DESCRIBE SELECT {} FROM {}", filter.sql(), table.sql());
    let types = db::query(connection, &describe, &[])?.into_iter().map(|mut c| c.swap_remove(1));
    match types.flatten().find(|ty| ty != "BOOLEAN") {
        None => Ok(()),
        Some(ty) => Err(Error::config(format!(
            "`where` cannot be used for {}: it must be true or false, but gives {ty}",
            table.sql()
        ))),
    }
}

/// The columns of each constraint of a kind.
fn keys(db: &Db, connection: &Connection, table: &Table, kind: &str) -> Result<Vec<Vec<String>>> {
    let sql = format!(
        "SELECT CAST(constraint_index AS VARCHAR), unnest(constraint_column_names) \
         FROM duckdb_constraints() WHERE database_name = $1 AND lower(schema_name) = lower($2) \
         AND lower(table_name) = lower($3) AND constraint_type {kind}"
    );
    let namespace = table.namespace.as_deref().unwrap_or("main");
    let mut keys: Vec<(Option<String>, Vec<String>)> = vec![];
    for row in db::query(connection, &sql, &[&db.catalog, namespace, &table.name])? {
        let mut row = row.into_iter();
        let (index, column) = (row.next().flatten(), row.next().flatten().unwrap_or_default());
        match keys.iter_mut().find(|k| k.0 == index) {
            Some((_, columns)) => columns.push(column),
            None => keys.push((index, vec![column])),
        }
    }
    Ok(keys.into_iter().map(|k| k.1).collect())
}

impl Relation {
    /// `condition`, for the rows that are read at all.
    fn narrowed(&self, condition: &str) -> String {
        Where::and(self.filter.as_ref(), condition)
    }

    fn column(&self, name: &str) -> Result<&Column> {
        let found = self.columns.iter().find(|c| c.name == name);
        found.ok_or_else(|| {
            let why = format!("{} has no column {name:?}", self.table.sql());
            Error::new(ErrorClass::Schema, why)
        })
    }
}

fn cursor_kind(column: &Column) -> Result<Cursor> {
    let ty = column.read.as_ref().map(|r| &r.ty);
    let kind = match (column.duck.as_str(), ty) {
        // They are numbers here, whatever they are read as.
        ("UBIGINT" | "HUGEINT" | "UHUGEINT" | "BIGNUM", _) => Some(Cursor::Decimal),
        ("VARCHAR", Some(T::Text)) => Some(Cursor::Text),
        // Other types do not sort as the text they are read as.
        (_, Some(T::Text | T::NumericText)) => None,
        (_, ty) => ty.and_then(Cursor::of),
    };
    kind.ok_or_else(|| Cursor::refused(&column.name, &column.duck))
}

fn cursor_bounds(
    db: &Db,
    connection: &Connection,
    relation: &Relation,
    cursor: &str,
) -> Result<CursorBounds> {
    let column = relation.column(cursor)?;
    let kind = cursor_kind(column)?;
    let c = quote(&column.name);
    let infinite = match kind {
        Cursor::Date | Cursor::Timestamp { .. } => format!("count(*) FILTER (NOT isfinite({c}))"),
        _ => "0".into(),
    };
    let max = match kind {
        Cursor::Date => {
            format!("date_diff('day', DATE '1970-01-01', max({c}) FILTER (isfinite({c})))")
        }
        Cursor::Timestamp { .. } => format!("epoch_us(max({c}) FILTER (isfinite({c})))"),
        _ => format!("max({c})"),
    };
    let sql = format!(
        "SELECT CAST({max} AS VARCHAR), CAST(count(*) - count({c}) AS VARCHAR), \
         CAST({infinite} AS VARCHAR) FROM {} WHERE {}",
        relation.table.sql(),
        relation.narrowed("true")
    );
    let row = db::query(connection, &sql, &[])?.into_iter().next().unwrap_or_default();
    let [max, nulls, infinite] =
        <[Option<String>; 3]>::try_from(row).map_err(|_| Error::fatal("no cursor bounds"))?;
    if infinite.as_deref() != Some("0") {
        let why = format!("cursor column {cursor:?} holds infinity, which no window can end at");
        return Err(Error::new(ErrorClass::BadData, why));
    }
    let unique = keys(db, connection, &relation.table, "IN ('PRIMARY KEY', 'UNIQUE')")?;
    Ok(CursorBounds {
        max: max.map(|v| kind.value(v)).transpose()?,
        unique: unique.iter().any(|k| k.len() == 1 && k[0] == column.name),
        has_nulls: nulls.as_deref() != Some("0"),
    })
}

/// The rows a window selects, as a condition.
fn inside(relation: &Relation, window: &Window) -> Result<String> {
    let column = relation.column(&window.cursor)?;
    let kind = cursor_kind(column)?;
    let c = quote(&column.name);
    // Coarser timestamps are compared as microseconds, which bounds are given in.
    let compared = match column.duck.as_str() {
        "TIMESTAMP_S" | "TIMESTAMP_MS" => format!("CAST({c} AS TIMESTAMP)"),
        _ => c.clone(),
    };
    let value = |bound: &Bound| -> Result<Option<String>> {
        let duck = &column.duck;
        Ok(Some(match (&kind, &bound.value) {
            (Cursor::Int, CursorValue::Int(v)) => format!("CAST('{v}' AS BIGINT)"),
            (Cursor::Decimal, CursorValue::Decimal(v)) => {
                format!("CAST({} AS {duck})", literal(v))
            }
            (Cursor::Date, CursorValue::Date(v)) => format!("(DATE '1970-01-01' + ({v}))"),
            (Cursor::Timestamp { utc: false }, CursorValue::TimestampMicros { micros, .. }) => {
                format!("make_timestamp(CAST('{micros}' AS BIGINT))")
            }
            (Cursor::Timestamp { utc: true }, CursorValue::TimestampMicros { micros, .. }) => {
                format!("make_timestamptz(CAST('{micros}' AS BIGINT))")
            }
            (Cursor::Text, CursorValue::Text(v)) => literal(v),
            _ => return Ok(None),
        }))
    };
    condition(window, &c, &compared, value)
}

/// One open read of one or more streams.
struct View {
    db: std::sync::Mutex<Db>,
    relations: Vec<Relation>,
    bounds: Vec<Option<CursorBounds>>,
}

impl View {
    fn connect(&self) -> Result<Connection> {
        self.db.lock().map_err(|_| Error::fatal("a read failed badly"))?.connect()
    }

    fn relation(&self, stream: usize) -> Result<&Relation> {
        self.relations.get(stream).ok_or_else(|| Error::fatal("no such stream"))
    }

    /// Ranges of row ids that cover the rows `filter` selects. Views and tables with a column of
    /// their own called `rowid` have none to use, and are read whole.
    ///
    /// The ranges span the selected rows only: a window of a cursor often lies in a small part of
    /// the table, where ranges over the whole table would leave all but one lane without rows.
    fn ranges(&self, relation: &Relation, filter: &str, wanted: u32) -> Result<Vec<String>> {
        let own = relation.columns.iter().any(|c| c.name.eq_ignore_ascii_case("rowid"));
        if relation.view || own || wanted <= 1 {
            return Ok(vec!["true".into()]);
        }
        let sql = format!(
            "SELECT CAST(min(rowid) AS VARCHAR), CAST(max(rowid) AS VARCHAR) FROM {} \
             WHERE {filter}",
            relation.table.sql()
        );
        let row = db::query(&self.connect()?, &sql, &[])?.into_iter().next().unwrap_or_default();
        let ids: Vec<u64> = row.iter().filter_map(|v| v.as_deref()?.parse().ok()).collect();
        let [first, last] = ids[..] else { return Ok(vec!["true".into()]) };
        let step = (last - first + 1).div_ceil(u64::from(wanted)).next_multiple_of(VECTOR);
        let starts = (first..=last).step_by(step as usize);
        let range = |from: u64| match from + step {
            to if to > last => format!("rowid >= {from}"),
            to => format!("rowid >= {from} AND rowid < {to}"),
        };
        Ok(starts.map(range).collect())
    }
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.bounds.get(stream).cloned().flatten()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let relation = self.relation(stream)?;
        let columns: Vec<&Column> = match &spec.columns {
            Some(names) => names.iter().map(|n| relation.column(n)).collect::<Result<_>>()?,
            None => relation.columns.iter().collect(),
        };
        let mut fields = vec![];
        let mut selected = vec![];
        for column in columns {
            let Some(read) = &column.read else { return Err(column.refusal(&relation.table)) };
            fields.push(Field::new(&column.name, read.ty.clone(), column.nullable));
            let name = quote(&column.name);
            selected.push(match (read.shape, read.cast) {
                (Shape::Nested, _) => format!("CAST(to_json({name}) AS VARCHAR)"),
                (Shape::Json, _) => format!("CAST({name} AS VARCHAR)"),
                (_, Some("BLOB")) => format!("unhex(replace(CAST({name} AS VARCHAR), '-', ''))"),
                (_, Some(to)) => format!("CAST({name} AS {to})"),
                (_, None) => name,
            });
        }
        let window = spec.window.as_ref().map(|w| inside(relation, w)).transpose()?;
        let select = format!("SELECT {} FROM {}", selected.join(", "), relation.table.sql());
        let filter = relation.narrowed(window.as_deref().unwrap_or("true"));
        let partition = |(index, range): (usize, String)| {
            let sql = match (&window, &relation.filter) {
                (None, None) => format!("{select} WHERE {range}"),
                _ => format!("{select} WHERE {range} AND {filter}"),
            };
            Partition { index: index as u32, descriptor: json!({ "sql": sql }) }
        };
        let ranges = self.ranges(relation, &filter, spec.target_partitions)?;
        let primary = {
            let db = self.db.lock().map_err(|_| Error::fatal("a read failed badly"))?;
            keys(&db, &db.connect()?, &relation.table, "= 'PRIMARY KEY'")?
        };
        Ok(StreamPlan {
            schema: Schema { fields },
            changes: false,
            key: primary.into_iter().next().unwrap_or_default(),
            partitions: ranges.into_iter().enumerate().map(partition).collect(),
        })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let relation = self.relation(stream)?;
        let sql = partition.descriptor.get("sql").and_then(Value::as_str);
        let sql = sql.ok_or_else(|| Error::fatal("unreadable partition"))?;
        let nested: Vec<bool> = schema
            .fields()
            .iter()
            .map(|f| {
                let read = relation.column(f.name())?.read.as_ref();
                Ok(read.is_some_and(|r| r.shape != Shape::Plain))
            })
            .collect::<Result<_>>()?;

        let connection = self.connect()?;
        let interrupt = connection.interrupt_handle();
        let _guard = cancel.on_cancel(move || interrupt.interrupt());
        let mut statement = connection.prepare(sql).map_err(db::failed)?;
        let mut pending: Vec<RecordBatch> = vec![];
        let (mut rows, mut bytes) = (0, 0);
        for batch in statement.stream_arrow([]).map_err(db::failed)? {
            cancel.check()?;
            let batch = convert(batch.map_err(db::failed)?, &schema)?;
            let batch = drop_bad(batch, &nested, relation, out)?;
            rows += batch.num_rows();
            bytes += batch.get_array_memory_size();
            pending.push(batch);
            if rows >= BATCH_ROWS || bytes >= BATCH_BYTES {
                send(&schema, &mut pending, out)?;
                (rows, bytes) = (0, 0);
            }
        }
        cancel.check()?;
        send(&schema, &mut pending, out)
    }
}

fn arrow_failed(e: elver_sdk::arrow::error::ArrowError) -> Error {
    Error::fatal(format!("could not convert what DuckDB returned: {e}"))
}

fn send(schema: &SchemaRef, pending: &mut Vec<RecordBatch>, out: &mut LaneWriter) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch = concat_batches(schema, pending.iter()).map_err(arrow_failed)?;
    pending.clear();
    out.send(&batch)
}

/// Gives DuckDB's columns the exact types the plan announced, failing rather than altering.
/// Arrow's own errors would show the value.
fn convert(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let options = CastOptions { safe: false, ..CastOptions::default() };
    let columns = batch.columns().iter().zip(schema.fields()).map(|(column, field)| {
        cast_with_options(column, field.data_type(), &options).map_err(|_| {
            let (name, from, to) = (field.name(), column.data_type(), field.data_type());
            Error::fatal(format!("column {name:?}: not every {from} of DuckDB is a {to}"))
        })
    });
    let columns = columns.collect::<Result<Vec<ArrayRef>>>()?;
    RecordBatch::try_new(schema.clone(), columns).map_err(arrow_failed)
}

/// An infinite date or timestamp as DuckDB writes it. Arrow only has the number behind it.
fn endless(column: &ArrayRef, row: usize) -> Option<&'static str> {
    let positive = match column.data_type() {
        DataType::Date32 => match column.as_primitive::<Date32Type>().value(row) {
            i32::MAX => true,
            v if v == -i32::MAX => false,
            _ => return None,
        },
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            match column.as_primitive::<TimestampMicrosecondType>().value(row) {
                i64::MAX => true,
                v if v == -i64::MAX => false,
                _ => return None,
            }
        }
        _ => return None,
    };
    Some(if positive { "infinity" } else { "-infinity" })
}

/// Rejects rows with values that only DuckDB has: infinite dates and timestamps, unless they are to
/// be empty, and JSON made of numbers JSON does not have. Also those without a value that the target needs. A row is rejected
/// once, for the first of its columns that is bad.
fn drop_bad(
    batch: RecordBatch,
    nested: &[bool],
    relation: &Relation,
    out: &mut LaneWriter,
) -> Result<RecordBatch> {
    let mut bad: BTreeMap<usize, (usize, Option<&str>)> = BTreeMap::new();
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    for (i, (column, &nested)) in batch.columns().iter().zip(nested).enumerate() {
        let mut add = |row, why| {
            bad.entry(row).or_insert((i, why));
        };
        let present = |row: &usize| column.is_valid(*row);
        if relation.column(schema.field(i).name())?.empties {
            let infinite = (0..batch.num_rows()).map(|row| Some(endless(column, row).is_some()));
            columns[i] = nullif(column, &infinite.collect()).map_err(arrow_failed)?;
            continue;
        }
        match column.data_type() {
            DataType::Date32 => {
                let values = column.as_primitive::<Date32Type>().values();
                let infinite = |(_, v): &(usize, &i32)| **v == i32::MAX || **v == -i32::MAX;
                let rows = values.iter().enumerate().filter(infinite).map(|(row, _)| row);
                rows.filter(present).for_each(|row| add(row, Some("an infinite date")));
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                let values = column.as_primitive::<TimestampMicrosecondType>().values();
                let infinite = |(_, v): &(usize, &i64)| **v == i64::MAX || **v == -i64::MAX;
                let rows = values.iter().enumerate().filter(infinite).map(|(row, _)| row);
                rows.filter(present).for_each(|row| add(row, Some("an infinite timestamp")));
            }
            DataType::Utf8 if nested => {
                let values = column.as_string::<i32>().iter().enumerate();
                let rows = values.filter(|(_, v)| v.is_some_and(|v| !only_json(v)));
                rows.for_each(|(row, _)| add(row, Some("NaN or infinity, which JSON lacks")));
            }
            _ => {}
        }
        if column.null_count() > 0 && out.required().contains(&i) {
            (0..batch.num_rows()).filter(|row| !present(row)).for_each(|row| add(row, None));
        }
    }
    let emptied = RecordBatch::try_new(schema.clone(), columns).map_err(arrow_failed)?;
    if bad.is_empty() {
        return Ok(emptied);
    }
    let mut keep = vec![true; batch.num_rows()];
    for (row, (column, why)) in bad {
        keep[row] = false;
        let reject = Reject::value(out, schema.field(column).name(), why, || {
            let value = |column: &ArrayRef| {
                endless(column, row).map_or_else(|| json_value(column, row), Value::from)
            };
            let names = schema.fields().iter().map(|f| f.name().as_str());
            json_object(names.zip(batch.columns().iter().map(value)))
        });
        out.reject(reject.of(relation.table.label()))?;
    }
    filter_record_batch(&emptied, &BooleanArray::from(keep)).map_err(arrow_failed)
}

fn only_json(text: &str) -> bool {
    // Only these two can come from DuckDB and are not JSON, so most values need no parsing.
    let suspicious = |w: &[u8]| w.eq_ignore_ascii_case(b"nan") || w.eq_ignore_ascii_case(b"inf");
    !text.as_bytes().windows(3).any(suspicious) || is_json(text)
}
