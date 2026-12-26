//! The sink: the SDK's shared SQL sink, and how Postgres differs.

use crate::catalog::{self, Column, Relation};
use crate::encode;
use crate::settings::Settings;
use crate::types::{self, column_list, PgType, Shape, BPCHAR};
use crate::wire::{code, literal, reason, Canceller, Connection};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::cancel::HookGuard;
use elver_sdk::protocol::{ColumnType, Field, Schema, SchemaChange, Slot, StreamId, StreamLoad};
use elver_sdk::sql::{quote, Apply, Dialect, SqlTarget, Stage, Table};
use elver_sdk::{ByStream, Cancel, Error, ErrorClass, Result, Sink, StageWriter, Target};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How long to wait for a load of the same table to end. A process that was killed is noticed
/// within a second or two; for one that is alive, waiting is up to the runner.
const PATIENCE: Duration = Duration::from_secs(3);

pub struct PostgresSink {
    pub settings: Settings,
    pub tables: ByStream<Options>,
}

/// What each table may have for itself.
#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// Of new JSON columns.
    pub jsonb: bool,
    /// Seconds that a statement may wait for others to release a table.
    pub lock_timeout: i64,
}

impl Sink for PostgresSink {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        Connection::open(&self.settings, cancel).map(drop)
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let options = streams.iter().map(|s| Ok((s, *self.tables.of(s)?)));
        let options: Vec<(&StreamId, Options)> = options.collect::<Result<_>>()?;
        let lock_timeout = options.iter().map(|(_, o)| o.lock_timeout).max().unwrap_or(300);
        let jsonb = options.iter().filter(|(_, o)| o.jsonb).map(|(s, _)| table(s)).collect();
        let mut connection = Connection::open(&self.settings, cancel)?;
        connection.batch(&format!("SET lock_timeout = '{lock_timeout}s'"))?;
        // Asks the server to stop instead of cutting the connection, which is still needed to clean
        // up and to find out what became of a commit.
        let canceller: Canceller = connection.canceller();
        let db = Db {
            settings: connection.same_server(),
            shared: Arc::new(Mutex::new(Shared { connection, copying: false })),
            jsonb,
            cancel: cancel.clone(),
            targets: vec![],
            data: None,
            direct: Mutex::new(None),
            created: vec![],
            tallies: HashMap::new(),
            _guard: cancel.on_cancel(move || canceller.cancel()),
        };
        Ok(Box::new(SqlTarget::open(db, pipeline, streams, run_id)?))
    }
}

/// The connection that holds the locks and commits. Lanes share it while they append directly.
struct Shared {
    connection: Connection,
    /// A `COPY` into the target is under way.
    copying: bool,
}

/// What the server said about the rows of one staging table. Every table has its own, so a lane
/// that outlives its table cannot add to the next one of that name.
#[derive(Default)]
struct Tally {
    rows: u64,
    /// Lanes that have not finished. One that failed stays here, because its rows may be there.
    open: u32,
}

impl Tally {
    fn finish(&mut self, rows: u64) {
        self.rows += rows;
        self.open -= 1;
    }

    fn rows(&self) -> Option<u64> {
        (self.open == 0).then_some(self.rows)
    }
}

fn table(stream: &StreamId) -> Table {
    let schema = stream.namespace.clone().unwrap_or_else(|| "public".into());
    Table { namespace: Some(schema), name: stream.name.clone() }
}

/// The columns as `CREATE TABLE` takes them.
fn definitions(schema: &Schema, jsonb: bool) -> Vec<String> {
    let column = |f: &Field| {
        let not_null = if f.nullable { "" } else { " NOT NULL" };
        format!("{} {}{not_null}", quote(&f.name), types::name(&f.ty, jsonb))
    };
    schema.fields.iter().map(column).collect()
}

struct Db {
    shared: Arc<Mutex<Shared>>,
    /// For the connections of lanes, to the very same server.
    settings: Settings,
    /// Tables whose new JSON columns are `jsonb`.
    jsonb: HashSet<Table>,
    cancel: Cancel,
    /// In the order in which they are locked.
    targets: Vec<Table>,
    /// The first one asked for: if a load goes straight into its target, that is this one.
    data: Option<Table>,
    /// How the append under way is done, once that was decided.
    direct: Mutex<Option<Direct>>,
    /// Staging tables made by this process, by the number that stays when they are renamed.
    created: Vec<u32>,
    /// For the staging tables made over this very connection. Whatever restarts the server ends the
    /// connection too, and these with it.
    tallies: HashMap<Table, Arc<Mutex<Tally>>>,
    _guard: HookGuard,
}

#[derive(Clone, PartialEq)]
enum Direct {
    /// Says which columns want `jsonb`, that has a form of its own.
    Yes(Vec<bool>),
    /// Into staging, which then becomes the target, because there is nothing in it yet.
    Swap,
    No,
}

fn poisoned() -> Error {
    Error::fatal("a lane failed badly while it used the connection")
}

fn share(shared: &Mutex<Shared>) -> Result<MutexGuard<'_, Shared>> {
    shared.lock().map_err(|_| poisoned())
}

impl Db {
    fn shared(&self) -> Result<MutexGuard<'_, Shared>> {
        share(&self.shared)
    }

    fn one(&self, sql: &str, params: &[&str]) -> Result<Option<String>> {
        let rows = self.shared()?.connection.query(sql, params)?;
        Ok(rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten())
    }

    fn is(&self, sql: &str, params: &[&str]) -> Result<bool> {
        Ok(self.one(sql, params)?.as_deref() == Some("true"))
    }

    fn look_for(&self, table: &Table) -> Result<Option<Relation>> {
        catalog::look_for(&mut self.shared()?.connection, table)
    }

    fn find(&self, table: &Table) -> Result<Relation> {
        catalog::find(&mut self.shared()?.connection, table)
    }

    fn tally(&self, table: &Table) -> Result<Option<u64>> {
        let Some(tally) = self.tallies.get(table) else { return Ok(None) };
        Ok(tally.lock().map_err(|_| poisoned())?.rows())
    }

    /// Decides how to append to the target of this load. Another may take its rejected rows.
    fn choose(&self, load: &StreamLoad) -> Result<Direct> {
        let Some(target) = &self.data else { return Ok(Direct::No) };
        let Some(relation) = self.look_for(target)? else { return Ok(Direct::Swap) };
        let rows = format!("SELECT 'true' FROM {} LIMIT 1", target.sql());
        if relation.kind == 'r' && !self.is(&rows, &[])? {
            return Ok(Direct::Swap);
        }
        // `COPY` would quietly round and cut, so it needs columns that hold exactly what comes.
        let jsonb = |f: &Field| {
            let c = relation.columns.iter().find(|c| c.name == f.name)?;
            let exact = c.generated.is_none() && self.holds(&c.ty, &f.ty);
            exact.then(|| c.ty.name == "jsonb")
        };
        let jsonb: Option<Vec<bool>> = load.lane_schema()?.fields.iter().map(jsonb).collect();
        Ok(jsonb.map_or(Direct::No, Direct::Yes))
    }

    /// Does a column of this type take every value of `ty` as it is, in the same binary form?
    fn holds(&self, column: &PgType, ty: &ColumnType) -> bool {
        match ty {
            ColumnType::Json => ["json", "jsonb"].contains(&&*column.name),
            ColumnType::Text if column.name == "character varying" => true,
            _ => column.name == self.type_name(ty),
        }
    }

    /// The first lane begins the `COPY` that all of them share.
    fn start_direct(&self, copy: &str) -> Result<()> {
        let mut shared = self.shared()?;
        if !shared.copying {
            shared.connection.start_copy(copy)?;
            shared.connection.copy(&encode::header())?;
            shared.copying = true;
        }
        Ok(())
    }

    /// Makes every value fit the exact type of its column, or fail. Assigning a value of another
    /// type would quietly round numbers and times, and cut spaces.
    fn guard(&self, load: &Apply) -> Result<(Apply, Relation)> {
        let relation = self.find(&load.target)?;
        let mut load = load.clone();
        for assign in &mut load.columns {
            let column = relation.column(&assign.column)?;
            let (ty, _) = column.ty.read();
            if !self.holds(&column.ty, &ty) {
                assign.value = exactly(&assign.value, &relation, column);
            }
        }
        Ok((load, relation))
    }
}

/// `value`, of type `ty`, as the type of `column`, which is not one that Elver itself uses for it.
fn exactly(value: &str, relation: &Relation, column: &Column) -> String {
    let (name, c) = (&column.ty.name, quote(&column.name));
    let bare = name.split('(').next().unwrap_or(name);
    let (cast, same) = match (column.ty.read().1, column.ty.oid) {
        // Arrays and rows have no cast from JSON, but a whole table row does.
        (Shape::Array, _) | (_, 2249) => (row_from_json(value, relation, &c), true),
        _ if column.ty.kind == 'c' => (row_from_json(value, relation, &c), true),
        _ => (format!("{value}::{name}"), false),
    };
    // Only these change a value to make it fit. All others read the whole text, or fail.
    let unchanged = match bare.trim_end() {
        _ if same => format!("to_json({cast})::jsonb = {value}::jsonb"),
        // Shorter text is filled up with spaces, which is what such a column is for.
        _ if column.ty.oid == BPCHAR => format!(
            "rtrim({cast}::text, ' ') = rtrim({value}, ' ') \
             AND length({value}) <= length({cast}::text)"
        ),
        "character varying" | "bit" | "bit varying" | "name" | "\"char\"" => {
            format!("{cast}::text = {value}")
        }
        "money" => format!("{cast}::numeric = {value}::numeric"),
        "numeric" | "time" | "timestamp" => format!("{cast} = {value}::{}", whole(name)),
        interval if interval.starts_with("interval") => format!("{cast} = {value}::interval"),
        _ => return cast,
    };
    // A cast that fails is the only way to fail inside an expression. It names the reason, and
    // depends on the value so that it is not tried in advance.
    let why = reason(&format!("a value of column {c} does not fit {name}"));
    format!(
        "CASE WHEN {value} IS NULL THEN NULL WHEN {unchanged} THEN {cast} \
         ELSE ({why} || left({value}::text, 0))::int4::text::{name} END"
    )
}

fn row_from_json(value: &str, relation: &Relation, column: &str) -> String {
    let row = relation.table.sql();
    let name = literal(&column[1..column.len() - 1].replace("\"\"", "\""));
    format!(
        "(json_populate_record(NULL::{row}, json_build_object({name}, {value}::json))).{column}"
    )
}

/// `timestamp(3) without time zone` is `timestamp without time zone` that keeps fewer digits.
fn whole(name: &str) -> String {
    match (name.find('('), name.find(')')) {
        (Some(from), Some(to)) => format!("{}{}", &name[..from], &name[to + 1..]),
        _ => name.into(),
    }
}

impl Dialect for Db {
    fn execute(&mut self, sql: &str, params: &[&str]) -> Result<()> {
        self.shared()?.connection.run(sql, params).map(drop)
    }

    fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>> {
        self.shared()?.connection.query(sql, params)
    }

    /// Belongs to the server process behind this connection, which first ends what it is doing. So
    /// whoever gets the lock next sees everything that a run before it has committed.
    fn lock(&mut self, targets: &[Table]) -> Result<()> {
        self.targets = targets.to_vec();
        let deadline = Instant::now() + PATIENCE;
        for table in targets {
            let key = key(table);
            while !self.is("SELECT pg_try_advisory_lock($1::int8)::text", &[&key])? {
                self.cancel.check()?;
                if Instant::now() > deadline {
                    let sql = "SELECT format('process %s, %s, connected since %s', a.pid, \
                                   coalesce(host(a.client_addr), 'on the server itself'), \
                                   date_trunc('second', a.backend_start)) \
                               FROM pg_locks l JOIN pg_stat_activity a USING (pid) \
                               WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 \
                               AND (l.classid::int8 << 32) | l.objid::int8 = $1::int8 LIMIT 1";
                    let holder = self.one(sql, &[&key])?.unwrap_or_else(|| "another".into());
                    return Err(Error::new(
                        ErrorClass::Transient,
                        format!("{} is being loaded by another run ({holder})", table.sql()),
                    ));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        Ok(())
    }

    fn type_name(&self, ty: &ColumnType) -> String {
        types::name(ty, false)
    }

    fn describe(&mut self, table: &Table) -> Result<Option<Schema>> {
        let Some(found) = self.look_for(table)? else { return Ok(None) };
        if matches!(found.kind, 'v' | 'm') {
            let why = format!("{} is a view; load into a table", table.sql());
            return Err(Error::config(why));
        }
        // What the server fills in may be left out of a load, so it is not required.
        let field = |c: &Column| Field::new(&c.name, c.read_type(), c.nullable || c.filled);
        Ok(Some(Schema { fields: found.columns.iter().map(field).collect() }))
    }

    fn tables(&mut self, like: &Table) -> Result<Vec<Table>> {
        let schema = like.namespace.as_deref().unwrap_or("public");
        let sql = "SELECT c.relname::text FROM pg_class c JOIN pg_namespace n \
                   ON n.oid = c.relnamespace WHERE n.nspname = $1 AND starts_with(c.relname, $2) \
                   AND c.relkind = 'r'";
        let rows = self.query(sql, &[schema, &like.name])?;
        Ok(rows.into_iter().flatten().flatten().map(|name| like.sibling(name)).collect())
    }

    fn writer(&mut self, stage: &Stage, _: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let jsonb = match &*self.direct.lock().map_err(|_| poisoned())? {
            Some(Direct::Yes(jsonb)) if stage.direct => jsonb.clone(),
            _ => {
                let jsonb =
                    |f: &Field| f.ty == ColumnType::Json && self.jsonb.contains(&stage.target);
                stage.schema.fields.iter().map(jsonb).collect()
            }
        };
        let names = column_list(stage.schema.fields.iter().map(|f| &*f.name));
        let copy = format!("COPY {} ({names}) FROM STDIN (FORMAT binary)", stage.table.sql());
        let tally = self.tallies.get(&stage.table).cloned();
        if let Some(tally) = &tally {
            tally.lock().map_err(|_| poisoned())?.open += 1;
        }
        let (to, guard) = if stage.direct {
            self.start_direct(&copy)?;
            (To::Shared(self.shared.clone()), None)
        } else {
            let mut connection = Connection::open(&self.settings, cancel)?;
            let guard = connection.cut_on(cancel)?;
            connection.start_copy(&copy)?;
            connection.copy(&encode::header())?;
            (To::Own(Box::new(connection)), Some(guard))
        };
        Ok(Box::new(Lane {
            to: Some(to),
            schema: stage.schema.clone(),
            jsonb,
            buffer: vec![],
            rows: 0,
            cancel: cancel.clone(),
            tally,
            _guard: guard,
        }))
    }

    /// `public` rather than the search path, which differs between users and servers.
    fn resolve(&mut self, stream: &StreamId) -> Result<Table> {
        let table = table(stream);
        let schema = table.namespace.clone().unwrap_or_default();
        let exists = "SELECT 'true' FROM pg_namespace WHERE nspname = $1";
        if !self.is(exists, &[&schema])? {
            self.execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", quote(&schema)), &[])?;
        }
        self.data.get_or_insert_with(|| table.clone());
        Ok(table)
    }

    fn max_name(&self) -> usize {
        63
    }

    fn commit(&mut self) -> Result<()> {
        *self.direct.lock().map_err(|_| poisoned())? = None;
        // A pooler that hands each transaction to another server process loses the lock.
        let key = self.targets.first().map(key).unwrap_or_default();
        let held = "SELECT (count(*) > 0)::text FROM pg_locks WHERE locktype = 'advisory' \
                    AND pid = pg_backend_pid() AND objsubid = 1 \
                    AND (classid::int8 << 32) | objid::int8 = $1::int8";
        if !self.is(held, &[&key])? {
            return Err(Error::config(
                "the lock on the target was lost. A connection pooler in transaction mode does \
                 this; connect to Postgres directly, or use session mode",
            ));
        }
        let mut shared = self.shared()?;
        match shared.connection.run("COMMIT", &[]) {
            Ok((_, done)) if done == "COMMIT" => Ok(()),
            Ok(_) => Err(Error::fatal("the transaction had failed, so nothing was committed")),
            // The server lives on and says no. Constraints checked at the end do this.
            Err(e) if !shared.connection.is_lost() => Err(e),
            Err(e) => Err(Error::new(ErrorClass::CommitUnknown, e.message)),
        }
    }

    fn rollback(&mut self) -> Result<()> {
        *self.direct.lock().map_err(|_| poisoned())? = None;
        let mut shared = self.shared()?;
        if std::mem::take(&mut shared.copying) {
            shared.connection.fail_copy()?;
        }
        // A request to cancel may arrive after what it was meant for has ended.
        let end = |shared: &mut Shared| shared.connection.batch("ROLLBACK");
        end(&mut shared).or_else(|e| if code(&e) == "57014" { end(&mut shared) } else { Err(e) })
    }

    fn create_table(&mut self, table: &Table, schema: &Schema, key: &[String]) -> Result<()> {
        let mut parts = definitions(schema, self.jsonb.contains(table));
        if !key.is_empty() {
            let key = column_list(key.iter().map(String::as_str));
            parts.push(format!("PRIMARY KEY ({key})"));
        }
        self.execute(&format!("CREATE TABLE {} ({})", table.sql(), parts.join(", ")), &[])
    }

    /// Not written to the server's log unless it is needed after a crash, which saves half the
    /// work. It is dropped soon, so nothing should tidy it up either.
    fn create_stage(&mut self, stage: &Stage) -> Result<()> {
        let logged =
            stage.durable || *self.direct.lock().map_err(|_| poisoned())? == Some(Direct::Swap);
        let columns = definitions(&stage.schema, self.jsonb.contains(&stage.target));
        let (kind, options) = match logged {
            true => ("", ""),
            false => ("UNLOGGED ", " WITH (autovacuum_enabled = false)"),
        };
        let (table, columns) = (stage.table.sql(), columns.join(", "));
        self.execute(&format!("CREATE {kind}TABLE {table} ({columns}){options}"), &[])?;
        let oid = self.find(&stage.table)?.oid;
        self.created.push(oid);
        self.tallies.insert(stage.table.clone(), Arc::default());
        Ok(())
    }

    fn alter(
        &mut self,
        table: &Table,
        _: &Schema,
        _: &Schema,
        changes: &[SchemaChange],
    ) -> Result<()> {
        let relation = self.find(table)?;
        let jsonb = self.jsonb.contains(table);
        let mut steps = vec![];
        for change in changes {
            steps.push(match change {
                SchemaChange::AddColumn { field } => {
                    format!("ADD COLUMN {} {}", quote(&field.name), types::name(&field.ty, jsonb))
                }
                SchemaChange::Widen { column, to } => {
                    let (column, to) = (quote(column), types::name(to, jsonb));
                    format!("ALTER COLUMN {column} TYPE {to} USING {column}::{to}")
                }
                // Part of what a primary key means. A null in it fails later, and says so.
                SchemaChange::AllowNull { column } if relation.primary_key.contains(column) => {
                    continue
                }
                SchemaChange::AllowNull { column } => {
                    format!("ALTER COLUMN {} DROP NOT NULL", quote(column))
                }
            });
        }
        if steps.is_empty() {
            return Ok(());
        }
        // Together they rewrite the table only once.
        self.execute(&format!("ALTER TABLE {} {}", table.sql(), steps.join(", ")), &[])
    }

    fn direct(&self, load: &StreamLoad) -> bool {
        let Ok(mut direct) = self.direct.lock() else { return false };
        // Asked again for every lane, when the connection is already busy copying. An error will
        // come up again in the next step.
        let choice = direct.get_or_insert_with(|| self.choose(load).unwrap_or(Direct::No));
        matches!(choice, Direct::Yes(_))
    }

    fn finish_direct(&mut self, _: &Table) -> Result<u64> {
        let mut shared = self.shared()?;
        if !std::mem::take(&mut shared.copying) {
            return Err(Error::fatal("the rows were not copied to the end"));
        }
        shared.connection.copy(&encode::END)?;
        shared.connection.end_copy()
    }

    /// The first query to read a row after its transaction ended notes that in the row. With
    /// checksums, the default from version 18 on, this writes the whole table to the log again.
    /// [`commit`](Self::commit) proves that the lock was never lost.
    fn staged(&mut self, stage: &Stage) -> Result<Option<u64>> {
        self.tally(&stage.table)
    }

    fn append(&mut self, load: &Apply) -> Result<()> {
        // Nobody sees the target change, because the first query of this transaction that uses it
        // is this one, and swapping locks it.
        let empty = format!("SELECT (NOT EXISTS (SELECT FROM {}))::text", load.target.sql());
        let swap = *self.direct.lock().map_err(|_| poisoned())? == Some(Direct::Swap);
        if swap && self.data.as_ref() == Some(&load.target) {
            self.execute(&format!("LOCK TABLE {}", load.target.sql()), &[])?;
            if self.is(&empty, &[])? && self.can_swap(&load.target)? {
                return self.swap(&load.staged, &load.target);
            }
        }
        let (load, relation) = self.guard(load)?;
        let insert = overriding(&load, &relation, load.insert());
        let (_, done) = self.shared()?.connection.run(&insert, &[])?;
        let Some(staged) = self.tally(&load.staged)? else { return Ok(()) };
        if done == format!("INSERT 0 {staged}") {
            return Ok(());
        }
        // Either rows are missing, or a trigger of the target left some out, which it may.
        let count = format!("SELECT count(*)::text FROM {}", load.staged.sql());
        let found = self.one(&count, &[])?.unwrap_or_default();
        if found == staged.to_string() {
            return Ok(());
        }
        let why = format!("refusing to commit: {staged} rows were staged, {found} are there");
        Err(Error::fatal(why))
    }

    fn merge(&mut self, load: &Apply) -> Result<()> {
        let (load, relation) = self.guard(load)?;
        // Without numbers Postgres guesses, and may join a million rows one by one.
        self.execute(&format!("ANALYZE {}", load.staged.sql()), &[])?;
        self.execute(&load.remove_duplicates(), &[])?;
        for step in [load.delete(), load.update()].into_iter().flatten() {
            self.execute(&step, &[])?;
        }
        self.execute(&overriding(&load, &relation, load.insert_missing()), &[])
    }

    /// Only if the target has nothing but its columns and rows. Whatever else belongs to a table,
    /// or refers to it, would be lost with it or stay with the old one.
    fn can_swap(&mut self, target: &Table) -> Result<bool> {
        let relation = self.find(target)?;
        let created = self.created.iter().map(u32::to_string).collect::<Vec<_>>().join(",");
        // Some builds of the server note a version of their own (`pg_attver`) in the options of every
        // column. The staging table came from the same user and the same defaults, so it shows what a new
        // table is like here.
        let sql = "
            SELECT (c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relhasindex
                AND NOT c.relispartition AND NOT c.relhassubclass AND NOT c.relrowsecurity
                AND NOT c.relhasrules AND c.reloftype = 0 AND c.reloptions IS NULL
                AND c.relreplident = 'd'
                AND EXISTS (SELECT FROM pg_class s WHERE s.oid = ANY ($2::oid[])
                    AND (s.relnamespace, s.relowner, s.relam, s.reltablespace)
                        = (c.relnamespace, c.relowner, c.relam, c.reltablespace)
                    AND s.relacl IS NOT DISTINCT FROM c.relacl
                    AND (SELECT array_agg((attname, atttypid, atttypmod, attcollation,
                            attstorage, attcompression, attndims)::text ORDER BY attnum)
                        FROM pg_attribute WHERE attrelid = s.oid AND attnum > 0 AND NOT attisdropped)
                    = (SELECT array_agg((attname, atttypid, atttypmod, attcollation,
                            attstorage, attcompression, attndims)::text ORDER BY attnum)
                        FROM pg_attribute WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped)
                    AND NOT EXISTS (SELECT FROM pg_attribute t JOIN pg_attribute n USING (attname)
                        WHERE t.attrelid = c.oid AND n.attrelid = s.oid AND t.attnum > 0
                        AND t.attnotnull AND NOT n.attnotnull))
                AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = c.oid AND attnum > 0
                    AND NOT attisdropped AND (atthasdef OR attidentity <> '' OR attgenerated <> ''
                        OR attacl IS NOT NULL
                        OR EXISTS (SELECT FROM unnest(attoptions) AS o
                            WHERE NOT starts_with(o, 'pg_attver='))
                        OR attstattarget IS DISTINCT FROM (SELECT attstattarget FROM pg_attribute
                            WHERE attrelid = 'pg_class'::regclass AND attnum = 1)))
                AND NOT EXISTS (SELECT FROM pg_class t
                    WHERE t.oid = c.reltoastrelid AND t.reloptions IS NOT NULL)
                AND NOT EXISTS (SELECT FROM pg_constraint
                    WHERE (conrelid = c.oid AND contype <> 'n') OR confrelid = c.oid)
                AND NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid = c.oid)
                AND NOT EXISTS (SELECT FROM pg_policy WHERE polrelid = c.oid)
                AND NOT EXISTS (SELECT FROM pg_inherits WHERE c.oid IN (inhrelid, inhparent))
                AND NOT EXISTS (SELECT FROM pg_description
                    WHERE classoid = 'pg_class'::regclass AND objoid = c.oid)
                AND NOT EXISTS (SELECT FROM pg_seclabel
                    WHERE classoid = 'pg_class'::regclass AND objoid = c.oid)
                AND NOT EXISTS (SELECT FROM pg_publication_rel WHERE prrelid = c.oid)
                AND NOT EXISTS (SELECT FROM pg_statistic_ext WHERE stxrelid = c.oid)
                AND NOT EXISTS (SELECT FROM pg_depend WHERE deptype <> 'i'
                    AND NOT (classid = 'pg_constraint'::regclass AND deptype = 'a')
                    AND ((refclassid = 'pg_class'::regclass AND refobjid = c.oid)
                    OR (refclassid = 'pg_type'::regclass AND refobjid IN (SELECT oid FROM pg_type t
                        WHERE t.oid = c.reltype OR t.typelem = c.reltype))))
            )::text FROM pg_class c WHERE c.oid = $1::oid";
        self.is(sql, &[&relation.oid.to_string(), &format!("{{{created}}}")])
    }

    fn swap(&mut self, new: &Table, target: &Table) -> Result<()> {
        let now = self.find(new)?;
        let mut steps = vec![];
        if let Some(old) = self.look_for(target)? {
            // A column that allowed null keeps allowing it, whatever this load holds.
            for c in now.columns.iter().filter(|c| !c.nullable) {
                if old.columns.iter().any(|o| o.name == c.name && o.nullable) {
                    steps.push(format!("ALTER COLUMN {} DROP NOT NULL", quote(&c.name)));
                }
            }
        }
        if !steps.is_empty() {
            self.execute(&format!("ALTER TABLE {} {}", new.sql(), steps.join(", ")), &[])?;
        }
        self.drop_table(target)?;
        self.rename(new, target)?;
        // From version 18 on, NOT NULL has a name of its own, made from that of the table.
        let sql = "SELECT conname::text, conkey[1]::text FROM pg_constraint \
                   WHERE conrelid = $1::oid AND contype = 'n'";
        for row in self.query(sql, &[&now.oid.to_string()])? {
            let mut row = row.into_iter().map(Option::unwrap_or_default);
            let (name, column) = (row.next().unwrap_or_default(), row.next().unwrap_or_default());
            let (table, name) = (target.sql(), quote(&name));
            let rename =
                format!("ALTER TABLE {table} RENAME CONSTRAINT {name} TO not_null_{column}");
            self.execute(&rename, &[])?;
        }
        Ok(())
    }

    /// `TRUNCATE` leaves no dead rows behind and keeps everything else of the table. Where it cannot
    /// be used, rows are deleted one by one.
    fn clear(&mut self, target: &Table) -> Result<()> {
        let relation = self.find(target)?;
        let oid = relation.oid.to_string();
        // Deleting would reach into other tables, which nobody asked for.
        let sql = "SELECT string_agg(DISTINCT conrelid::regclass::text, ', ') FROM pg_constraint \
                   WHERE contype = 'f' AND confrelid = $1::oid AND conrelid <> $1::oid \
                   AND confdeltype IN ('c', 'n', 'd')";
        if let Some(others) = self.one(sql, &[&oid])? {
            return Err(Error::config(format!(
                "replacing {} would delete or change the rows of {others} that refer to it with ON \
                 DELETE; use merge, or change those foreign keys",
                target.sql()
            )));
        }
        let sql = "SELECT (has_table_privilege($1::oid, 'TRUNCATE') AND NOT EXISTS \
                       (SELECT FROM pg_constraint WHERE contype = 'f' AND confrelid = $1::oid \
                        AND conrelid <> $1::oid))::text";
        if relation.kind != 'f' && self.is(sql, &[&oid])? {
            return self.execute(&format!("TRUNCATE {}", target.sql()), &[]);
        }
        // Where the user allowed it, references are checked once the new rows are there.
        self.execute("SET CONSTRAINTS ALL DEFERRED", &[])?;
        self.execute(&format!("DELETE FROM {}", target.sql()), &[])
    }
}

/// Columns that Postgres would number itself take values only if asked to.
fn overriding(load: &Apply, relation: &Relation, insert: String) -> String {
    let numbered = |c: &Column| c.identity && load.columns.iter().any(|a| a.column == c.name);
    if !relation.columns.iter().any(numbered) {
        return insert;
    }
    let names = column_list(load.columns.iter().map(|c| &*c.column));
    let head = format!("INSERT INTO {} ({names})", load.target.sql());
    match insert.strip_prefix(&head) {
        Some(rest) => format!("{head} OVERRIDING SYSTEM VALUE{rest}"),
        None => insert,
    }
}

/// The lock of a table, as a number. It must stay the same between versions of this program.
fn key(table: &Table) -> String {
    let name = format!("elver {}", table.sql());
    let mix = |h: u64, b: u8| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
    (name.bytes().fold(0xcbf2_9ce4_8422_2325, mix) as i64).to_string()
}

enum To {
    /// A staging table, over a connection of its own.
    Own(Box<Connection>),
    /// The target, over the connection that commits. Lanes take turns, a batch at a time.
    Shared(Arc<Mutex<Shared>>),
}

struct Lane {
    /// Taken by `finish`.
    to: Option<To>,
    schema: Schema,
    jsonb: Vec<bool>,
    buffer: Vec<u8>,
    rows: u64,
    tally: Option<Arc<Mutex<Tally>>>,
    cancel: Cancel,
    _guard: Option<HookGuard>,
}

impl StageWriter for Lane {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.cancel.check()?;
        self.buffer.clear();
        encode::rows(&batch, &self.schema, &self.jsonb, &mut self.buffer)?;
        match &mut self.to {
            Some(To::Own(connection)) => connection.copy(&self.buffer)?,
            Some(To::Shared(shared)) => {
                let mut shared = share(shared)?;
                if !shared.copying {
                    return Err(Error::fatal("another lane of this load failed"));
                }
                if let Err(e) = shared.connection.copy(&self.buffer) {
                    shared.copying = false;
                    return Err(e);
                }
            }
            None => return Err(Error::fatal("write after finish")),
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        if let Some(To::Own(mut connection)) = self.to.take() {
            connection.copy(&encode::END)?;
            let copied = connection.end_copy()?;
            if copied != self.rows {
                let why = format!("{} rows sent, but Postgres took {copied}", self.rows);
                return Err(Error::fatal(why));
            }
            if let Some(tally) = &self.tally {
                tally.lock().map_err(|_| poisoned())?.finish(copied);
            }
        }
        Ok(self.rows)
    }
}

#[cfg(test)]
mod tests {
    use super::Tally;

    #[test]
    fn a_lane_that_never_finished_makes_the_number_unknown() {
        let mut tally = Tally::default();
        assert_eq!(tally.rows(), Some(0));
        tally.open += 2;
        tally.finish(5);
        assert_eq!(tally.rows(), None);
        tally.finish(7);
        assert_eq!(tally.rows(), Some(12));
    }
}
