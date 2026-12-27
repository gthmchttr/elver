use super::{alteration, definitions, list, quote, Apply, Table};
use crate::protocol::{ColumnType, Schema, SchemaChange, Slot, StreamId, StreamLoad};
use crate::{Cancel, Error, ErrorClass, Result, StageWriter};
use arrow::datatypes::SchemaRef;

/// Where one chunk of one stream is staged.
#[derive(Debug, Clone)]
pub struct Stage {
    pub table: Table,
    /// Where its rows go.
    pub target: Table,
    /// The columns of the table, and of every batch its writers receive.
    pub schema: Schema,
    pub batches: SchemaRef,
    /// May become the target itself, or be needed after a crash: do not make it unlogged.
    pub durable: bool,
    /// Of a merge: the columns that identify a row, which is a good reason to index them.
    pub key: Vec<String>,
    /// `table` is the target and its rows belong to the transaction already open. See
    /// [`Dialect::direct`].
    pub direct: bool,
}

/// Whether statements that change tables, such as `CREATE` and `ALTER`, belong to a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ddl {
    InTransaction,
    /// Each of them commits what is open and then itself, as in MySQL. Core runs them before the
    /// transaction then, and commits a load that moves no rows with [`Dialect::publish`]. Needs
    /// [`Dialect::mark`] and [`Dialect::marked`] too.
    Separate,
}

/// `new` takes the name `target`. The table that has it now becomes `old`, a name never used before.
#[derive(Debug, Clone)]
pub struct Swap {
    pub new: Table,
    pub target: Table,
    /// `None` if there is no such table.
    pub old: Option<Table>,
}

/// One connection to a database, and how that database differs from the others.
///
/// The lock, the transaction and the receipts must all live on this connection: if it is lost, the
/// commit must be lost with it. Error classes matter here as everywhere: map lost connections, busy
/// databases and deadlocks to `Transient`, broken constraints to `BadData`.
pub trait Dialect: Send + 'static {
    // Required: the connection.

    /// Runs one statement. Parameters are text, written `$1`, `$2` in order of first use.
    fn execute(&mut self, sql: &str, params: &[&str]) -> Result<()>;
    /// Runs one query. Every column it selects is text.
    fn query(&mut self, sql: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>>;
    /// Locks these targets for this process only, until the connection closes. They are sorted, so
    /// taking them in order cannot deadlock.
    fn lock(&mut self, targets: &[Table]) -> Result<()>;

    // Required: the catalog.

    /// The name of a type in `CREATE TABLE`. Together with [`describe`](Self::describe) it must
    /// round-trip, or every load would seem to change the schema.
    ///
    /// If a user can choose it for single tables, override what creates and alters them too.
    fn type_name(&self, ty: &ColumnType) -> String;
    /// The table as it is now, seen from inside the open transaction. `None` if it does not exist.
    fn describe(&mut self, table: &Table) -> Result<Option<Schema>>;

    /// Whether there is such a table, if that is cheaper to find out than its columns.
    fn exists(&mut self, table: &Table) -> Result<bool> {
        Ok(self.describe(table)?.is_some())
    }
    /// Tables in `like`'s namespace whose name starts with `like`'s name.
    fn tables(&mut self, like: &Table) -> Result<Vec<Table>>;

    // Required: the fast path.

    /// A writer for one lane. Several may write to one stage at the same time. Called with this
    /// connection busy, so it must not wait for other writers.
    fn writer(
        &mut self,
        stage: &Stage,
        slot: Slot,
        cancel: &Cancel,
    ) -> Result<Box<dyn StageWriter>>;

    // Names.

    /// Turns a stream into a table: fill in the default namespace, create a missing one.
    fn resolve(&mut self, stream: &StreamId) -> Result<Table> {
        Ok(stream.into())
    }
    /// The longest name in bytes. Postgres silently cuts longer ones, so they are refused.
    fn max_name(&self) -> usize {
        usize::MAX
    }
    /// True if even quoted names ignore case, as in SQLite and DuckDB. Names that differ only in
    /// case are then refused instead of mixed up.
    fn ignores_case(&self) -> bool {
        false
    }
    /// The same for the names of tables and namespaces, where the database tells them apart another
    /// way than those of columns.
    fn ignores_case_of_tables(&self) -> bool {
        self.ignores_case()
    }

    // Transactions.

    /// With [`Separate`](Ddl::Separate), these run in the transaction and must not change any
    /// table: [`append`](Self::append), [`merge`](Self::merge), [`clear`](Self::clear), and writers
    /// of a direct append.
    fn ddl(&self) -> Ddl {
        Ddl::InTransaction
    }
    /// If [`writer`](Self::writer) already opened a transaction for staging, do nothing.
    fn begin(&mut self) -> Result<()> {
        self.execute("BEGIN", &[])
    }
    /// Must fail with `CommitUnknown`, unless the database itself said that it did not commit. Such
    /// an answer may also look like success: Postgres answers `ROLLBACK` to a failed transaction.
    fn commit(&mut self) -> Result<()> {
        let unknown = |e: Error| Error::new(ErrorClass::CommitUnknown, e.message);
        self.execute("COMMIT", &[]).map_err(unknown)
    }
    /// Must succeed if nothing is open, and fail if something might still be. After a failure this
    /// connection is not used again. Must also forget the rows of a direct append.
    fn rollback(&mut self) -> Result<()> {
        self.execute("ROLLBACK", &[])
    }

    // Tables.

    /// Makes the table [`RECEIPTS`](super::RECEIPTS). Another may do it with other types, but with
    /// the same columns and key.
    fn create_receipts(&mut self, table: &Table) -> Result<()> {
        let ty = |t| self.type_name(&t);
        let (text, int, bool) = (ty(ColumnType::Text), ty(ColumnType::Int64), ty(ColumnType::Bool));
        let sql = format!(
            "CREATE TABLE {} (\"pipeline\" {text} NOT NULL, \"target\" {text} NOT NULL, \
             \"run_id\" {text} NOT NULL, \"chunk\" {int} NOT NULL, \"last\" {bool} NOT NULL, \
             \"rows\" {int} NOT NULL, \"state\" {text} NOT NULL, \"seq\" {int} NOT NULL, \
             \"committed_at\" TIMESTAMP WITH TIME ZONE NOT NULL, \
             PRIMARY KEY (\"pipeline\", \"target\", \"run_id\", \"chunk\"))",
            table.sql()
        );
        self.execute(&sql, &[])
    }
    /// `key` is only given for tables created by a merge, where it is known to be unique. Leave the
    /// primary key out if merging is faster without, or if it would block [`alter`](Self::alter):
    /// DuckDB cannot widen a column that is part of one.
    fn create_table(&mut self, table: &Table, schema: &Schema, key: &[String]) -> Result<()> {
        let columns = definitions(schema, key, |ty| self.type_name(ty));
        self.execute(&format!("CREATE TABLE {} ({columns})", table.sql()), &[])
    }
    /// Whether a table that a merge creates gets its key once it has the rows, because that is
    /// faster. [`create_table`](Self::create_table) is given no key then.
    fn adds_key_later(&self) -> bool {
        false
    }
    fn add_key(&mut self, table: &Table, key: &[String]) -> Result<()> {
        self.execute(&format!("ALTER TABLE {} ADD PRIMARY KEY ({})", table.sql(), list(key)), &[])
    }
    /// Writers on other connections must be able to see the table.
    fn create_stage(&mut self, stage: &Stage) -> Result<()> {
        self.create_table(&stage.table, &stage.schema, &[])
    }
    fn drop_table(&mut self, table: &Table) -> Result<()> {
        self.execute(&format!("DROP TABLE IF EXISTS {}", table.sql()), &[])
    }
    fn rename(&mut self, from: &Table, to: &Table) -> Result<()> {
        self.execute(&format!("ALTER TABLE {} RENAME TO {}", from.sql(), quote(&to.name)), &[])
    }
    /// Applies `changes`, which turn a table with schema `now` into one with schema `new`. A
    /// database that cannot alter a column must build a new table instead.
    fn alter(
        &mut self,
        table: &Table,
        _now: &Schema,
        _new: &Schema,
        changes: &[SchemaChange],
    ) -> Result<()> {
        for change in changes {
            let what = alteration(change, |ty| self.type_name(ty));
            self.execute(&format!("ALTER TABLE {} {what}", table.sql()), &[])?;
        }
        Ok(())
    }

    // Applying a load. All of these run inside the transaction.

    /// How many rows are in this stage, if the database said so while they were written, and reading
    /// the table again would be expensive. `None` has them counted with a query, which is always
    /// right. Not asked for a merge.
    ///
    /// An answer replaces proof that the rows are there, so it must be as good. Give one only if
    /// - it adds up what the database itself reported to each writer after its rows were committed;
    /// - every writer opened for this table since [`create_stage`](Self::create_stage) has finished:
    ///   one that failed or was given up may still have left rows;
    /// - the lock was held all the time since then by the connection that will commit, so neither
    ///   the server nor this process can have restarted. A crash empties unlogged tables.
    ///
    /// [`append`](Self::append) must then check that it moved as many, unless it moves the table.
    fn staged(&mut self, _stage: &Stage) -> Result<Option<u64>> {
        Ok(None)
    }

    /// Can this load go straight into its target? Say yes only if [`writer`](Self::writer) can then
    /// add rows to the transaction open on this connection. Asked for appends that need no schema
    /// change and commit alone. Nothing else uses the connection until the commit.
    fn direct(&self, _load: &StreamLoad) -> bool {
        false
    }
    /// Completes a direct append and returns how many rows the database added.
    fn finish_direct(&mut self, _target: &Table) -> Result<u64> {
        Err(Error::fatal("this dialect has no direct append"))
    }
    fn append(&mut self, load: &Apply) -> Result<()> {
        self.execute(&load.insert(), &[])
    }
    /// The staged keys are never null. Duplicates have not been removed yet.
    fn merge(&mut self, load: &Apply) -> Result<()> {
        self.execute(&load.remove_duplicates(), &[])?;
        let steps = [load.delete(), load.update(), Some(load.insert_missing())];
        steps.into_iter().flatten().try_for_each(|sql| self.execute(&sql, &[]))
    }
    /// Can this target be dropped and another table renamed to it, without breaking or changing
    /// what depends on it: views, grants, foreign keys, indexes, triggers? Otherwise a replace
    /// empties and refills it. Not asked if the columns differ, because then it cannot. `new` is the
    /// table that would take its place.
    fn can_swap(&mut self, _new: &Table, _target: &Table) -> Result<bool> {
        Ok(false)
    }
    /// Puts `new` in the place of `target`, which may not exist. To do this in
    /// [`append`](Self::append), call [`sql::swap`](super::swap), which keeps more of the target.
    fn swap(&mut self, new: &Table, target: &Table) -> Result<()> {
        self.drop_table(target)?;
        self.rename(new, target)
    }
    /// Only for [`Separate`](Ddl::Separate). Renames all of these tables in one step that happens
    /// completely or not at all, whatever dies meanwhile: this is the commit of a load. Must fail
    /// with `CommitUnknown`, unless the database itself said that it did not do it.
    fn publish(&mut self, _swaps: &[Swap]) -> Result<()> {
        Err(Error::fatal("this dialect cannot rename tables in one step"))
    }
    /// Only for [`Separate`](Ddl::Separate). Writes `token` on a table, such as in its comment,
    /// instead of an earlier one. It must stay there when the table is renamed, and must not keep it
    /// from being swapped later.
    fn mark(&mut self, _table: &Table, _token: &str) -> Result<()> {
        Err(Error::fatal("this dialect cannot mark tables"))
    }
    /// The token on a table, if there is such a table and it has one.
    fn marked(&mut self, _table: &Table) -> Result<Option<String>> {
        Err(Error::fatal("this dialect cannot mark tables"))
    }
    fn clear(&mut self, target: &Table) -> Result<()> {
        self.execute(&format!("DELETE FROM {}", target.sql()), &[])
    }

    // Expressions.

    /// The time now, for a column of the type for timestamps in UTC.
    fn now(&self) -> &str {
        "CURRENT_TIMESTAMP"
    }

    /// Counts `what`: a column, or `*`.
    fn count_of(&self, what: &str) -> String {
        format!("count({what})")
    }
    /// A number or truth value as text.
    fn as_text(&self, value: &str) -> String {
        format!("CAST({value} AS {})", self.type_name(&ColumnType::Text))
    }
    /// The `ORDER BY` term that puts the highest first and nulls last.
    fn newest(&self, value: &str) -> String {
        format!("{value} DESC NULLS LAST")
    }
    /// Only called if the types differ, and `to` holds every value of `from`.
    fn cast(&self, value: &str, _from: &ColumnType, to: &ColumnType) -> String {
        format!("CAST({value} AS {})", self.type_name(to))
    }
    /// What to order a `dedup_cursor` by. Needed where numbers are stored as text, because there
    /// '9' is higher than '10'.
    fn sort_key(&self, column: &str, _ty: &ColumnType) -> String {
        column.into()
    }
}
