//! Loading into tables. The log of a table decides: a version is a file that only one program can
//! create. The receipts of a pipeline are domain metadata of the table. See [`elver_lake::sink`].

use crate::config::Settings;
use crate::engine::Files;
use crate::merge::{near, removed, vectors};
use crate::plan::{fields, Begun, Plan};
use crate::table::{DataFile, Table, LOG};
use crate::write::{find, Layout};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_utils::parse_json;
use delta_kernel::schema::{DataType as Type, MapType, StructField, StructType};
use delta_kernel::transaction::{CommitResult, Transaction, WriteState};
use delta_kernel::EngineData;
use elver_lake::fatal;
use elver_lake::folder::{Folder, Lock};
use elver_lake::keys::Span;
use elver_lake::sink::{Commit, Format, Target};
use elver_lake::write::{Added, Shape};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Error, Result};
use serde_json::Value;
use std::sync::Arc;

pub struct Sink(pub ByStream<Settings>);

impl elver_sdk::Sink for Sink {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let example = StreamId { namespace: None, name: "check".into() };
        self.0.iter().try_for_each(|(_, settings)| settings.table(&example, cancel)?.check())
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn elver_sdk::Target>> {
        let [stream] = streams else {
            return Err(Error::fatal("only one target can be locked at a time"));
        };
        let settings = self.0.of(stream)?.clone();
        let folder = settings.table(stream, cancel)?;
        let lock = Arc::new(folder.lock(pipeline, run_id)?);
        // What killed runs have left that nobody else would remove.
        for item in folder.list(LOG)? {
            if item.name.starts_with(".elver-") {
                folder.delete(&format!("{LOG}/{}", item.name))?;
            }
        }
        let delta = Delta {
            settings,
            home: folder.home(),
            files: Files::new(folder),
            lock,
            domain: format!("elver.{pipeline}"),
        };
        Ok(Box::new(Target::new(delta, stream, run_id, cancel)?))
    }
}

struct Delta {
    settings: Settings,
    files: Files,
    home: Folder,
    lock: Arc<Lock>,
    domain: String,
}

impl Format for Delta {
    type Table = Table;
    type Plan = Plan;
    type Layout = Layout;
    type Begun = Begun;

    fn open(&self) -> Result<Option<Table>> {
        Table::open(self.files.folder(), None)
    }

    fn shown(&self) -> String {
        self.files.folder().shown("")
    }

    fn taken(&self, other: &StreamId) -> Error {
        Error::config(format!(
            "{} holds stream {:?} of this pipeline; set path to a folder for all tables, so that \
             each stream gets its own",
            self.shown(),
            other.name
        ))
    }

    fn key(&self) -> &str {
        &self.domain
    }

    fn receipts(&self, table: &Table) -> Result<Option<String>> {
        let found = table.snapshot.reader().get_domain_metadata(&self.domain, &table.files);
        found.map_err(|e| table.files.explain(e))
    }

    fn columns(&self, table: &Table) -> Result<Vec<Field>> {
        table.columns(true)
    }

    fn home(&self) -> &Folder {
        &self.home
    }

    fn delete(&self, name: &str) {
        let _ = self.files.folder().delete(name);
    }

    fn abort(&self) {
        self.lock.abort();
    }

    fn plan(&self, table: Option<&Table>, lane: &[Field], load: &StreamLoad) -> Result<Plan> {
        Plan::new(table, lane, load.mode, &self.settings.partition_by)
    }

    fn is_like(a: &Plan, b: &Plan) -> bool {
        a.is_like(b)
    }

    fn shape(&self, table: Option<&Table>, plan: &Plan, lane: &[Field]) -> Result<Shape<Layout>> {
        let state = plan.begin(table, &self.files)?.state()?;
        let fields = fields(&state)?;
        let from = find(&fields, lane)?;
        let schema = arrow_of(&fields)?;
        let by = match table {
            Some(table) => table.partition_by().to_vec(),
            None => self.settings.partition_by.clone(),
        };
        let at = |name: &String| fields.iter().position(|f| f.name() == name);
        let layout = Layout {
            files: self.files.clone(),
            lock: self.lock.clone(),
            state,
            partition_by: by.iter().filter_map(at).collect(),
            fields,
        };
        Ok(Shape {
            compression: self.settings.compression,
            max_rows: self.settings.max_rows,
            max_bytes: self.settings.max_bytes,
            ..Shape::new(layout, schema, from)
        })
    }

    fn near(&self, table: &Table, key: &[usize], spans: &[Span]) -> Result<Vec<DataFile>> {
        let fields: Vec<_> = table.schema().fields().cloned().collect();
        let key: Vec<_> = key.iter().map(|c| fields[*c].clone()).collect();
        near(table, &key, spans)
    }

    fn begin(&self, table: Option<&Table>, plan: &Plan, shape: &Shape<Layout>) -> Result<Begun> {
        let begun = plan.begin(table, &self.files)?;
        let state = |state: &WriteState| {
            serde_json::from_slice::<Value>(&state.encode().map_err(fatal)?).map_err(fatal)
        };
        if state(&*begun.state()?)? != state(&shape.layout.state)? {
            return Err(elver_lake::sink::changed(&self.shown()));
        }
        Ok(begun)
    }

    fn commit(
        &self,
        begun: Begun,
        table: Option<&Table>,
        shape: &Shape<Layout>,
        commit: Commit<Value>,
    ) -> Result<bool> {
        let actions = actions(&commit.added, begun.stats()?)?;
        let mut old = match begun {
            Begun::New(new) => return self.end(*new, actions, commit.receipts),
            Begun::Old(old) => old,
        };
        let table = table.ok_or_else(|| elver_lake::sink::changed(&self.shown()))?;
        if commit.mode == WriteMode::Replace {
            table.list(None)?.1.into_iter().for_each(|files| old.remove_files(files));
        }
        let (vectors, name) = vectors(&commit.found.deleted, &shape.layout)?;
        commit.made.extend(name);
        if !vectors.is_empty() {
            let files = table.list(None)?.1.into_iter().map(Ok);
            old.update_deletion_vectors(vectors, files).map_err(|e| self.files.explain(e))?;
        }
        if !commit.found.removed.is_empty() {
            let files = removed(&commit.found.removed, table.list(None)?.1)?;
            files.into_iter().for_each(|files| old.remove_files(files));
        }
        self.end(*old, actions, commit.receipts)
    }

    fn after(&self) {
        let _ = self.checkpoint();
    }
}

impl Delta {
    fn end<S>(
        &self,
        mut begun: Transaction<S>,
        actions: Option<Box<dyn EngineData>>,
        domain: String,
    ) -> Result<bool>
    where
        Transaction<S>: End,
    {
        if let Some(actions) = actions {
            begun.add(actions);
        }
        begun.with_domain_metadata(self.domain.clone(), domain).end(&self.files)
    }

    /// A reader of a long log would have to read all of it.
    fn checkpoint(&self) -> Result<()> {
        let Some(table) = self.open()? else { return Ok(()) };
        let every = table.property("delta.checkpointInterval").and_then(|v| v.parse().ok());
        if table.version() > 0 && table.version() % every.unwrap_or(10).max(1) == 0 {
            let done = table.snapshot.checkpoint(&table.files, None);
            done.map_err(|e| table.files.explain(e))?;
        }
        Ok(())
    }
}

/// What both kinds of transaction can do.
trait End {
    fn add(&mut self, actions: Box<dyn EngineData>);
    fn end(self, files: &Files) -> Result<bool>;
}

macro_rules! commit {
    ($state:ty) => {
        impl End for Transaction<$state> {
            fn add(&mut self, actions: Box<dyn EngineData>) {
                self.add_files(actions);
            }

            fn end(self, files: &Files) -> Result<bool> {
                match self.commit(files).map_err(|e| files.explain(e))? {
                    CommitResult::Committed(_) => Ok(true),
                    CommitResult::Conflicted(_) => Ok(false),
                    CommitResult::Retryable(e) => Err(files.explain(e.error)),
                }
            }
        }
    };
}
commit!(delta_kernel::transaction::UpdateTable);
commit!(delta_kernel::transaction::CreateTable);

fn arrow_of(fields: &[StructField]) -> Result<SchemaRef> {
    let schema = StructType::try_new(fields.iter().cloned()).map_err(fatal)?;
    crate::engine::arrow(&schema).map_err(fatal)
}

/// Files as the library wants to hear of them.
fn actions(
    added: &[Added<Value>],
    stats: delta_kernel::schema::SchemaRef,
) -> Result<Option<Box<dyn EngineData>>> {
    if added.is_empty() {
        return Ok(None);
    }
    let schema = StructType::try_new([
        StructField::not_null("path", Type::STRING),
        StructField::not_null("partitionValues", MapType::new(Type::STRING, Type::STRING, true)),
        StructField::not_null("size", Type::LONG),
        StructField::not_null("modificationTime", Type::LONG),
        StructField::nullable("stats", stats.as_ref().clone()),
    ]);
    let text: StringArray = added.iter().map(|a| Some(a.action.to_string())).collect();
    let text = RecordBatch::try_from_iter([("add", Arc::new(text) as ArrayRef)]).map_err(fatal)?;
    let text = Box::new(ArrowEngineData::new(text));
    parse_json(text, Arc::new(schema.map_err(fatal)?)).map(Some).map_err(fatal)
}
