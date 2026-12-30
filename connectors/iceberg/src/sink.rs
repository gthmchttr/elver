//! Loading into tables. A commit is one request to the catalog, which it carries out only if the
//! table still has the snapshot that the commit was made for. The receipts of a pipeline are a
//! property of the table and go with it. See [`elver_lake::sink`].

use crate::catalog::Ident;
use crate::config::Settings;
use crate::deletes::{about, PATH, POS};
use crate::files::Files;
use crate::manifest::{self, Entry, File, Manifest, Part, Writer, POSITIONS};
use crate::plan::{Old, Plan};
use crate::spec::{Metadata, Schema, Spec, ID};
use crate::table::{self, part_types, DataFile, Table};
use crate::write::{writer_options, Layout, PROGRAM};
use elver_cloud::parallel::each;
use elver_lake::fatal;
use elver_lake::folder::{Folder, Lock};
use elver_lake::keys::Span;
use elver_lake::merge::{ordered, Gone};
use elver_lake::sink::{changed, Commit, Format, Target};
use elver_lake::write::{batch_of, ParquetFile, Shape};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::cast;
use elver_sdk::arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Error, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Rows of a file with deletes that are written at once.
const ROWS: usize = 64 << 10;

pub struct Sink(pub ByStream<Settings>);

impl elver_sdk::Sink for Sink {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        self.0.iter().try_for_each(|(_, settings)| {
            // A namespace that is missing will be made.
            let place = &settings.place;
            let space = place.space.as_deref().map(crate::catalog::levels).transpose()?;
            place.catalog.check(space.as_deref(), cancel).map(drop)
        })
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
        let (place, ident) = (&settings.place, settings.place.ident(stream)?);
        let known = place.catalog.load(&ident, cancel)?;
        let (loaded, new) = match known {
            Some(loaded) => (loaded, None),
            None => {
                let loaded = place.catalog.stage(&ident, cancel)?;
                (loaded.clone(), Some(loaded.metadata))
            }
        };
        let files = Files::new(place, &ident, &loaded, cancel)?;
        // Within the table, as credentials of the catalog are good for nothing else.
        let beside = files.folder().child("metadata");
        let iceberg = Iceberg {
            lock: Arc::new(beside.lock(pipeline, run_id)?),
            home: beside.home(),
            files,
            new,
            ident,
            key: format!("elver.{pipeline}"),
            settings,
            cancel: cancel.clone(),
        };
        Ok(Box::new(Target::new(iceberg, stream, run_id, cancel)?))
    }
}

struct Iceberg {
    settings: Settings,
    ident: Ident,
    files: Files,
    /// What the catalog prepared for a table that was missing.
    new: Option<Metadata>,
    home: Folder,
    lock: Arc<Lock>,
    key: String,
    cancel: Cancel,
}

impl Format for Iceberg {
    type Table = Table;
    type Plan = Plan;
    type Layout = Layout;
    type Begun = Plan;

    fn open(&self) -> Result<Option<Table>> {
        let place = &self.settings.place;
        let Some(loaded) = place.catalog.load(&self.ident, &self.cancel)? else { return Ok(None) };
        let files = match self.files.is_at(&loaded.metadata.location) {
            true => self.files.clone(),
            false => Files::new(place, &self.ident, &loaded, &self.cancel)?,
        };
        Table::new(files, loaded).map(Some).map_err(|e| e.context(format!("table {}", self.ident)))
    }

    fn shown(&self) -> String {
        format!("table {}", self.ident)
    }

    fn taken(&self, other: &StreamId) -> Error {
        Error::config(format!(
            "{} holds stream {:?} of this pipeline; give each stream a namespace of its own",
            self.shown(),
            other.name
        ))
    }

    fn key(&self) -> &str {
        &self.key
    }

    fn receipts(&self, table: &Table) -> Result<Option<String>> {
        Ok(table.meta.properties.get(&self.key).cloned())
    }

    fn columns(&self, table: &Table) -> Result<Vec<Field>> {
        table.columns()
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
        a == b
    }

    fn shape(&self, _: Option<&Table>, plan: &Plan, lane: &[Field]) -> Result<Shape<Layout>> {
        let schema = Schema::try_from(plan.schema.clone())?;
        let columns = schema.columns;
        let find = |id: i32| columns.iter().position(|c| c.id == id);
        let sources: Vec<_> = plan.spec.fields.iter().map(|f| find(f.source_id)).collect();
        let types = plan.spec.fields.iter().zip(&sources).map(|(f, source)| {
            let ty = source.and_then(|s| columns[s].plain()).unwrap_or(crate::spec::Plain::Int);
            f.transform.result(ty).ok_or_else(|| fatal("a transform that was looked at before"))
        });
        let from = columns.iter().map(|c| lane.iter().position(|l| l.name == c.name)).collect();
        let arrow = table::arrow(&columns)?;
        let layout = Layout {
            files: self.files.clone(),
            lock: self.lock.clone(),
            schema: arrow.clone(),
            types: types.collect::<Result<_>>()?,
            spec: plan.spec.clone(),
            sources,
            columns,
        };
        Ok(Shape {
            compression: self.settings.compression,
            max_rows: self.settings.max_rows,
            max_bytes: self.settings.max_bytes,
            ..Shape::new(layout, arrow, from)
        })
    }

    fn near(&self, table: &Table, key: &[usize], spans: &[Span]) -> Result<Vec<DataFile>> {
        let data = |e: &&Entry| e.file.content == manifest::DATA;
        let all: Vec<_> = table.live()?.entries.iter().map(|(_, e)| &**e).filter(data).collect();
        let mut may = vec![true; all.len()];
        for (column, span) in key.iter().zip(spans) {
            let Some([low, high]) = table.bounds(*column, &all)? else { continue };
            let ty = span.ends()?.data_type().clone();
            if !ordered(&ty) {
                continue;
            }
            // The load may have made the column wider.
            let (low, high) = (cast(&low, &ty).map_err(fatal)?, cast(&high, &ty).map_err(fatal)?);
            let met = span.meets(&low, &high)?;
            may.iter_mut().zip(met).for_each(|(may, met)| *may &= met);
        }
        let near = all.iter().zip(may).filter(|(_, may)| *may);
        let near: HashSet<_> = near.map(|(e, _)| e.file.path.as_str()).collect();
        table.list(|e| near.contains(e.file.path.as_str()))
    }

    fn begin(&self, table: Option<&Table>, plan: &Plan, _: &Shape<Layout>) -> Result<Plan> {
        // Another program may have made the table, deleted it or changed its columns.
        match table.map(Old::new) == plan.old {
            true => Ok(plan.clone()),
            false => Err(changed(&self.shown())),
        }
    }

    fn commit(
        &self,
        plan: Plan,
        table: Option<&Table>,
        shape: &Shape<Layout>,
        commit: Commit<File>,
    ) -> Result<bool> {
        let Some(meta) = table.map(|t| &*t.meta).or(self.new.as_ref()) else {
            return Err(changed(&self.shown()));
        };
        let base = meta.current()?;
        let work = Work {
            iceberg: self,
            meta,
            writer: Writer {
                version: meta.format_version.max(2),
                snapshot: number(),
                parent: base.map(|s| s.snapshot_id),
                sequence: meta.last_sequence_number + 1,
                schema: &plan.schema,
            },
            made: commit.made,
        };
        let properties = [(self.key.clone(), commit.receipts)].into_iter();
        let properties = properties.chain(plan.properties.clone()).collect();
        let change = Change {
            replace: commit.mode == WriteMode::Replace,
            added: commit.added.into_iter().map(|a| a.action).collect(),
            removed: commit.found.removed,
            deleted: commit.found.deleted,
        };
        let snapshot = work.snapshot(table, shape, change)?;
        let (requirements, updates) = request(meta, table.is_some(), &plan, snapshot, properties);
        let catalog = &self.settings.place.catalog;
        catalog.commit(&self.ident, &requirements, &updates, &self.cancel)
    }
}

/// A number for a snapshot, different for each.
fn number() -> i64 {
    let (high, low) = Uuid::new_v4().as_u64_pair();
    ((high ^ low) >> 1).max(1) as i64
}

/// What a commit does to the files of a table.
struct Change {
    /// Everything that was there is gone.
    replace: bool,
    added: Vec<File>,
    removed: HashSet<String>,
    deleted: Vec<Gone>,
}

/// A snapshot that is being made.
struct Work<'a> {
    iceberg: &'a Iceberg,
    meta: &'a Metadata,
    writer: Writer<'a>,
    made: &'a mut Vec<String>,
}

impl Work<'_> {
    /// Writes a manifest, or a list of them.
    fn put(&self, name: &str, bytes: &[u8]) -> Result<String> {
        let files = &self.iceberg.files;
        files.folder().put(name, bytes, true)?;
        Ok(files.path(name))
    }

    /// Writes the numbers of deleted rows, in one file for each partition that has any.
    fn deletes(
        &mut self,
        table: &Table,
        shape: &Shape<Layout>,
        gone: Vec<Gone>,
    ) -> Result<Vec<(i32, File)>> {
        let live = &table.live()?.entries;
        let by_path: HashMap<_, _> = live.iter().map(|(_, e)| (e.file.path.as_str(), e)).collect();
        let mut parts: HashMap<(i32, &Part), Vec<&Gone>> = HashMap::new();
        for one in &gone {
            let entry = by_path.get(one.path.as_str());
            let entry = entry.ok_or_else(|| fatal("a file that is not in the table"))?;
            parts.entry((entry.spec, &entry.file.part)).or_default().push(one);
        }
        let field = |name: &str, ty, id: i32| {
            let id = HashMap::from([(ID.to_string(), id.to_string())]);
            ArrowField::new(name, ty, false).with_metadata(id)
        };
        let columns =
            vec![field("file_path", DataType::Utf8, PATH), field("pos", DataType::Int64, POS)];
        let schema = Arc::new(ArrowSchema::new(columns));
        let mut out = vec![];
        for ((spec, part), mut gone) in parts {
            gone.sort_by(|a, b| a.path.cmp(&b.path));
            let name = format!("data/{}-deletes.parquet", Uuid::new_v4());
            let folder = self.iceberg.files.folder();
            let file = folder.create(&self.iceberg.lock, &name, shape.max_bytes)?;
            self.made.push(name.clone());
            let how = (shape.compression, PROGRAM);
            let mut file = ParquetFile::new(file, schema.clone(), writer_options(), how)?;
            let mut rows = 0;
            for one in &gone {
                let mut numbers = one.rows.clone();
                numbers.sort_unstable();
                rows += numbers.len() as i64;
                for numbers in numbers.chunks(ROWS) {
                    let paths = StringArray::from(vec![one.path.as_str(); numbers.len()]);
                    let numbers = numbers.iter().map(|n| *n as i64);
                    let numbers = Int64Array::from_iter_values(numbers);
                    let n = paths.len();
                    file.write(&batch_of(
                        schema.clone(),
                        vec![Arc::new(paths), Arc::new(numbers)],
                        n,
                    )?)?;
                }
            }
            let (_, size) = file.finish()?;
            let end = |gone: Option<&&Gone>| {
                BTreeMap::from([(PATH, gone.map_or(vec![], |g| g.path.clone().into_bytes()))])
            };
            let file = File {
                content: POSITIONS,
                path: self.iceberg.files.path(&name),
                format: "PARQUET".into(),
                part: part.clone(),
                rows,
                size: size as i64,
                lower: end(gone.first()),
                upper: end(gone.last()),
                about: (gone.len() == 1).then(|| gone[0].path.clone()),
                ..File::default()
            };
            out.push((spec, file));
        }
        Ok(out)
    }

    /// Writes everything that a new snapshot consists of, and returns what the catalog has to know
    /// about it.
    fn snapshot(
        mut self,
        table: Option<&Table>,
        shape: &Shape<Layout>,
        change: Change,
    ) -> Result<Value> {
        let schemas = self.meta.schemas()?;
        let mut count = Count::default();
        // The new manifests: their spec, whether they are about deletes, and their files.
        let mut new: Vec<(Spec, Vec<crate::spec::Plain>, bool, manifest::Files)> = vec![];
        let mut kept: Vec<Manifest> = vec![];
        if !change.added.is_empty() {
            change.added.iter().for_each(|f| count.see(f, 0));
            let (spec, types) = (shape.layout.spec.clone(), shape.layout.types.clone());
            let files = manifest::Files { added: change.added, ..Default::default() };
            new.push((spec, types, false, files));
        }
        let known = |id: i32| -> Result<_> {
            let spec = self.meta.spec_of(id);
            let spec = spec.ok_or_else(|| fatal("a file has an unknown partition spec"))?;
            let types = part_types(self.meta, &schemas, &spec)?;
            Ok((spec, types))
        };
        if let Some(table) = table {
            let mut old = vec![];
            if change.replace || !change.removed.is_empty() {
                let live = table.live()?;
                old.resize_with(live.manifests.len(), manifest::Files::default);
                // What was deleted from a file goes with it.
                let with = |e: &Entry| {
                    e.file.content == POSITIONS
                        && about(&e.file).is_some_and(|path| change.removed.contains(&path))
                };
                let gone =
                    |e: &Entry| change.replace || change.removed.contains(&e.file.path) || with(e);
                for (i, entry) in &live.entries {
                    let files: &mut manifest::Files = &mut old[*i];
                    let to = if gone(entry) { &mut files.gone } else { &mut files.stay };
                    to.push(Entry::clone(entry));
                }
                kept = live.manifests.clone();
            } else if let Some(base) = self.writer.parent {
                // Nothing in them changes, so they are not read.
                kept = table.manifests(base)?;
                kept.retain(Manifest::is_live);
            }
            for (manifest, files) in kept.iter().zip(&old).filter(|(_, f)| !f.gone.is_empty()) {
                files.gone.iter().for_each(|e| count.see(&e.file, 1));
                let (spec, types) = known(manifest.spec)?;
                let files = manifest::Files {
                    added: vec![],
                    stay: files.stay.clone(),
                    gone: files.gone.clone(),
                };
                new.push((spec, types, manifest.deletes, files));
            }
            let mut touched = old.iter().map(|f| !f.gone.is_empty());
            kept.retain(|_| !touched.next().unwrap_or(false));
            let mut by_spec: BTreeMap<i32, Vec<File>> = BTreeMap::new();
            for (spec, file) in self.deletes(table, shape, change.deleted)? {
                count.see(&file, 0);
                by_spec.entry(spec).or_default().push(file);
            }
            for (id, added) in by_spec {
                let spec = self.meta.spec_of(id).unwrap_or_default();
                let types = part_types(self.meta, &schemas, &spec)?;
                new.push((spec, types, true, manifest::Files { added, ..Default::default() }));
            }
        }
        let unique = Uuid::new_v4();
        let named: Vec<_> =
            (0..).map(|i| format!("metadata/{unique}-m{i}.avro")).zip(&new).collect();
        let list = format!("metadata/snap-{}-1-{unique}.avro", self.writer.snapshot);
        self.made.extend(named.iter().map(|(name, _)| name.clone()));
        self.made.push(list.clone());
        let mut manifests = each(&named, 16, |(name, (spec, types, deletes, files))| {
            let (bytes, manifest) = self.writer.manifest((spec, types), *deletes, files)?;
            Ok::<_, Error>(Manifest { path: self.put(name, &bytes)?, ..manifest })
        })?;
        manifests.extend(kept);
        let mut snapshot = json!({
            "snapshot-id": self.writer.snapshot,
            "sequence-number": self.writer.sequence,
            "timestamp-ms": now().max(self.meta.last_updated_ms),
            "schema-id": self.writer.schema["schema-id"],
        });
        if let Some(parent) = self.writer.parent {
            snapshot["parent-snapshot-id"] = parent.into();
        }
        if self.writer.version >= 3 {
            // Every row gets a number, also those of files from before the table had them.
            let mut next = self.meta.next_row_id;
            for m in manifests.iter_mut().filter(|m| !m.deletes && m.first_row.is_none()) {
                m.first_row = Some(next);
                next += m.rows[0] + m.rows[1];
            }
            snapshot["first-row-id"] = self.meta.next_row_id.into();
            snapshot["added-rows"] = (next - self.meta.next_row_id).into();
        }
        snapshot["manifest-list"] = self.put(&list, &self.writer.list(&manifests)?)?.into();
        let before = self.writer.parent.and_then(|id| self.meta.snapshot(id));
        let before = |what: &str| match before {
            Some(snapshot) => snapshot.count(what),
            None => Some(0),
        };
        snapshot["summary"] = count.summary(change.replace, before);
        Ok(snapshot)
    }
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

/// Files that were added, and those that are gone.
#[derive(Default)]
struct Count {
    data: [i64; 2],
    rows: [i64; 2],
    deletes: [i64; 2],
    positions: [i64; 2],
    equality: [i64; 2],
    bytes: [i64; 2],
}

impl Count {
    fn see(&mut self, file: &File, which: usize) {
        self.bytes[which] += file.size;
        match file.content {
            manifest::DATA => {
                self.data[which] += 1;
                self.rows[which] += file.rows;
            }
            kind => {
                self.deletes[which] += 1;
                let rows = match kind {
                    manifest::EQUALITY => &mut self.equality,
                    _ => &mut self.positions,
                };
                rows[which] += file.rows;
            }
        }
    }

    fn summary(&self, replace: bool, before: impl Fn(&str) -> Option<i64>) -> Value {
        // Whoever follows the table must not take it for new rows only.
        let only_adds = self.data[1] + self.deletes[0] + self.deletes[1] == 0;
        let operation = if only_adds { "append" } else { "overwrite" };
        let mut out = json!({"operation": operation, "engine-name": "elver"});
        for (what, removed, total, [plus, minus]) in [
            ("added-data-files", "deleted-data-files", "total-data-files", self.data),
            ("added-records", "deleted-records", "total-records", self.rows),
            ("added-delete-files", "removed-delete-files", "total-delete-files", self.deletes),
            (
                "added-position-deletes",
                "removed-position-deletes",
                "total-position-deletes",
                self.positions,
            ),
            (
                "added-equality-deletes",
                "removed-equality-deletes",
                "total-equality-deletes",
                self.equality,
            ),
            ("added-files-size", "removed-files-size", "total-files-size", self.bytes),
        ] {
            for (name, value) in [(what, plus), (removed, minus)] {
                if value > 0 {
                    out[name] = value.to_string().into();
                }
            }
            let before = if replace { Some(minus) } else { before(total) };
            if let Some(before) = before {
                out[total] = (before + plus - minus).to_string().into();
            }
        }
        out
    }
}

/// What must still be true of the table, and what is to become of it.
fn request(
    meta: &Metadata,
    there: bool,
    plan: &Plan,
    snapshot: Value,
    mut properties: BTreeMap<String, String>,
) -> (Vec<Value>, Vec<Value>) {
    let mut updates = vec![];
    let requirements = match there {
        true => vec![
            json!({"type": "assert-table-uuid", "uuid": meta.table_uuid}),
            json!({"type": "assert-ref-snapshot-id", "ref": "main",
                   "snapshot-id": snapshot.get("parent-snapshot-id")}),
            json!({"type": "assert-current-schema-id",
                   "current-schema-id": meta.current_schema_id}),
            json!({"type": "assert-last-assigned-field-id",
                   "last-assigned-field-id": meta.last_column_id}),
            json!({"type": "assert-default-spec-id", "default-spec-id": meta.default_spec_id}),
        ],
        false => {
            let id = meta.table_uuid.clone().unwrap_or_else(|| Uuid::new_v4().to_string());
            updates.push(json!({"action": "assign-uuid", "uuid": id}));
            let version = meta.format_version.max(2);
            updates.push(json!({"action": "upgrade-format-version", "format-version": version}));
            // What the catalog gives to every new table.
            for (name, value) in &meta.properties {
                properties.entry(name.clone()).or_insert_with(|| value.clone());
            }
            vec![json!({"type": "assert-create"})]
        }
    };
    if plan.add {
        updates.push(json!({"action": "add-schema", "schema": plan.schema,
                            "last-column-id": plan.last}));
    }
    if plan.switch {
        let id = if plan.add { json!(-1) } else { plan.schema["schema-id"].clone() };
        updates.push(json!({"action": "set-current-schema", "schema-id": id}));
    }
    if !there {
        updates.extend([
            json!({"action": "add-spec", "spec": plan.spec}),
            json!({"action": "set-default-spec", "spec-id": -1}),
            json!({"action": "add-sort-order", "sort-order": {"order-id": 0, "fields": []}}),
            json!({"action": "set-default-sort-order", "sort-order-id": -1}),
            json!({"action": "set-location", "location": meta.location}),
        ]);
    }
    updates.push(json!({"action": "set-properties", "updates": properties}));
    // How long the branch keeps its snapshots stays as it is.
    let mut branch = meta.refs.get("main").cloned().unwrap_or_default();
    branch.insert("type".into(), "branch".into());
    branch.insert("snapshot-id".into(), snapshot["snapshot-id"].clone());
    branch.insert("action".into(), "set-snapshot-ref".into());
    branch.insert("ref-name".into(), "main".into());
    updates.push(json!({"action": "add-snapshot", "snapshot": snapshot}));
    updates.push(branch.into());
    (requirements, updates)
}
