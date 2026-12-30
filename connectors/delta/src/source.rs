//! Reading tables. A read is of one version, whose files never change. What is new since a version
//! is what its log has added, or what its Change Data Feed says if there is one.

use crate::config::Reading;
use crate::table::{fatal, DataFile, Table, LOG};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::expressions::{Expression, Predicate, PredicateRef};
use delta_kernel::schema::{DataType as Type, PrimitiveType, StructField, StructType};
use delta_kernel::table_changes::TableChanges;
use elver_files::cursor::{self, usable, Key};
use elver_files::open::Stream;
use elver_files::typed::{convert, send, Found, Keys, Nanoseconds};
use elver_files::value::Reader;
use elver_lake::folder::Folder;
use elver_lake::statistics::bounds;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{filter, not, nullif};
use elver_sdk::arrow::datatypes::{Int64Type, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::arrow::row::{OwnedRow, RowConverter, Rows, SortField};
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Error, LaneWriter, Result, Snapshot};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

const FEED: &str = "delta.enableChangeDataFeed";
/// Smaller pieces of a file are not worth a lane of their own.
const MIN_PIECE: u64 = 8 << 20;

pub struct Source(pub ByStream<Reading>);

/// Where a resumed read continues.
#[derive(Clone, Serialize, Deserialize)]
struct Place {
    id: String,
    version: u64,
    changes: bool,
}
type Position = BTreeMap<String, Place>;

struct Opened {
    table: Table,
    stream: Stream<DataFile>,
    fields: Vec<StructField>,
    /// Rows are changes of the key.
    changes: bool,
    /// Versions whose changes are read. Otherwise it is all rows of the files.
    feed: Option<Range<u64>>,
    /// The files are all of the version.
    whole: bool,
}

struct View {
    streams: Vec<Opened>,
    end: ReadEnd,
    cancel: Cancel,
}

/// Rows of a row group: file, group, the first and how many.
type Piece = (usize, usize, u64, u64);

#[derive(Serialize, Deserialize)]
struct Descriptor {
    pieces: Vec<Piece>,
    columns: Vec<usize>,
    window: Option<Window>,
}

fn id(name: &str) -> StreamId {
    StreamId { namespace: None, name: name.into() }
}

fn lost(folder: &Folder, why: impl std::fmt::Display) -> Error {
    let why = format!("{}: {why}; read in full again", folder.shown(""));
    Error::new(ErrorClass::PositionLost, why)
}

impl Reading {
    /// The folder of every table.
    fn tables(&self, cancel: &Cancel) -> Result<Vec<(String, Folder)>> {
        let (folder, one) = self.place.find(cancel)?;
        if one {
            return Ok(vec![(folder.name(), folder)]);
        }
        let mut names = folder.folders_with(LOG)?;
        names.retain(|name| !name.starts_with(['.', '_']));
        names.sort();
        Ok(names.into_iter().map(|name| (name.clone(), folder.child(&name))).collect())
    }

    fn key(&self, stream: &str, table: &Table) -> Result<Vec<String>> {
        let own = self.keys.iter().find(|(name, _)| name == stream).map(|(_, key)| key);
        let key = own.unwrap_or(&self.key);
        let missing = key.iter().find(|k| table.schema().field(k.as_str()).is_none());
        match missing {
            None => Ok(key.clone()),
            Some(k) if own.is_some() => Err(Error::config(format!(
                "stream {stream:?} has no column {k:?}, which key names"
            ))),
            // Settings for all streams may name columns that only some have.
            Some(_) => Ok(vec![]),
        }
    }
}

impl Source {
    fn tables(&self, cancel: &Cancel) -> Result<Vec<(String, Folder)>> {
        let mut out: Vec<(String, Folder)> = vec![];
        let mut seen = HashSet::new();
        for (_, reading) in self.0.iter() {
            if !seen.insert(&reading.place.path) {
                continue;
            }
            for (name, folder) in reading.tables(cancel)? {
                let here = self.0.of(&id(&name)).is_ok_and(|r| r.place.path == reading.place.path);
                if here && out.iter().all(|(other, _)| *other != name) {
                    out.push((name, folder));
                }
            }
        }
        if out.is_empty() {
            let mut paths: Vec<_> = seen.into_iter().map(String::as_str).collect();
            paths.sort_unstable();
            return Err(Error::config(format!("no Delta tables found at {}", paths.join(", "))));
        }
        for (_, reading) in self.0.iter() {
            let missing = |(name, _): &&(String, _)| out.iter().all(|(other, _)| other != name);
            if let Some((name, _)) = reading.keys.iter().find(missing) {
                return Err(Error::config(format!("key is set for {name:?}, which is no table")));
            }
        }
        Ok(out)
    }

    fn look(&self, name: &str, folder: &Folder) -> Result<(Table, Vec<Field>, Vec<String>)> {
        let table = Table::open(folder, None)?;
        let table = table.ok_or_else(|| Error::config(format!("{name:?} is no table")))?;
        let key = self.0.of(&id(name))?.key(name, &table)?;
        let mut fields = table.columns(false).map_err(|e| e.context(format!("table {name:?}")))?;
        // A null in a key is a bad row.
        fields.iter_mut().filter(|f| key.contains(&f.name)).for_each(|f| f.nullable = false);
        Ok((table, fields, key))
    }

    fn opened(
        &self,
        name: &str,
        folder: &Folder,
        position: Option<&Position>,
        left: &mut u64,
    ) -> Result<(Opened, Place, bool)> {
        let (table, columns, key) = self.look(name, folder)?;
        let changes = position.is_some() && !key.is_empty() && table.is_on(FEED);
        let mut place = Place { id: table.id().into(), version: table.version(), changes };
        let (mut feed, mut more) = (None, false);
        let before = position.and_then(|p| p.get(name));
        let whole = before.is_none();
        let files = match before {
            None => table.list(None)?.0,
            Some(from) => {
                if from.id != place.id || from.version > place.version {
                    return Err(lost(
                        folder,
                        "another table took the place of the one loaded before",
                    ));
                }
                if from.changes != changes {
                    let why =
                        "its Change Data Feed or key was turned on or off since the last load";
                    return Err(lost(folder, why));
                }
                let new = from.version + 1..place.version + 1;
                let (files, end) = match changes {
                    true => (vec![], until(&table, new.clone(), left)?),
                    false => added(&table, new.clone(), left)?,
                };
                more = end < new.end;
                place.version = end - 1;
                feed = changes.then_some(new.start..end);
                files
            }
        };
        let fields = table.schema().fields().cloned().collect();
        let reader = |f: Field| (f.name, Reader { ty: f.ty, strict: true, nullable: f.nullable });
        let stream = Stream::new(name, files, columns.into_iter().map(reader).collect(), key);
        Ok((Opened { table, stream, fields, changes, feed, whole }, place, more))
    }

    fn attempt(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Option<View>> {
        let (position, max_rows) = match &spec.mode {
            ReadMode::Table => (None, None),
            ReadMode::Resume { position: None, max_rows } => (Some(Position::new()), *max_rows),
            ReadMode::Resume { position: Some(position), max_rows } => {
                let position = serde_json::from_value(position.clone()).map_err(|_| {
                    let why = "the saved position was not made by this connector";
                    Error::new(ErrorClass::PositionLost, why)
                })?;
                (Some(position), *max_rows)
            }
        };
        let mut view = View { streams: vec![], end: ReadEnd::default(), cancel: cancel.clone() };
        let mut next = position.clone();
        let mut left = max_rows.unwrap_or(u64::MAX);
        for open in &spec.streams {
            let name = &open.stream.name;
            let tables = self.0.of(&open.stream)?.tables(cancel)?;
            let Some((_, folder)) = tables.iter().find(|(other, _)| other == name) else {
                let known: Vec<_> = tables.iter().take(10).map(|(name, _)| name.as_str()).collect();
                let why = format!("there is no table {name:?}; there are {}", known.join(", "));
                return Err(Error::config(why));
            };
            let (opened, place, more) = self.opened(name, folder, position.as_ref(), &mut left)?;
            view.streams.push(opened);
            view.end.more |= more;
            next.iter_mut().for_each(|next| drop(next.insert(name.clone(), place.clone())));
        }
        view.end.position = next.map(|next| json!(next));
        // All of them were like this at one moment if none has changed since.
        for s in view.streams.iter().filter(|_| view.streams.len() > 1) {
            if s.table.files.folder().size(&commit(s.table.version() + 1))?.is_some() {
                return Ok(None);
            }
        }
        for (open, s) in spec.streams.iter().zip(&mut view.streams) {
            if let Some(cursor) = &open.cursor {
                let column = s.stream.column(cursor)?;
                usable(&s.stream.readers[column].ty)
                    .map_err(|e| e.context(format!("column {cursor:?}")))?;
                s.stream.bounds = Some(s.bounds(column, cancel)?);
            }
        }
        Ok(Some(view))
    }
}

fn commit(version: u64) -> String {
    format!("{LOG}/{version:020}.json")
}

/// What a commit did, one action after the other. Fails if its file is gone.
fn actions(table: &Table, version: u64) -> Result<Vec<Value>> {
    let folder = table.files.folder();
    let bytes = folder.read(&commit(version), None)?.ok_or_else(|| {
        lost(folder, format!("its log no longer has version {version}, which was not loaded yet"))
    })?;
    let lines = bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty());
    let lines = lines.map(serde_json::from_slice).collect::<serde_json::Result<_>>();
    lines.map_err(|_| fatal(format!("{} is damaged", folder.shown(&commit(version)))))
}

fn rows_of(add: &Value) -> Option<u64> {
    let stats: Value = serde_json::from_str(add["stats"].as_str()?).ok()?;
    stats["numRecords"].as_u64()
}

/// The end of the versions to read now, if not all fit. At least one does.
fn until(table: &Table, new: Range<u64>, left: &mut u64) -> Result<u64> {
    for version in new.clone() {
        if *left == 0 {
            return Ok(version);
        }
        let mut rows = 0;
        for action in actions(table, version)? {
            for kind in ["add", "remove"] {
                if action[kind]["dataChange"] == json!(true) {
                    rows += rows_of(&action[kind]).unwrap_or(1);
                }
            }
        }
        *left = left.saturating_sub(rows);
    }
    Ok(new.end)
}

/// The files that these versions have added, and the end of those that were read.
fn added(table: &Table, new: Range<u64>, left: &mut u64) -> Result<(Vec<DataFile>, u64)> {
    let folder = table.files.folder();
    let mut out = vec![];
    for version in new.clone() {
        if *left == 0 {
            return Ok((out, version));
        }
        let mut rows = 0;
        for action in actions(table, version)? {
            if action["remove"]["dataChange"] == json!(true) {
                let hint = "a delta.enableChangeDataFeed table with `key` set can be followed";
                let why = format!("version {version} changed or deleted rows, and {hint}");
                return Err(lost(folder, why));
            }
            let add = &action["add"];
            if add["dataChange"] != json!(true) {
                continue;
            }
            let values: HashMap<String, Option<String>> =
                serde_json::from_value(add["partitionValues"].clone()).map_err(fatal)?;
            let values = values.into_iter().filter_map(|(k, v)| Some((k, v?))).collect();
            let path = add["path"].as_str().ok_or_else(|| fatal("a file without a path"))?;
            let file = table.file(path, add["size"].as_u64().unwrap_or(0), values)?;
            if folder.size(&file.name)?.is_none() {
                let why = format!("a file of version {version} was removed by VACUUM");
                return Err(lost(folder, why));
            }
            rows += match rows_of(add) {
                Some(rows) => rows,
                None => table.look(&file)?.meta.metadata().file_metadata().num_rows().max(0) as u64,
            };
            out.push(file);
        }
        *left = left.saturating_sub(rows);
    }
    Ok((out, new.end))
}

impl elver_sdk::Source for Source {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let tables = self.tables(cancel)?;
        Table::open(&tables[0].1, None).map(drop)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let one = |(name, folder): (String, Folder)| {
            cancel.check()?;
            let (table, fields, key) = self.look(&name, &folder)?;
            let files = table.list(None)?.0;
            let note = match (table.is_on(FEED), key.is_empty()) {
                (true, false) => None,
                (true, true) => Some("set key to also load updates and deletes".into()),
                (false, _) => {
                    Some("loads added rows only, as the table has no Change Data Feed".into())
                }
            };
            Ok(StreamInfo {
                id: id(&name),
                schema: Schema { fields },
                primary_key: key,
                est_rows: files.iter().map(|f| f.rows).sum(),
                est_bytes: Some(files.iter().map(|f| f.size).sum()),
                filter: None,
                resume: Resume { refused: None, note },
                loses: None,
            })
        };
        self.tables(cancel)?.into_iter().map(one).collect()
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        for _ in 0..10 {
            if let Some(view) = self.attempt(spec, cancel)? {
                return Ok(Box::new(view));
            }
            cancel.check()?;
            std::thread::sleep(Duration::from_millis(50));
        }
        let why = "the tables keep changing, so they cannot be read as of one moment; load fewer \
                   of them together";
        Err(Error::new(ErrorClass::Transient, why))
    }
}

/// What a file says about one column in each row group.
struct Statistics {
    min: Keys,
    max: Keys,
    exact: Vec<bool>,
    nulls: Vec<Option<u64>>,
}

impl Opened {
    fn lane(&self, column: usize, array: &ArrayRef, name: &str) -> Result<ArrayRef> {
        let field = &self.fields[column];
        let from = self.table.arrow(std::slice::from_ref(field))?;
        let to = self.stream.lane.field(column).data_type();
        let done = convert(array, from.field(0), to, Nanoseconds::Error);
        Ok(done.map_err(|e| e.context(name))?.array)
    }

    fn statistics(&self, file: &DataFile, column: usize) -> Result<Option<Statistics>> {
        let field = &self.fields[column];
        let ty = &self.stream.readers[column].ty;
        let columns = self.table.wanted(vec![field.clone()])?;
        let meta = &self.table.look(file)?.meta;
        let root = columns.name(0).and_then(|name| meta.schema().index_of(name).ok());
        // Text is not in the order of the numbers in it.
        let Some(root) = root.filter(|_| *ty != ColumnType::NumericText) else { return Ok(None) };
        let Some(found) = bounds(meta, root) else { return Ok(None) };
        let field = meta.schema().field(root);
        let to = self.stream.lane.field(column).data_type();
        let keys = |a: &ArrayRef| Keys::new(ty, &convert(a, field, to, Nanoseconds::Error)?.array);
        let (min, max) = (keys(&found.min)?, keys(&found.max)?);
        Ok(Some(Statistics { min, max, exact: found.exact, nulls: found.nulls }))
    }

    /// Reads only those row groups whose statistics do not tell.
    fn bounds(&self, column: usize, cancel: &Cancel) -> Result<CursorBounds> {
        let ty = &self.stream.readers[column].ty;
        let mut out = CursorBounds { max: None, unique: false, has_nulls: false };
        let mut unknown = vec![];
        for (f, file) in self.stream.files.iter().enumerate() {
            let known = self.statistics(file, column)?;
            let look = self.table.look(file)?;
            for g in 0..look.meta.metadata().num_row_groups() {
                if let Some(s) = known.as_ref().filter(|_| look.deleted.is_empty()) {
                    if let (Some(max), Some(nulls), true) = (s.max.get(g)?, s.nulls[g], s.exact[g])
                    {
                        max.raise(&mut out.max, ty);
                        out.has_nulls |= nulls > 0;
                        continue;
                    }
                }
                unknown.push((f, g));
            }
        }
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        let read = cursor::highest(&self.share(&unknown, threads as u32)?, ty, |pieces| {
            let (mut max, mut nulls) = (None, false);
            self.rows(pieces, &[column], cancel, &mut |found| {
                found.highest(ty, &mut max, &mut nulls)
            })?;
            Ok((max, nulls))
        })?;
        out.has_nulls |= read.has_nulls;
        if let Some(key) = read.max.as_ref().and_then(Key::from_value) {
            key.raise(&mut out.max, ty);
        }
        Ok(out)
    }

    /// The row groups that may have rows in the window. Files whose rows the log says are outside
    /// are not opened.
    fn groups(&self, window: Option<&Window>) -> Result<Vec<(usize, usize)>> {
        let filter = self.stream.filter(window)?;
        let near = match window.map(|w| self.near(w)).transpose()?.flatten() {
            // What was added since a version may be gone from the newest one.
            Some(near) if self.whole => {
                let near = self.table.list(Some(near))?.0;
                Some(near.into_iter().map(|f| f.path).collect::<HashSet<_>>())
            }
            _ => None,
        };
        let mut out = vec![];
        for (f, file) in self.stream.files.iter().enumerate() {
            if near.as_ref().is_some_and(|near| !near.contains(&file.path)) {
                continue;
            }
            let known = match &filter {
                Some(filter) => self.statistics(file, filter.column)?,
                None => None,
            };
            let groups = self.table.look(file)?.meta.metadata().row_groups();
            for (g, group) in groups.iter().enumerate() {
                let inside = match (&filter, &known) {
                    (Some(filter), Some(s)) => match (s.min.get(g)?, s.max.get(g)?) {
                        (Some(min), Some(max)) => {
                            filter.reaches(min, max)
                                || (filter.keeps_nulls() && s.nulls[g] != Some(0))
                        }
                        _ => true,
                    },
                    _ => true,
                };
                if inside && group.num_rows() > 0 {
                    out.push((f, g));
                }
            }
        }
        Ok(out)
    }

    /// The window as the log can use it.
    fn near(&self, window: &Window) -> Result<Option<PredicateRef>> {
        let field = &self.fields[self.stream.column(&window.cursor)?];
        let Type::Primitive(ty) = field.data_type() else { return Ok(None) };
        if window.include_nulls || matches!(ty, PrimitiveType::String | PrimitiveType::Decimal(_)) {
            return Ok(None);
        }
        let column = || Expression::column([field.name().as_str()]);
        let edge = |bound: &Option<Bound>| -> Option<Expression> {
            let Key::Int(value) = Key::from_value(&bound.as_ref()?.value)? else { return None };
            use delta_kernel::expressions::Scalar as S;
            Some(Expression::literal(match ty {
                PrimitiveType::Byte => S::Byte(value.try_into().ok()?),
                PrimitiveType::Short => S::Short(value.try_into().ok()?),
                PrimitiveType::Integer => S::Integer(value.try_into().ok()?),
                PrimitiveType::Long => S::Long(value),
                PrimitiveType::Date => S::Date(value.try_into().ok()?),
                PrimitiveType::Timestamp => S::Timestamp(value),
                PrimitiveType::TimestampNtz => S::TimestampNtz(value),
                _ => return None,
            }))
        };
        let lower = edge(&window.lower).map(|v| column().ge(v));
        let upper = edge(&window.upper).map(|v| column().le(v));
        let all: Vec<_> = lower.into_iter().chain(upper).collect();
        Ok((!all.is_empty()).then(|| Arc::new(Predicate::and_from(all))))
    }

    fn share(&self, groups: &[(usize, usize)], lanes: u32) -> Result<Vec<Vec<Piece>>> {
        let mut sizes = vec![];
        for (f, g) in groups {
            let look = self.table.look(&self.stream.files[*f])?;
            let group = look.meta.metadata().row_group(*g);
            sizes.push((group.compressed_size().max(1) as u64, group.num_rows().max(0) as u64));
        }
        let piece = |(i, start, rows): (usize, u64, u64)| (groups[i].0, groups[i].1, start, rows);
        let out = divide(&sizes, lanes.into()).into_iter();
        Ok(out.map(|pieces| pieces.into_iter().map(piece).collect()).collect())
    }

    /// Calls `each` for all rows of the pieces, with the values of `wanted`.
    fn rows(
        &self,
        pieces: &[Piece],
        wanted: &[usize],
        cancel: &Cancel,
        each: &mut dyn FnMut(Found) -> Result<()>,
    ) -> Result<()> {
        let columns = wanted.iter().map(|c| self.fields[*c].clone()).collect();
        let columns = self.table.wanted(columns)?;
        for (file, group, start, rows) in pieces {
            let file = &self.stream.files[*file];
            let part = (*group, *start..*start + *rows);
            self.table.rows(file, &columns, part, cancel, |batch, numbers| {
                let arrays = wanted.iter().zip(batch.columns());
                let arrays =
                    arrays.map(|(c, a)| self.lane(*c, a, &file.name)).collect::<Result<_>>()?;
                let more = match self.changes {
                    true => marks(&vec![(false, self.table.version()); numbers.len()]),
                    false => vec![],
                };
                each(Found::table(&self.stream, &file.name, numbers, wanted, arrays, more))
            })?;
        }
        Ok(())
    }

    /// Calls `each` with the changes of these versions.
    fn changed(
        &self,
        versions: Range<u64>,
        wanted: &[usize],
        cancel: &Cancel,
        each: &mut dyn FnMut(Found) -> Result<()>,
    ) -> Result<()> {
        if versions.is_empty() {
            return Ok(());
        }
        let files = &self.table.files;
        // What fails in the library itself is about the history: files that are gone, or columns
        // that changed too much.
        let failed = |e: delta_kernel::Error| {
            let e = files.explain(e);
            match e.class {
                ErrorClass::Transient | ErrorClass::Cancelled => e,
                _ => lost(files.folder(), format!("its changes cannot be read: {}", e.message)),
            }
        };
        let (start, end) = (versions.start, versions.end - 1);
        let feed = TableChanges::try_new(files.root(), files, start, Some(end)).map_err(failed)?;
        const KIND: &str = "_change_type";
        const VERSION: &str = "_commit_version";
        let more =
            [StructField::not_null(KIND, Type::STRING), StructField::not_null(VERSION, Type::LONG)];
        let schema = wanted.iter().map(|c| self.fields[*c].clone()).chain(more);
        let schema = StructType::try_new(schema).map_err(fatal)?;
        let scan =
            feed.into_scan_builder().with_schema(Arc::new(schema)).build().map_err(failed)?;
        let (name, mut first) = (files.folder().shown(""), 0);
        let mut olds = Olds::new(&self.stream.key, &self.fields, wanted, start);
        let mut send = |columns: Vec<ArrayRef>, rows: &[(bool, u64)]| {
            let numbers = (first..first + rows.len() as u64).collect();
            first += rows.len() as u64;
            each(Found::table(&self.stream, &name, numbers, wanted, columns, marks(rows)))
        };
        for batch in scan.execute(Arc::new(files.clone())).map_err(failed)? {
            cancel.check()?;
            let batch = ArrowEngineData::try_from_engine_data(batch.map_err(failed)?);
            let whole: RecordBatch = (*batch.map_err(fatal)?).into();
            let versions = whole.column(wanted.len() + 1).as_primitive::<Int64Type>().clone();
            let mut at = 0;
            while at < whole.num_rows() {
                let version = versions.value(at);
                let rows = (at..whole.num_rows()).take_while(|i| versions.value(*i) == version);
                let batch = whole.slice(at, rows.count());
                at += batch.num_rows();
                let version = version.max(0) as u64;
                if version != olds.version {
                    olds.end(&mut send)?;
                    olds.version = version;
                }
                let kinds = batch.column(wanted.len()).as_string::<i32>();
                let is = |all: &[&str]| -> BooleanArray {
                    kinds.iter().map(|k| Some(k.is_some_and(|k| all.contains(&k)))).collect()
                };
                let deleted = is(&["delete", "update_preimage"]);
                let column = |(c, a): (&usize, &ArrayRef)| {
                    let array = self.lane(*c, a, &name)?;
                    // A deleted row has nothing but its key.
                    match self.stream.key.contains(self.fields[*c].name()) {
                        true => Ok(array),
                        false => nullif(&array, &deleted).map_err(fatal),
                    }
                };
                let columns = wanted.iter().zip(batch.columns()).map(column);
                let columns: Vec<_> = columns.collect::<Result<_>>()?;
                let old = is(&["update_preimage"]);
                olds.see(&columns, &old, &deleted)?;
                let stays = not(&old).map_err(fatal)?;
                let some = |a: &ArrayRef| filter(a, &stays).map_err(fatal);
                let columns = columns.iter().map(some).collect::<Result<Vec<_>>>()?;
                let rows =
                    deleted.iter().zip(stays.iter()).filter(|(_, stays)| *stays == Some(true));
                let rows: Vec<_> = rows.map(|(gone, _)| (gone == Some(true), version)).collect();
                if !rows.is_empty() {
                    send(columns, &rows)?;
                }
            }
        }
        olds.end(&mut send)
    }
}

/// Takes rows of a version, and whether each is gone.
type Send<'a> = dyn FnMut(Vec<ArrayRef>, &[(bool, u64)]) -> Result<()> + 'a;

/// The rows of one version as they were before an update. Only those whose key is gone are of
/// interest, and that is known at the end of the version.
struct Olds {
    version: u64,
    /// Where the key is.
    key: Vec<usize>,
    keys: Option<RowConverter>,
    held: Vec<Vec<ArrayRef>>,
    /// Keys that rows have after the version.
    there: HashSet<OwnedRow>,
}

impl Olds {
    fn new(key: &[String], fields: &[StructField], wanted: &[usize], version: u64) -> Self {
        let at = |k: &String| wanted.iter().position(|c| fields[*c].name() == k);
        let key = key.iter().filter_map(at).collect();
        Self { version, key, keys: None, held: vec![], there: HashSet::new() }
    }

    fn rows(&mut self, columns: &[ArrayRef]) -> Result<Rows> {
        let key: Vec<_> = self.key.iter().map(|k| columns[*k].clone()).collect();
        if self.keys.is_none() {
            let fields = key.iter().map(|k| SortField::new(k.data_type().clone())).collect();
            self.keys = Some(RowConverter::new(fields).map_err(fatal)?);
        }
        let keys = self.keys.as_ref().expect("made above");
        keys.convert_columns(&key).map_err(fatal)
    }

    fn see(
        &mut self,
        columns: &[ArrayRef],
        old: &BooleanArray,
        deleted: &BooleanArray,
    ) -> Result<()> {
        if old.true_count() > 0 {
            let some = |a: &ArrayRef| filter(a, old).map_err(fatal);
            self.held.push(columns.iter().map(some).collect::<Result<_>>()?);
        }
        let rows = self.rows(columns)?;
        let there = rows.iter().zip(deleted.values()).filter(|(_, gone)| !gone);
        self.there.extend(there.map(|(row, _)| row.owned()));
        Ok(())
    }

    /// Sends the rows whose key is gone.
    fn end(&mut self, send: &mut Send) -> Result<()> {
        for columns in std::mem::take(&mut self.held) {
            let rows = self.rows(&columns)?;
            let gone = rows.iter().map(|row| Some(!self.there.contains(&row.owned())));
            let gone: BooleanArray = gone.collect();
            if gone.true_count() > 0 {
                let some = |a: &ArrayRef| filter(a, &gone).map_err(fatal);
                let columns = columns.iter().map(some).collect::<Result<_>>()?;
                send(columns, &vec![(true, self.version); gone.true_count()])?;
            }
        }
        self.there.clear();
        Ok(())
    }
}

/// Divides row groups, each with its bytes and rows, into at most `lanes` lists of about the same
/// size: the number of a group, its first row and how many. They keep their order, so only those at
/// the end of a list are cut.
fn divide(groups: &[(u64, u64)], lanes: u64) -> Vec<Vec<(usize, u64, u64)>> {
    let total: u64 = groups.iter().map(|g| g.0).sum();
    let lanes = total.div_ceil(MIN_PIECE).clamp(1, lanes.max(1));
    let mut out = vec![vec![]];
    let mut before = 0;
    for (i, (bytes, rows)) in groups.iter().copied().enumerate() {
        let mut start = 0;
        while start < rows {
            let last = out.len() as u64 == lanes;
            // The list is full there.
            let edge = (total * out.len() as u64 / lanes).saturating_sub(before);
            let mut end = if last { rows } else { rows.min(rows * edge / bytes) };
            // A few rows are not worth a cut.
            if (rows - end) * 10 < rows {
                end = rows;
            } else if end.saturating_sub(start) * 10 < rows {
                end = start;
            }
            if end > start {
                out.last_mut().expect("there is one").push((i, start, end - start));
                start = end;
            }
            if start < rows {
                out.push(vec![]);
            }
        }
        before += bytes;
    }
    out.retain(|pieces| !pieces.is_empty());
    if out.is_empty() {
        out.push(vec![]);
    }
    out
}

/// Whether each row is gone, and when. Of one version, what is there comes after what is gone.
fn marks(rows: &[(bool, u64)]) -> Vec<ArrayRef> {
    let deleted: BooleanArray = rows.iter().map(|(gone, _)| Some(*gone)).collect();
    let when = rows.iter().map(|(gone, version)| (version * 2 + u64::from(!gone)) as i64);
    vec![Arc::new(deleted), Arc::new(Int64Array::from_iter_values(when))]
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.streams[stream].stream.bounds.clone()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let s = &self.streams[stream];
        let columns = s.stream.chosen(spec)?;
        let window = spec.window.as_ref();
        let parts = match s.feed {
            Some(_) => vec![vec![]],
            None => s.share(&s.groups(window)?, spec.target_partitions)?,
        };
        let descriptor = |pieces| {
            json!(Descriptor { pieces, columns: columns.clone(), window: spec.window.clone() })
        };
        let plan = s.stream.plan(&columns, parts.into_iter().map(descriptor));
        Ok(StreamPlan { changes: s.changes, ..plan })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let s = &self.streams[stream];
        let Descriptor { pieces, columns, window } =
            serde_json::from_value(partition.descriptor.clone())
                .map_err(|_| Error::fatal("not a partition of this connector"))?;
        let window = window.as_ref();
        send(&s.stream, columns, window, schema, out, |wanted, each| match &s.feed {
            Some(versions) => s.changed(versions.clone(), wanted, cancel, each),
            None => s.rows(&pieces, wanted, cancel, each),
        })
    }

    fn finish(&self) -> Result<ReadEnd> {
        self.cancel.check()?;
        Ok(self.end.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lanes_get_about_the_same() {
        const MB: u64 = 1 << 20;
        type Groups = Vec<(u64, u64)>;
        let cases: [(Groups, u64, usize); 6] = [
            (vec![], 4, 1),
            (vec![(MB, 100); 5], 4, 1),
            (vec![(300 * MB, 1000)], 4, 4),
            (vec![(33 * MB, 1000); 6], 4, 4),
            (vec![(100 * MB, 10), (MB, 1), (MB, 0), (100 * MB, 7), (3, 5)], 3, 3),
            ((1..100).map(|i| (i * MB / 3, i * 7 % 50)).collect(), 7, 7),
        ];
        for (groups, lanes, expected) in cases {
            let out = divide(&groups, lanes);
            assert_eq!(out.len(), expected, "{groups:?}");
            // Every row once, in order.
            let mut next: Vec<u64> = vec![0; groups.len()];
            let share = groups.iter().map(|g| g.0).sum::<u64>() / expected as u64;
            for pieces in &out {
                let mut bytes = 0;
                for (i, start, rows) in pieces {
                    assert_eq!(next[*i], *start);
                    next[*i] += rows;
                    bytes += groups[*i].0 * rows / groups[*i].1;
                }
                let most = groups.iter().map(|g| g.0).max().unwrap_or(0);
                assert!(bytes <= share + most / 5 + 1, "{bytes} of {share}: {groups:?}");
            }
            assert!(next.iter().zip(&groups).all(|(n, g)| *n == g.1));
        }
    }
}
