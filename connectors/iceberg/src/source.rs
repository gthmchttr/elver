//! Reading tables. A read is of one snapshot, whose files never change. What is new since a snapshot
//! are the files that later ones have added.

use crate::catalog::Ident;
use crate::config::Reading;
use crate::files::Files;
use crate::manifest::{Entry, ADDED};
use crate::table::{arrow, DataFile, Table};
use elver_cloud::parallel::each;
use elver_files::typed::{convert, Keys, Nanoseconds};
use elver_lake::merge::ordered;
use elver_lake::source::{lost, Opened};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Error, LaneWriter, Result, Snapshot};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

/// Tables that are looked at at once.
const AT_ONCE: usize = 8;

pub struct Source(pub ByStream<Reading>);

/// Where a resumed read continues.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Place {
    id: String,
    /// `None` if the table had no rows yet.
    snapshot: Option<i64>,
}
type Looked = (Table, Vec<Field>, Vec<String>);
type Position = BTreeMap<String, Place>;

struct View {
    streams: Vec<Opened<Table>>,
    /// The files are all of the snapshot.
    whole: bool,
    end: ReadEnd,
    cancel: Cancel,
}

fn full(stream: &StreamId) -> String {
    match &stream.namespace {
        Some(space) => format!("{space}.{}", stream.name),
        None => stream.name.clone(),
    }
}

impl Reading {
    fn load(&self, table: &Ident, cancel: &Cancel) -> Result<Option<Table>> {
        let Some(loaded) = self.place.catalog.load(table, cancel)? else { return Ok(None) };
        let files = Files::new(&self.place, table, &loaded, cancel)?;
        Table::new(files, loaded).map(Some)
    }

    /// The name of every table.
    fn tables(&self, cancel: &Cancel) -> Result<Vec<StreamId>> {
        let catalog = &self.place.catalog;
        let mut out = vec![];
        if let Some(space) = &self.place.space {
            let names = catalog.tables(&crate::catalog::levels(space)?, cancel)?;
            out.extend(names.into_iter().map(|name| StreamId { namespace: None, name }));
        } else {
            let mut spaces = catalog.spaces(None, cancel)?;
            while let Some(space) = spaces.pop() {
                cancel.check()?;
                let namespace = Some(space.join("."));
                let names = catalog.tables(&space, cancel)?.into_iter();
                out.extend(names.map(|name| StreamId { namespace: namespace.clone(), name }));
                spaces.extend(catalog.spaces(Some(&space), cancel)?);
            }
        }
        out.sort_by_key(full);
        Ok(out)
    }

    fn key(&self, stream: &StreamId, table: &Table) -> Result<Vec<String>> {
        let is = |name: &String| *name == stream.name || *name == full(stream);
        let own = self.keys.iter().find(|(name, _)| is(name)).map(|(_, key)| key);
        let key = own.unwrap_or(&self.key);
        match key.iter().find(|k| table.schema.index(k).is_none()) {
            None if !key.is_empty() => Ok(key.clone()),
            Some(k) if own.is_some() => Err(Error::config(format!(
                "stream {:?} has no column {k:?}, which key names",
                full(stream)
            ))),
            // Settings for all streams may name columns that only some have.
            Some(_) => Ok(vec![]),
            None => {
                let name = |id: &i32| {
                    let column = table.schema.columns.iter().find(|c| c.id == *id);
                    column.map(|c| c.name.clone())
                };
                Ok(table
                    .schema
                    .identifiers
                    .iter()
                    .map(name)
                    .collect::<Option<_>>()
                    .unwrap_or_default())
            }
        }
    }
}

impl Source {
    fn tables(&self, cancel: &Cancel) -> Result<Vec<StreamId>> {
        let mut out: Vec<StreamId> = vec![];
        let mut seen: Vec<&Reading> = vec![];
        for (_, reading) in self.0.iter() {
            if seen.iter().any(|r| r.place == reading.place) {
                continue;
            }
            seen.push(reading);
            for stream in reading.tables(cancel)? {
                let here = self.0.of(&stream).is_ok_and(|r| r.place == reading.place);
                if here && !out.contains(&stream) {
                    out.push(stream);
                }
            }
        }
        if out.is_empty() {
            return Err(Error::config("the catalog has no Iceberg tables there"));
        }
        for (_, reading) in self.0.iter() {
            let is = |name: &String| out.iter().any(|s| s.name == *name || full(s) == *name);
            if let Some((name, _)) = reading.keys.iter().find(|(name, _)| !is(name)) {
                return Err(Error::config(format!("key is set for {name:?}, which is no table")));
            }
        }
        Ok(out)
    }

    /// A table, its columns and its key. `None` if there is none.
    fn look(&self, stream: &StreamId, cancel: &Cancel) -> Result<Option<Looked>> {
        let reading = self.0.of(stream)?;
        let ident = reading.place.ident(stream)?;
        let named = |e: Error| e.context(format!("table {ident}"));
        let Some(table) = reading.load(&ident, cancel).map_err(named)? else { return Ok(None) };
        let key = reading.key(stream, &table)?;
        let mut fields = table.columns().map_err(named)?;
        // A null in a key is a bad row.
        fields.iter_mut().filter(|f| key.contains(&f.name)).for_each(|f| f.nullable = false);
        Ok(Some((table, fields, key)))
    }

    fn missing(&self, stream: &StreamId, cancel: &Cancel) -> Result<Error> {
        let place = &self.0.of(stream)?.place;
        let ident = place.ident(stream)?;
        let known = place.catalog.tables(&ident.space, cancel)?;
        let known: Vec<_> = known.iter().take(10).map(String::as_str).collect();
        let why = format!("there is no table {ident}; there are {}", known.join(", "));
        Ok(Error::config(why))
    }

    fn opened(
        &self,
        stream: &StreamId,
        position: Option<&Position>,
        left: &mut u64,
        cancel: &Cancel,
    ) -> Result<(Opened<Table>, Place, bool)> {
        let Some((table, columns, key)) = self.look(stream, cancel)? else {
            return Err(self.missing(stream, cancel)?);
        };
        let now = table.meta.current()?.map(|s| s.snapshot_id);
        let mut place = Place { id: table.id().into(), snapshot: now };
        let mut more = false;
        let files = match position.and_then(|p| p.get(&full(stream))) {
            None => table.list(|_| true)?,
            Some(from) => {
                if from.id != place.id {
                    let why = "another table took the place of the one loaded before";
                    return Err(lost(&full(stream), why));
                }
                let (files, end) = added(&table, &full(stream), from.snapshot, left)?;
                more = end != now;
                place.snapshot = end;
                files
            }
        };
        let fields = arrow(&table.schema.columns)?;
        let fields = fields.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut opened = Opened::new(&stream.name, table, files, (columns, fields), key);
        opened.stream.id = stream.clone();
        Ok((opened, place, more))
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
        let whole = position.as_ref().is_none_or(BTreeMap::is_empty);
        let mut view =
            View { streams: vec![], whole, end: ReadEnd::default(), cancel: cancel.clone() };
        let mut next = position.clone();
        let mut left = max_rows.unwrap_or(u64::MAX);
        for open in &spec.streams {
            let (opened, place, more) =
                self.opened(&open.stream, position.as_ref(), &mut left, cancel)?;
            view.streams.push(opened);
            view.end.more |= more;
            next.iter_mut().for_each(|next| drop(next.insert(full(&open.stream), place.clone())));
        }
        view.end.position = next.map(|next| json!(next));
        // All of them were like this at one moment if none has changed since.
        for (open, s) in spec.streams.iter().zip(&view.streams).filter(|_| spec.streams.len() > 1) {
            let reading = self.0.of(&open.stream)?;
            let now = reading.load(&reading.place.ident(&open.stream)?, cancel)?;
            let current = |t: &Table| Ok::<_, Error>(t.meta.current()?.map(|s| s.snapshot_id));
            let same = match &now {
                Some(now) => now.id() == s.table.id() && current(now)? == current(&s.table)?,
                None => false,
            };
            if !same {
                return Ok(None);
            }
        }
        for (open, s) in spec.streams.iter().zip(&mut view.streams) {
            if let Some(cursor) = &open.cursor {
                s.set_cursor(cursor, cancel)?;
            }
        }
        Ok(Some(view))
    }
}

/// The files that the snapshots after `from` have added, and the last one of those that were read.
fn added(
    table: &Table,
    name: &str,
    from: Option<i64>,
    left: &mut u64,
) -> Result<(Vec<DataFile>, Option<i64>)> {
    let mut new = vec![];
    let mut at = table.meta.current()?.map(|s| s.snapshot_id);
    while at != from {
        let Some(snapshot) = at.and_then(|id| table.meta.snapshot(id)) else {
            // It is still known, but the table went back to an older one.
            let known = from.is_some_and(|id| table.meta.snapshot(id).is_some());
            let why = match at.is_none() || known {
                true => "the snapshot loaded last is no longer one of the table",
                false => "snapshots have expired that were not loaded yet",
            };
            return Err(lost(name, why));
        };
        new.push(snapshot);
        at = snapshot.parent_snapshot_id;
    }
    let (mut out, mut end) = (vec![], from);
    for snapshot in new.into_iter().rev() {
        if *left == 0 {
            break;
        }
        let id = snapshot.snapshot_id;
        end = Some(id);
        match snapshot.summary.get("operation").map(String::as_str) {
            Some("append") => {}
            // The same rows in other files.
            Some("replace") => continue,
            _ => return Err(lost(name, format!("snapshot {id} changed or deleted rows"))),
        }
        let mut manifests = table.manifests(id)?;
        manifests.retain(|m| m.snapshot == id);
        if manifests.iter().any(|m| m.deletes) {
            return Err(lost(name, format!("snapshot {id} deleted rows")));
        }
        for (_, entry) in table.entries(&manifests)? {
            if entry.status == ADDED && entry.snapshot == Some(id) {
                *left = left.saturating_sub(entry.file.rows.max(0) as u64);
                out.push(DataFile::new(Arc::new(entry), vec![]));
            }
        }
    }
    Ok((out, end))
}

/// The files that may have rows in the window, as far as the metadata says. `None` if it does not.
fn near(s: &Opened<Table>, window: &Window) -> Result<Option<HashSet<String>>> {
    let Some(filter) = s.stream.filter(Some(window))? else { return Ok(None) };
    let (column, to) = (filter.column, s.stream.lane.field(filter.column).data_type());
    let fields = arrow(&s.table.schema.columns)?;
    let (field, ty) = (fields.field(column), &s.stream.readers[column].ty);
    // Text is not in the order of the numbers in it.
    if !ordered(field.data_type()) || *ty == ColumnType::NumericText {
        return Ok(None);
    }
    let entries: Vec<&Entry> = s.stream.files.iter().map(|f| &*f.entry).collect();
    let Some(bounds) = s.table.bounds(column, &entries)? else { return Ok(None) };
    let keys = |a: &ArrayRef| Keys::new(ty, &convert(a, field, to, Nanoseconds::Error)?.array);
    let (low, high) = (keys(&bounds[0])?, keys(&bounds[1])?);
    let id = s.table.schema.columns[column].id;
    let mut out = HashSet::new();
    for (i, entry) in entries.iter().enumerate() {
        let may = match (low.get(i)?, high.get(i)?) {
            (Some(low), Some(high)) => {
                filter.reaches(low, high)
                    || (filter.keeps_nulls() && entry.file.nulls.get(&id) != Some(&0))
            }
            _ => true,
        };
        if may {
            out.insert(entry.file.path.clone());
        }
    }
    Ok(Some(out))
}

impl elver_sdk::Source for Source {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let tables = self.tables(cancel)?;
        self.look(&tables[0], cancel).map(drop)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let all = each(&self.tables(cancel)?, AT_ONCE, |stream| {
            cancel.check()?;
            // It may be gone since the catalog named it.
            let Some((table, fields, key)) = self.look(stream, cancel)? else { return Ok(None) };
            let now = table.meta.current()?;
            // Some programs do not say how many there are.
            let count = |what: &str| match now {
                Some(snapshot) => snapshot.count(what).map(|n| n.max(0) as u64),
                None => Some(0),
            };
            let gone = count("total-position-deletes").unwrap_or(0);
            let note = "loads added rows only, and fails if older ones were changed or deleted";
            Ok::<_, Error>(Some(StreamInfo {
                id: stream.clone(),
                schema: Schema { fields },
                primary_key: key,
                est_rows: count("total-records").map(|n| n.saturating_sub(gone)),
                est_bytes: count("total-files-size"),
                filter: None,
                resume: Resume { refused: None, note: Some(note.into()) },
                loses: None,
            }))
        })?;
        Ok(all.into_iter().flatten().collect())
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

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.streams[stream].stream.bounds.clone()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let s = &self.streams[stream];
        let window = spec.window.as_ref().filter(|_| self.whole);
        let near = window.map(|w| near(s, w)).transpose()?.flatten();
        s.plan(spec, near.as_ref())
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
        s.read(partition, schema, out, |pieces, wanted, each| {
            s.rows(pieces, wanted, cancel, &|_| vec![], each)
        })
    }

    fn finish(&self) -> Result<ReadEnd> {
        self.cancel.check()?;
        Ok(self.end.clone())
    }
}
