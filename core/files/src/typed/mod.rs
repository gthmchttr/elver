//! What formats share whose files say the types of their columns, such as Parquet (feature
//! `typed`). A connector says how to look at a file, divide files into pieces and read pieces, and
//! [`Files`] is its source. For Arrow data, [`send`] converts and filters what was read, and
//! [`arrow_schema`] and [`filled`] prepare what is written.

mod convert;
mod nested;
mod read;

pub use convert::{column_type, convert, Converted};
pub use read::{send, Found, Keys};

use crate::handle::Handle;
use crate::list::{given_columns, Entry};
use crate::open::{self, HELD};
use crate::settings::{parse, Compress, Find, Place, Reading};
use crate::write::Target;
use elver_sdk::arrow::array::{new_null_array, ArrayRef};
use elver_sdk::arrow::compute::{cast_with_options, CastOptions};
use elver_sdk::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Error, LaneWriter, Result, Snapshot, Source};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

/// Smaller pieces are not worth a lane.
pub const MIN_PIECE: u64 = 1 << 20;

/// What to do with a time that microseconds cannot hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Nanoseconds {
    Error,
    Cut,
    Text,
}

impl Nanoseconds {
    /// Reads the setting that [`source_settings`] describes.
    pub fn read(config: &Value) -> Result<Self> {
        #[derive(Deserialize)]
        struct Raw {
            nanoseconds: Nanoseconds,
        }
        Ok(parse::<Raw>(config)?.nanoseconds)
    }
}

/// The settings of a source. `example` is a pattern, and `path` the help of that setting.
pub fn source_settings(example: &str, path: Option<&str>) -> Vec<Setting> {
    let options = ["error", "cut", "text"].map(String::from).to_vec();
    let nanoseconds = Setting::optional(
        "nanoseconds",
        SettingKind::Choice { options },
        "times finer than a microsecond: error refuses the row, cut drops the last digits, text \
         loads all times of such columns as text",
    )
    .default("error");
    let key = Find::typing(false).into_iter().filter(|s| s.name == "key");
    let which = Find::which(example).into_iter().map(|s| match (s.name.as_str(), path) {
        ("path", Some(help)) => Setting::required("path", SettingKind::Text, help),
        _ => s,
    });
    which.chain(key).chain([nanoseconds]).collect()
}

/// Where to write files that are compressed inside, if at all, and never as a whole.
pub fn place(config: &Value, endings: &[&str], name: &str) -> Result<Place> {
    let mut config = config.clone();
    if let Some(all) = config.as_object_mut() {
        all.remove("compression");
    }
    let place = Place::new(&config, endings)?;
    if place.compression != Compress::None {
        return Err(Error::config(format!(
            "path cannot end in .gz or .zst: {name} compresses inside the file, see compression"
        )));
    }
    Ok(place)
}

/// The type both fit into, if there is one.
pub fn common(a: &ColumnType, b: &ColumnType) -> Option<ColumnType> {
    if a.holds(b) {
        Some(a.clone())
    } else if b.holds(a) {
        Some(b.clone())
    } else {
        None
    }
}

/// Times that are text only because some files have finer ones.
fn both_times(nanoseconds: Nanoseconds, a: &ColumnType, b: &ColumnType) -> bool {
    use ColumnType::{Text, Time, Timestamp};
    nanoseconds == Nanoseconds::Text
        && matches!((a, b), (Text, Time | Timestamp { .. }) | (Time | Timestamp { .. }, Text))
}

/// A format whose files say the types of their columns.
pub trait Format: Send + Sync + 'static {
    const NAME: &'static str;
    const ENDINGS: &'static [&'static str];
    /// What is known of a file once it was looked at.
    type Meta: Send + Sync + 'static;
    /// A part of the files, which one lane reads.
    type Piece: Serialize + DeserializeOwned;

    /// Looks at a file, and says how many rows it has.
    fn look(
        entry: &Entry,
        file: &Handle,
        nanoseconds: Nanoseconds,
        cancel: &Cancel,
    ) -> Result<(Self::Meta, u64)>;

    /// The columns of a file.
    fn fields(meta: &Self::Meta, nanoseconds: Nanoseconds) -> Result<Vec<Field>>;

    /// The highest value of a column that can be a cursor.
    fn bounds(work: &Work<Self::Meta>, column: usize) -> Result<CursorBounds>;

    /// At most `lanes` lists of pieces, together with all rows that may be in the window.
    fn pieces(
        work: &Work<Self::Meta>,
        window: Option<&Window>,
        lanes: u32,
    ) -> Result<Vec<Vec<Self::Piece>>>;

    /// Sends the rows of `pieces` that are in the window, with these columns.
    fn read(
        work: &Work<Self::Meta>,
        pieces: &[Self::Piece],
        columns: Vec<usize>,
        window: Option<&Window>,
        schema: SchemaRef,
        out: &mut LaneWriter,
    ) -> Result<()>;
}

/// A file of an open view.
pub struct File<M> {
    pub entry: Entry,
    held: Option<Handle>,
    pub meta: M,
    pub rows: u64,
    /// For each column of the stream, which one it is here, if any.
    pub roots: Vec<Option<usize>>,
    /// For those it does not have, what its folders say.
    pub given: Vec<Option<String>>,
}

impl<M> open::Looked for File<M> {
    fn entry(&self) -> &Entry {
        &self.entry
    }
    fn rows(&self) -> u64 {
        self.rows
    }
    fn held(&self) -> Option<&Handle> {
        self.held.as_ref()
    }
}

/// A stream of an open view.
pub type Stream<M> = open::Stream<File<M>>;

/// How rows of one stream are read.
pub struct Work<'a, M> {
    pub stream: &'a Stream<M>,
    pub nanoseconds: Nanoseconds,
    pub cancel: &'a Cancel,
}

/// The source of a format.
pub struct Files<F> {
    reads: ByStream<Reading<Nanoseconds>>,
    format: PhantomData<F>,
}

impl<F: Format> Files<F> {
    pub fn new(reads: ByStream<Reading<Nanoseconds>>) -> Self {
        Self { reads, format: PhantomData }
    }
}

/// Looks at all files of a stream and works out its columns. `known` are columns of earlier reads,
/// which come first.
fn view<F: Format>(
    Reading { find, format: nanoseconds }: &Reading<Nanoseconds>,
    mut stream: open::Wanted<'_>,
    held: &AtomicUsize,
    cancel: &Cancel,
) -> Result<Stream<F::Meta>> {
    let schema_error = |why| Error::new(ErrorClass::Schema, why);
    let entries = std::mem::take(&mut stream.entries);
    let (name, known) = (stream.name, stream.known);
    let mut fields = known.to_vec();
    let given = given_columns(&entries, true);
    let mut files = vec![];
    let looked = open::each(find, &entries, |entry| {
        cancel.check()?;
        let file = entry.open(cancel)?;
        let found = F::look(entry, &file, *nanoseconds, cancel)?;
        let open = held.fetch_add(1, Relaxed) + 1;
        Ok((file.worth_keeping(open, HELD).then_some(file), found))
    })?;
    for (entry, (held, (meta, rows))) in entries.into_iter().zip(looked) {
        let mut mine = HashSet::new();
        for f in F::fields(&meta, *nanoseconds).map_err(|e| e.context(&entry.name))? {
            if !mine.insert(f.name.clone()) {
                let why = format!("{}: two columns are named {:?}", entry.name, f.name);
                return Err(schema_error(why));
            }
            let Some(old) = fields.iter_mut().find(|o| o.name == f.name) else {
                // Rows of the files before this one have no value for it.
                let nullable = f.nullable || !files.is_empty() || !known.is_empty();
                fields.push(Field::new(f.name, f.ty, nullable));
                continue;
            };
            old.nullable |= f.nullable;
            old.ty = match common(&old.ty, &f.ty) {
                Some(ty) => ty,
                None if both_times(*nanoseconds, &old.ty, &f.ty) => ColumnType::Text,
                None => {
                    let why = format!(
                        "{}: column {:?} is {:?}, but {:?} in the files before it",
                        entry.name, old.name, f.ty, old.ty
                    );
                    return Err(schema_error(why));
                }
            };
        }
        fields.iter_mut().filter(|f| !mine.contains(&f.name)).for_each(|f| f.nullable = true);
        files.push(File { held, entry, meta, rows, roots: vec![], given: vec![] });
    }
    for (name, ty) in given {
        if fields.iter().all(|f| f.name != name) {
            fields.push(Field::new(name, ty, true));
        }
    }
    if fields.is_empty() {
        let why = format!("stream {name:?} has no columns, or there are no files");
        return Err(schema_error(why));
    }

    let names: Vec<_> = fields.iter().map(|f| f.name.as_str()).collect();
    let key = open::key(find, &stream, std::iter::empty(), &names)?;
    for file in &mut files {
        let here = F::fields(&file.meta, *nanoseconds)?;
        let find = |name: &str| here.iter().position(|f| f.name == name);
        file.roots = fields.iter().map(|f| find(&f.name)).collect();
        file.given = fields.iter().map(|f| file.entry.given(&f.name)).collect();
        let missing = |k: &&String| find(k).is_none() && file.entry.given(k).is_none();
        if let Some(k) = key.iter().find(missing) {
            return Err(schema_error(format!("{}: no key column {k:?}", file.entry.name)));
        }
    }
    let columns = fields.into_iter().map(|f| {
        let nullable = f.nullable && !key.contains(&f.name);
        (f.name, crate::value::Reader { ty: f.ty, strict: true, nullable })
    });
    Ok(open::Stream::new(name, files, columns.collect(), key))
}

struct View<F: Format> {
    /// Of each stream.
    nanoseconds: Vec<Nanoseconds>,
    cancel: Cancel,
    streams: Vec<Stream<F::Meta>>,
    end: ReadEnd,
}

impl<F: Format> View<F> {
    fn work<'a>(&'a self, stream: usize, cancel: &'a Cancel) -> Work<'a, F::Meta> {
        Work { stream: &self.streams[stream], nanoseconds: self.nanoseconds[stream], cancel }
    }
}

impl<F: Format> Source for Files<F> {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let streams = open::streams(&self.reads, F::NAME, F::ENDINGS, cancel)?;
        streams.values().flatten().take(1).try_for_each(|f| f.check(cancel))
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        open::discover(&self.reads, F::NAME, F::ENDINGS, cancel, |stream, read| {
            view::<F>(read, stream, &HELD.into(), cancel)
        })
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let held = AtomicUsize::new(0);
        let (streams, end) =
            open::open(&self.reads, F::NAME, F::ENDINGS, spec, cancel, |stream, read| {
                if stream.first {
                    held.store(0, Relaxed);
                }
                view::<F>(read, stream, &held, cancel)
            })?;
        let format = |s: &Stream<F::Meta>| Ok(self.reads.of(&s.id)?.format);
        let nanoseconds = streams.iter().map(format).collect::<Result<_>>()?;
        let mut view = View::<F> { nanoseconds, cancel: cancel.clone(), streams, end };
        for (i, open) in spec.streams.iter().enumerate() {
            if let Some(cursor) = &open.cursor {
                let column = view.streams[i].column(cursor)?;
                crate::cursor::usable(&view.streams[i].readers[column].ty)
                    .map_err(|e| e.context(format!("column {cursor:?}")))?;
                view.streams[i].bounds = Some(F::bounds(&view.work(i, cancel), column)?);
            }
        }
        Ok(Box::new(view))
    }
}

#[derive(Serialize, Deserialize)]
struct Descriptor<P> {
    pieces: Vec<P>,
    columns: Vec<usize>,
    window: Option<Window>,
}

impl<F: Format> Snapshot for View<F> {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.streams[stream].bounds.clone()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let s = &self.streams[stream];
        let columns = s.chosen(spec)?;
        let work = self.work(stream, &self.cancel);
        let parts = F::pieces(&work, spec.window.as_ref(), spec.target_partitions)?;
        let descriptor = |pieces| {
            let (columns, window) = (columns.clone(), spec.window.clone());
            json!(Descriptor { pieces, columns, window })
        };
        Ok(s.plan(&columns, parts.into_iter().map(descriptor)))
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let Descriptor::<F::Piece> { pieces, columns, window } =
            serde_json::from_value(partition.descriptor.clone())
                .map_err(|_| Error::fatal("not a partition of this connector"))?;
        let work = self.work(stream, cancel);
        F::read(&work, &pieces, columns, window.as_ref(), schema, out)
    }

    fn finish(&self) -> Result<ReadEnd> {
        Ok(self.end.clone())
    }
}

/// The types as Arrow has them. The library makes a JSON column of one that says so completely.
pub fn arrow_schema(fields: Vec<Field>) -> SchemaRef {
    let schema = to_arrow(&Schema { fields });
    let fields = schema.fields().iter().map(|f| {
        let mut metadata = f.metadata().clone();
        if f.extension_type_name() == Some("arrow.json") {
            metadata.insert("ARROW:extension:metadata".to_string(), String::new());
        }
        f.as_ref().clone().with_metadata(metadata)
    });
    Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()))
}

/// The columns as a file with this schema has them: they may be wider than what arrives, or not
/// arrive at all.
pub fn filled(
    columns: &[Target],
    schema: &ArrowSchema,
    batch: &RecordBatch,
) -> Result<Vec<ArrayRef>> {
    let fill = |(target, field): (&Target, &Arc<elver_sdk::arrow::datatypes::Field>)| {
        let to = field.data_type();
        let Some(i) = target.from else { return Ok(new_null_array(to, batch.num_rows())) };
        let column = batch.column(i);
        if column.data_type() == to {
            return Ok(column.clone());
        }
        let options = CastOptions { safe: false, ..CastOptions::default() };
        cast_with_options(column, to, &options).map_err(|e| Error::fatal(e.to_string()))
    };
    columns.iter().zip(schema.fields()).map(fill).collect()
}
