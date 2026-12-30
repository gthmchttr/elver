//! One version of a table: its columns, its files, and the rows in them.

use crate::catalog::Loaded;
use crate::deletes::{DeleteFile, Deletes};
use crate::files::Files;
use crate::manifest::{self, Entry, Manifest, DATA};
use crate::spec::{schema_error, Column, Mapped, Metadata, Plain, Schema, Spec, Type, ID};
use crate::transform::Transform;
use crate::types;
use crate::values::Datum;
use elver_cloud::parallel::each;
use elver_lake::input::Input;
use elver_lake::read::{self, Look, Part};
use elver_lake::{broken, fatal};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast_with_options, CastOptions};
use elver_sdk::arrow::datatypes::{
    DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef,
};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ErrorClass, Field};
use elver_sdk::{Cancel, Error, Result};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::ProjectionMask;
use std::sync::{Arc, OnceLock};

const MAPPING: &str = "schema.name-mapping.default";

#[derive(Clone)]
pub struct Table {
    pub files: Files,
    pub meta: Arc<Metadata>,
    pub schema: Arc<Schema>,
    /// The ids of columns in files without any.
    mapping: Arc<Vec<Mapped>>,
    live: Arc<OnceLock<Live>>,
}

/// What a snapshot consists of.
pub struct Live {
    pub manifests: Vec<Manifest>,
    /// The number of the manifest that has it, and the file.
    pub entries: Vec<(usize, Arc<Entry>)>,
    deletes: Deletes,
}

/// A file with rows of the table.
pub struct DataFile {
    pub entry: Arc<Entry>,
    deletes: Vec<Arc<DeleteFile>>,
    look: OnceLock<Look>,
}

/// Columns to read, which are the same for all files.
pub struct Columns(Vec<Column>);

pub fn options() -> ArrowReaderOptions {
    // The names and types are those of Parquet, whatever the program that wrote it had.
    ArrowReaderOptions::new().with_skip_arrow_metadata(true)
}

/// The types of the fields of a spec. A field of a column that is gone has the type it had.
pub fn part_types(meta: &Metadata, schemas: &[Schema], spec: &Spec) -> Result<Vec<Plain>> {
    let one = |field: &crate::spec::PartField| {
        let ty = column(meta, schemas, field.source_id).and_then(|c| c.plain());
        // Without a column nobody can say more about a null.
        let ty = ty.or((field.transform == Transform::Void).then_some(Plain::Int));
        ty.and_then(|ty| field.transform.result(ty)).ok_or_else(|| {
            let transform = String::from(field.transform.clone());
            let why = format!(
                "the table is divided by {} with {transform}, which Elver does not know",
                field.name
            );
            Error::config(why)
        })
    };
    spec.fields.iter().map(one).collect()
}

/// The column with this id, also if it is gone.
fn column<'a>(meta: &Metadata, schemas: &'a [Schema], id: i32) -> Option<&'a Column> {
    let now = schemas.iter().filter(|s| s.id == meta.current_schema_id);
    now.chain(schemas.iter().rev()).find_map(|s| s.columns.iter().find(|c| c.id == id))
}

impl Table {
    pub fn new(files: Files, loaded: Loaded) -> Result<Self> {
        let meta = loaded.metadata;
        if meta.format_version > 3 {
            let why = format!(
                "the table has version {} of the format, and Elver knows up to 3",
                meta.format_version
            );
            return Err(Error::config(why));
        }
        if !meta.encryption_keys.is_empty() {
            return Err(Error::config("the table is encrypted, which Elver cannot read"));
        }
        let mapping = match meta.properties.get(MAPPING) {
            Some(text) => serde_json::from_str(text)
                .map_err(|_| fatal(format!("the property {MAPPING} is damaged")))?,
            None => vec![],
        };
        Ok(Self {
            files,
            schema: Arc::new(meta.columns()?),
            meta: Arc::new(meta),
            mapping: Arc::new(mapping),
            live: Arc::default(),
        })
    }

    /// Different for every table, also for one that took the place of another.
    pub fn id(&self) -> &str {
        self.meta.table_uuid.as_deref().unwrap_or_default()
    }

    /// The columns as Elver has them.
    pub fn columns(&self) -> Result<Vec<Field>> {
        let field = |c: &Column| {
            let ty = types::from_iceberg(c, &self.meta).ok_or_else(|| {
                schema_error(format!(
                    "column {:?} is {}, which Elver has no type for; leave it out with another \
                     tool",
                    c.name, c.ty
                ))
            })?;
            Ok(Field::new(&c.name, ty, !c.required))
        };
        self.schema.columns.iter().map(field).collect()
    }

    /// The manifests of a snapshot.
    pub fn manifests(&self, snapshot: i64) -> Result<Vec<Manifest>> {
        let snapshot = self.meta.snapshot(snapshot).ok_or_else(|| fatal("no such snapshot"))?;
        let list = snapshot.manifest_list.as_ref().ok_or_else(|| {
            let why = "a snapshot has no list of manifests, as very old programs wrote it; write \
                       to the table once with another program";
            Error::config(why)
        })?;
        manifest::list(&self.files.read(list, None)?).map_err(|e| e.context(list))
    }

    /// The files that these manifests name, with their numbers.
    pub fn entries(&self, manifests: &[Manifest]) -> Result<Vec<(usize, Entry)>> {
        let schemas = self.meta.schemas()?;
        let all: Vec<_> = manifests.iter().enumerate().collect();
        let far = self.files.folder().is_far();
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        let read = each(&all, if far { threads * 8 } else { threads }, |(i, manifest)| {
            self.files.folder().cancel().check()?;
            if manifest.key.is_some() {
                return Err(Error::config("the table is encrypted, which Elver cannot read"));
            }
            let spec = self.meta.spec_of(manifest.spec);
            let spec = spec.ok_or_else(|| fatal("a manifest has an unknown partition spec"))?;
            let types = part_types(&self.meta, &schemas, &spec)?;
            let bytes = self.files.read(&manifest.path, None)?;
            let found = manifest::entries(&bytes, manifest, &types);
            let found = found.map_err(|e| e.context(&manifest.path))?;
            Ok::<_, Error>(found.into_iter().map(|entry| (*i, entry)).collect::<Vec<_>>())
        })?;
        Ok(read.into_iter().flatten().collect())
    }

    /// Everything that the present version consists of.
    pub fn live(&self) -> Result<&Live> {
        if let Some(live) = self.live.get() {
            return Ok(live);
        }
        let mut manifests = match self.meta.current()? {
            Some(snapshot) => self.manifests(snapshot.snapshot_id)?,
            None => vec![],
        };
        manifests.retain(Manifest::is_live);
        let (mut entries, mut deletes) = (vec![], vec![]);
        for (i, entry) in self.entries(&manifests)? {
            if entry.file.content != DATA {
                deletes.push(DeleteFile::new(entry.clone()));
            }
            entries.push((i, Arc::new(entry)));
        }
        let deletes = Deletes::new(deletes, &self.meta)?;
        Ok(self.live.get_or_init(|| Live { manifests, entries, deletes }))
    }

    /// The files with rows for which this is true.
    pub fn list(&self, wanted: impl Fn(&Entry) -> bool) -> Result<Vec<DataFile>> {
        let live = self.live()?;
        let data = live.entries.iter().map(|(_, e)| e);
        let data = data.filter(|e| e.file.content == DATA && wanted(e));
        Ok(data.map(|e| DataFile::new(e.clone(), live.deletes.of(e))).collect())
    }

    /// The lowest and the highest value of a column in each file. Null where nothing is known.
    pub fn bounds(&self, column: usize, entries: &[&Entry]) -> Result<Option<[ArrayRef; 2]>> {
        let column = &self.schema.columns[column];
        let Some(ty) = column.plain() else { return Ok(None) };
        let known = |bounds: &std::collections::BTreeMap<i32, Vec<u8>>| {
            Datum::from_bytes(ty, bounds.get(&column.id)?)
        };
        let low: Vec<_> = entries.iter().map(|e| known(&e.file.lower)).collect();
        let high: Vec<_> = entries.iter().map(|e| known(&e.file.upper)).collect();
        Ok(Some([Datum::array(ty, &low)?, Datum::array(ty, &high)?]))
    }

    /// Columns by their ids, also such as are gone. Missing ones are an error.
    pub fn by_ids(&self, ids: &[i32]) -> Result<Columns> {
        let schemas = self.meta.schemas()?;
        let find = |id: &i32| {
            let found = column(&self.meta, &schemas, *id).cloned();
            found.ok_or_else(|| fatal(format!("the table never had a column with the id {id}")))
        };
        ids.iter().map(find).collect::<Result<_>>().map(Columns)
    }

    /// Opens a Parquet file and looks at its end.
    pub fn open(&self, entry: &Entry) -> Result<Look> {
        let file = &entry.file;
        if file.format != "PARQUET" {
            let why = format!("{} is in {}, and Elver reads only Parquet", file.path, file.format);
            return Err(Error::config(why));
        }
        if file.key.is_some() {
            return Err(Error::config("the table is encrypted, which Elver cannot read"));
        }
        let (handle, size) = self.files.open(&file.path)?;
        let input = Input::look(handle.clone(), size);
        let meta = input.metadata(options).map_err(|e| e.context(&file.path))?;
        Ok(Look { handle, meta, deleted: Arc::default(), size, shown: file.path.clone() })
    }

    /// Calls `each` with rows of a part of a file, as [`read::Table::rows`] does.
    pub fn read(
        &self,
        (entry, look): (&Entry, &Look),
        columns: &Columns,
        part: Part,
        cancel: &Cancel,
        each: &mut dyn FnMut(RecordBatch, Vec<u64>) -> Result<()>,
    ) -> Result<()> {
        let named = |e: Error| e.context(&look.shown);
        let mapping = self.mapping_for(look).map_err(named)?;
        let fields = look.meta.schema().fields();
        let roots: Vec<_> = columns.0.iter().map(|c| child(fields, c.id, mapping)).collect();
        // A file holds a column as its values, or its partition does.
        let mut order: Vec<usize> = roots.iter().flatten().copied().collect();
        order.sort_unstable();
        order.dedup();
        let mask = ProjectionMask::roots(look.meta.parquet_schema(), order.iter().copied());
        let spec = self.meta.spec_of(entry.spec).unwrap_or_default();
        let constant = |column: &Column| {
            let of = |f: &crate::spec::PartField| {
                f.source_id == column.id && f.transform == Transform::Identity
            };
            entry.file.part.get(spec.fields.iter().position(of)?)?.clone()
        };
        let out = columns.0.iter().map(|c| {
            let field = c.arrow().ok_or_else(|| fatal("a column of an unknown type"))?;
            // Files may have nulls where the table forbids them, which is for the reader to say.
            Ok(field.with_nullable(true))
        });
        let out = Arc::new(ArrowSchema::new(out.collect::<Result<Vec<_>>>()?));
        look.rows(part, mask, cancel, |batch, numbers| {
            let rows = batch.num_rows();
            let one = |(i, column): (usize, &Column)| match roots[i] {
                Some(root) => {
                    let at = order.partition_point(|r| *r < root);
                    let names = mapping.and_then(|m| Mapped::find(m, fields[root].name()));
                    let names = names.map(|(_, fields)| fields);
                    adopt(batch.column(at), &fields[root], column, names)
                }
                None => match (constant(column), column.plain()) {
                    (Some(value), Some(ty)) => {
                        let one = Datum::array(ty, &[Some(value.widened(ty))])?;
                        let first = UInt32Array::from(vec![0; rows]);
                        elver_sdk::arrow::compute::take(&one, &first, None).map_err(fatal)
                    }
                    _ => absent(column, rows),
                },
            };
            let arrays = columns.0.iter().enumerate().map(one).collect::<Result<Vec<_>>>();
            let arrays = arrays.map_err(named)?;
            each(elver_lake::write::batch_of(out.clone(), arrays, rows)?, numbers)
        })
    }

    /// The names of columns, for a file that does not have their ids.
    fn mapping_for(&self, look: &Look) -> Result<Option<&[Mapped]>> {
        let fields = look.meta.schema().fields();
        if fields.is_empty() || fields.iter().any(|f| f.metadata().contains_key(ID)) {
            return Ok(None);
        }
        match &self.mapping[..] {
            [] => Err(Error::config(format!(
                "the file does not say which columns of the table it has, and the property \
                 {MAPPING} does not either"
            ))),
            mapping => Ok(Some(mapping)),
        }
    }
}

fn id_of(field: &ArrowField, mapping: Option<&[Mapped]>) -> Option<i32> {
    match mapping {
        Some(mapping) => Mapped::find(mapping, field.name()).map(|(id, _)| id),
        None => field.metadata().get(ID)?.parse().ok(),
    }
}

fn child(
    fields: &elver_sdk::arrow::datatypes::Fields,
    id: i32,
    mapping: Option<&[Mapped]>,
) -> Option<usize> {
    fields.iter().position(|f| id_of(f, mapping) == Some(id))
}

/// A column that a file does not have, as it was added later.
fn absent(column: &Column, rows: usize) -> Result<ArrayRef> {
    if column.defaults.read {
        let why = format!(
            "column {:?} has a default for older rows, which Elver does not know how to read; \
             write these files again with another program",
            column.name
        );
        return Err(Error::config(why));
    }
    let field = column.arrow().ok_or_else(|| fatal("a column of an unknown type"))?;
    Ok(new_null_array(field.data_type(), rows))
}

/// The values of a file as the table has them now: columns within others may have been added,
/// renamed or dropped since it was written, and types may have become wider.
fn adopt(
    array: &ArrayRef,
    field: &ArrowField,
    to: &Column,
    mapping: Option<&[Mapped]>,
) -> Result<ArrayRef> {
    let other = || {
        let why = format!("column {:?} is {} in the file", to.name, field.data_type());
        Error::new(ErrorClass::BadData, why)
    };
    let whole = || to.arrow().ok_or_else(|| fatal("a column of an unknown type"));
    let bad = |e: elver_sdk::arrow::error::ArrowError| {
        Error::new(ErrorClass::BadData, format!("column {:?}: {e}", to.name))
    };
    match &to.ty {
        Type::Struct(columns) => {
            let from = array.as_struct_opt().ok_or_else(other)?;
            let one = |column: &Column| {
                let Some(i) = child(from.fields(), column.id, mapping) else {
                    return absent(column, array.len());
                };
                let names = mapping.and_then(|m| Mapped::find(m, from.fields()[i].name()));
                adopt(from.column(i), &from.fields()[i], column, names.map(|(_, f)| f))
            };
            let arrays = columns.iter().map(one).collect::<Result<Vec<_>>>()?;
            let field = whole()?;
            let DataType::Struct(fields) = field.data_type() else { return Err(other()) };
            let nulls = from.nulls().cloned();
            Ok(match fields.is_empty() {
                true => Arc::new(StructArray::new_empty_fields(array.len(), nulls)),
                false => {
                    Arc::new(StructArray::try_new(fields.clone(), arrays, nulls).map_err(bad)?)
                }
            })
        }
        Type::List(element) => {
            let from = array.as_list_opt::<i32>().ok_or_else(other)?;
            let DataType::List(inner) = field.data_type() else { return Err(other()) };
            let names = mapping.and_then(|m| Mapped::find(m, "element")).map(|(_, f)| f);
            let values = adopt(from.values(), inner, element, names)?;
            let field = whole()?;
            let DataType::List(inner) = field.data_type() else { return Err(other()) };
            let nulls = from.nulls().cloned();
            let list = ListArray::try_new(inner.clone(), from.offsets().clone(), values, nulls);
            Ok(Arc::new(list.map_err(bad)?))
        }
        Type::Map(key, value) => {
            let from = array.as_map_opt().ok_or_else(other)?;
            let of = |i: usize, name: &str, to: &Column| {
                let names = mapping.and_then(|m| Mapped::find(m, name)).map(|(_, f)| f);
                adopt(from.entries().column(i), &from.entries().fields()[i], to, names)
            };
            let arrays = vec![of(0, "key", key)?, of(1, "value", value)?];
            let field = whole()?;
            let DataType::Map(inner, _) = field.data_type() else { return Err(other()) };
            let DataType::Struct(pair) = inner.data_type() else { return Err(other()) };
            let pairs = StructArray::try_new(pair.clone(), arrays, None).map_err(bad)?;
            let nulls = from.nulls().cloned();
            let map = MapArray::try_new(inner.clone(), from.offsets().clone(), pairs, nulls, false);
            Ok(Arc::new(map.map_err(bad)?))
        }
        Type::Plain(ty) => {
            let ty = ty.arrow();
            if *array.data_type() == ty {
                return Ok(array.clone());
            }
            let options = CastOptions { safe: false, ..CastOptions::default() };
            cast_with_options(array, &ty, &options).map_err(bad)
        }
        Type::Other(_) => Err(other()),
    }
}

impl DataFile {
    pub fn new(entry: Arc<Entry>, deletes: Vec<Arc<DeleteFile>>) -> Self {
        Self { entry, deletes, look: OnceLock::new() }
    }
}

impl read::Table for Table {
    type File = DataFile;
    type Columns = Columns;

    fn path<'a>(&self, file: &'a DataFile) -> &'a str {
        &file.entry.file.path
    }

    fn look<'a>(&self, file: &'a DataFile) -> Result<&'a Look> {
        if let Some(look) = file.look.get() {
            return Ok(look);
        }
        let mut look = self.open(&file.entry)?;
        let cancel = self.files.folder().cancel();
        look.deleted =
            Arc::new(crate::deletes::rows(self, &file.entry, &look, &file.deletes, cancel)?);
        Ok(file.look.get_or_init(|| look))
    }

    fn choose(&self, columns: &[usize], _raw: bool) -> Result<Columns> {
        Ok(Columns(columns.iter().map(|c| self.schema.columns[*c].clone()).collect()))
    }

    fn root(&self, look: &Look, columns: &Columns, i: usize) -> Option<usize> {
        let mapping = self.mapping_for(look).ok()?;
        child(look.meta.schema().fields(), columns.0[i].id, mapping)
    }

    fn rows(
        &self,
        file: &DataFile,
        columns: &Columns,
        part: Part,
        cancel: &Cancel,
        each: &mut dyn FnMut(RecordBatch, Vec<u64>) -> Result<()>,
    ) -> Result<()> {
        self.read((&file.entry, self.look(file)?), columns, part, cancel, each)
    }

    fn is_far(&self) -> bool {
        self.files.folder().is_far()
    }
}

/// Columns of the table as Arrow has them.
pub fn arrow(columns: &[Column]) -> Result<SchemaRef> {
    let one = |c: &Column| {
        c.arrow().ok_or_else(|| {
            schema_error(format!("column {:?} is {}, which Elver has no type for", c.name, c.ty))
        })
    };
    Ok(Arc::new(ArrowSchema::new(columns.iter().map(one).collect::<Result<Vec<_>>>()?)))
}

/// An error of reading a file as a whole.
pub fn read_error(input: &Input, e: impl std::fmt::Display) -> Error {
    input.failed().unwrap_or_else(|| Error::new(ErrorClass::BadData, e.to_string()))
}

/// Reads all rows of a file with an open end.
pub fn reader(
    look: &Look,
) -> Result<(Input, parquet::arrow::arrow_reader::ParquetRecordBatchReader)> {
    let input = Input::all(look.handle.clone(), look.size);
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::new_with_metadata(
        input.clone(),
        look.meta.clone(),
    );
    Ok((input, reader.build().map_err(broken)?))
}
