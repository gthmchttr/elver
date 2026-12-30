//! Delta tables as the tests read and write them, without any code of the connector or its library.

// Each test program uses its own part of this.
#![allow(dead_code)]

use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast, filter_record_batch};
use elver_sdk::arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{ColumnType, Error, Result, Schema};
use elver_sdk::reject::json_value;
use elver_testkit::conformance::{Change, Harness, Sandbox, Staged};
use elver_testkit::data::{from_batch, to_batch, Cell, Row, TableDef};
use elver_testkit::files::{put, Bucket};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

fn fatal(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

/// The actions of all versions, in order. Checkpoints are left out, as no version is ever missing.
pub fn log(table: &Path) -> Vec<Vec<Value>> {
    let read = |v: usize| fs::read_to_string(table.join(format!("_delta_log/{v:020}.json"))).ok();
    let lines = |t: String| t.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    (0..).map_while(|v| read(v).map(lines)).collect()
}

/// The table after all versions.
#[derive(Default)]
pub struct Now {
    pub files: BTreeMap<String, Value>,
    pub meta: Value,
    pub protocol: Value,
}

pub fn now(table: &Path) -> Now {
    let mut now = Now::default();
    for action in log(table).into_iter().flatten() {
        let (kind, action) = action.as_object().unwrap().iter().next().unwrap();
        let path = || action["path"].as_str().unwrap().to_string();
        match kind.as_str() {
            "add" => drop(now.files.insert(path(), action.clone())),
            // The same file with other deleted rows is added in the same version.
            "remove" => {
                let same = |old: &Value| old["deletionVector"] == action["deletionVector"];
                if now.files.get(&path()).is_some_and(same) {
                    now.files.remove(&path());
                }
            }
            "metaData" => now.meta = action.clone(),
            "protocol" => now.protocol = action.clone(),
            _ => {}
        }
    }
    now
}

pub fn unescape(text: &str) -> String {
    let (mut out, mut bytes) = (vec![], text.bytes());
    while let Some(b) = bytes.next() {
        if b != b'%' {
            out.push(b);
            continue;
        }
        let digits = [bytes.next().unwrap(), bytes.next().unwrap()];
        out.push(u8::from_str_radix(std::str::from_utf8(&digits).unwrap(), 16).unwrap());
    }
    String::from_utf8(out).unwrap()
}

/// The rows of a file that are gone.
pub fn deleted(table: &Path, vector: &Value) -> RoaringTreemap {
    if vector.is_null() {
        return RoaringTreemap::new();
    }
    assert_eq!(vector["storageType"], "u");
    const DIGITS: &[u8] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    let coded = vector["pathOrInlineDv"].as_str().unwrap();
    assert_eq!(coded.len(), 20, "a prefix is not expected");
    let digit = |b: &u8| DIGITS.iter().position(|d| d == b).unwrap() as u32;
    let block = |five: &[u8]| five.iter().fold(0u32, |sum, b| sum * 85 + digit(b)).to_be_bytes();
    let hex: String =
        coded.as_bytes().chunks(5).flat_map(block).map(|b| format!("{b:02x}")).collect();
    let id = [&hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]].join("-");
    let bytes = fs::read(table.join(format!("deletion_vector_{id}.bin"))).unwrap();
    let at = vector["offset"].as_u64().unwrap() as usize;
    let size = u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    assert_eq!(size as u64, vector["sizeInBytes"].as_u64().unwrap());
    let body = &bytes[at + 4..at + 4 + size];
    assert_eq!(u32::from_le_bytes(body[..4].try_into().unwrap()), 1_681_511_377);
    let out = RoaringTreemap::deserialize_from(&body[4..]).unwrap();
    assert_eq!(out.len(), vector["cardinality"].as_u64().unwrap());
    out
}

/// The columns, each with its name in the files.
pub fn columns(meta: &Value) -> Vec<(Value, String)> {
    let schema: Value = serde_json::from_str(meta["schemaString"].as_str().unwrap()).unwrap();
    let name = |f: &Value| {
        let physical = &f["metadata"]["delta.columnMapping.physicalName"];
        physical.as_str().unwrap_or(f["name"].as_str().unwrap()).to_string()
    };
    schema["fields"].as_array().unwrap().iter().map(|f| (f.clone(), name(f))).collect()
}

fn uuid(text: &str) -> Vec<u8> {
    let hex: String = text.chars().filter(|c| *c != '-').collect();
    (0..16).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap()).collect()
}

/// The values of a file as cells of the tests have them.
fn back(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    if let DataType::FixedSizeBinary(16) = to {
        let ids: Vec<_> = array.as_string::<i32>().iter().map(|v| v.map(uuid)).collect();
        let ids = FixedSizeBinaryArray::try_from_sparse_iter_with_size(ids.into_iter(), 16);
        return Ok(Arc::new(ids.map_err(fatal)?));
    }
    cast(array, to).map_err(fatal)
}

pub fn read(folder: &Path, table: &TableDef) -> Result<Vec<Row>> {
    let now = now(folder);
    let known = columns(&now.meta);
    let there: Vec<_> = known.iter().map(|(f, _)| f["name"].as_str().unwrap()).collect();
    let mut wanted: Vec<_> = table.schema.fields.iter().map(|f| f.name.as_str()).collect();
    let mut sorted = there.clone();
    sorted.sort_unstable();
    wanted.sort_unstable();
    if sorted != wanted {
        return Err(fatal(format!("the table has {sorted:?}, not {wanted:?}")));
    }
    let schema = to_arrow(&table.schema);
    let mut rows = vec![];
    for (path, add) in &now.files {
        let file = fs::File::open(folder.join(unescape(path)))?;
        let gone = deleted(folder, &add["deletionVector"]);
        let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).map_err(fatal)?;
        let total = reader.metadata().file_metadata().num_rows() as u64;
        assert_eq!(stats["numRecords"], total);
        assert_eq!(add["size"], fs::metadata(folder.join(unescape(path)))?.len());
        let mut first = 0;
        for batch in reader.build().map_err(fatal)? {
            let batch = batch.map_err(fatal)?;
            let n = batch.num_rows();
            let column = |f: &ArrowField| -> Result<ArrayRef> {
                let at = there.iter().position(|name| name == f.name()).unwrap();
                match (batch.column_by_name(&known[at].1), &add["partitionValues"][&known[at].1]) {
                    (Some(array), _) => back(array, f.data_type()),
                    (None, Value::String(value)) => {
                        let value: ArrayRef = Arc::new(StringArray::from(vec![value.as_str(); n]));
                        back(&value, f.data_type())
                    }
                    (None, _) => Ok(new_null_array(f.data_type(), n)),
                }
            };
            let columns = schema.fields().iter().map(|f| column(f)).collect::<Result<_>>()?;
            let options = RecordBatchOptions::new().with_row_count(Some(n));
            let batch = RecordBatch::try_new_with_options(schema.clone(), columns, &options);
            let keep = (first..first + n as u64).map(|i| Some(!gone.contains(i)));
            first += n as u64;
            let batch = filter_record_batch(&batch.map_err(fatal)?, &keep.collect());
            rows.extend(from_batch(&table.schema, &batch.map_err(fatal)?));
        }
    }
    Ok(rows)
}

fn delta_type(ty: &ColumnType) -> String {
    match ty {
        ColumnType::Bool => "boolean".into(),
        ColumnType::Int16 => "short".into(),
        ColumnType::Int32 => "integer".into(),
        ColumnType::Int64 => "long".into(),
        ColumnType::Float32 => "float".into(),
        ColumnType::Float64 => "double".into(),
        ColumnType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        ColumnType::Binary => "binary".into(),
        ColumnType::Date => "date".into(),
        ColumnType::Timestamp { utc: true } => "timestamp".into(),
        ColumnType::Timestamp { utc: false } => "timestamp_ntz".into(),
        _ => "string".into(),
    }
}

/// A table as another program writes it, one version for each call.
pub struct Maker {
    pub folder: PathBuf,
    pub table: TableDef,
    /// Of the next version.
    pub version: u64,
    files: Vec<(String, u64)>,
    pub rows: Vec<Row>,
    pub id: String,
    feed: bool,
}

impl Maker {
    pub fn new(folder: &Path, table: &TableDef, feed: bool) -> Result<Self> {
        let mut new = Self {
            folder: folder.into(),
            table: table.clone(),
            version: 0,
            files: vec![],
            rows: vec![],
            id: format!("id of {}", table.name),
            feed,
        };
        let actions = new.begin();
        new.commit(actions)?;
        Ok(new)
    }

    pub fn physical(&self, c: usize) -> String {
        format!("c{c}")
    }

    pub fn begin(&self) -> Vec<Value> {
        let field = |(i, f): (usize, &elver_sdk::protocol::Field)| {
            let mut metadata = json!({
                "delta.columnMapping.id": i + 1,
                "delta.columnMapping.physicalName": self.physical(i),
            });
            match f.ty {
                ColumnType::Json => metadata["elver.type"] = "json".into(),
                ColumnType::NumericText => metadata["elver.type"] = "numeric".into(),
                _ => {}
            }
            let ty = delta_type(&f.ty);
            json!({"name": f.name, "type": ty, "nullable": f.nullable, "metadata": metadata})
        };
        let fields: Vec<_> = self.table.schema.fields.iter().enumerate().map(field).collect();
        vec![
            json!({"protocol": {
                "minReaderVersion": 3, "minWriterVersion": 7,
                "readerFeatures": ["columnMapping", "timestampNtz", "deletionVectors"],
                "writerFeatures": ["columnMapping", "timestampNtz", "deletionVectors",
                                   "changeDataFeed", "invariants", "domainMetadata"],
            }}),
            json!({"metaData": {
                "id": self.id, "format": {"provider": "parquet", "options": {}},
                "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
                "partitionColumns": [], "createdTime": 0,
                "configuration": {
                    "delta.columnMapping.mode": "name",
                    "delta.columnMapping.maxColumnId": self.table.schema.fields.len().to_string(),
                    "delta.enableChangeDataFeed": self.feed.to_string(),
                },
            }}),
        ]
    }

    pub fn commit(&mut self, actions: Vec<Value>) -> Result<()> {
        let info = json!({"commitInfo": {"timestamp": self.version, "operation": "WRITE"}});
        let lines = [vec![info], actions].concat();
        let text: String = lines.iter().map(|a| format!("{a}\n")).collect();
        put(&self.folder.join(format!("_delta_log/{:020}.json", self.version)), text.as_bytes())?;
        self.version += 1;
        Ok(())
    }

    /// A Parquet file with these rows, and what happened to each.
    fn file(&self, name: &str, rows: &[Row], kinds: Option<Vec<&str>>) -> Result<u64> {
        let loose = self.table.schema.fields.iter().map(|f| {
            let mut f = f.clone();
            f.nullable = true;
            f
        });
        let batch = to_batch(&Schema { fields: loose.collect() }, rows)?;
        let text = |a: &ArrayRef| -> ArrayRef {
            let one = |i| (!a.is_null(i)).then(|| json_value(a, i).as_str().unwrap().to_string());
            Arc::new((0..a.len()).map(one).collect::<StringArray>())
        };
        let mut fields = vec![];
        let mut arrays: Vec<ArrayRef> = vec![];
        for (i, array) in batch.columns().iter().enumerate() {
            let array = match array.data_type() {
                DataType::FixedSizeBinary(_) | DataType::Time64(_) => text(array),
                _ => array.clone(),
            };
            fields.push(ArrowField::new(self.physical(i), array.data_type().clone(), true));
            arrays.push(array);
        }
        if let Some(kinds) = kinds {
            fields.push(ArrowField::new("_change_type", DataType::Utf8, false));
            arrays.push(Arc::new(StringArray::from(kinds)));
        }
        let schema = Arc::new(ArrowSchema::new(fields));
        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
        let batch = RecordBatch::try_new_with_options(schema.clone(), arrays, &options);
        let mut out = vec![];
        let mut writer = ArrowWriter::try_new(&mut out, schema, None).map_err(fatal)?;
        writer.write(&batch.map_err(fatal)?).map_err(fatal)?;
        writer.close().map_err(fatal)?;
        put(&self.folder.join(name), &out)?;
        Ok(out.len() as u64)
    }

    fn add(&mut self, rows: &[Row]) -> Result<Value> {
        let name = format!("part-{}-{}.parquet", self.version, self.files.len());
        let size = self.file(&name, rows, None)?;
        self.files.push((name.clone(), size));
        Ok(json!({"add": {
            "path": name, "partitionValues": {}, "size": size, "modificationTime": 0,
            "dataChange": true, "stats": json!({"numRecords": rows.len()}).to_string(),
        }}))
    }

    pub fn append(&mut self, rows: &[Row]) -> Result<()> {
        let add = self.add(rows)?;
        self.rows.extend_from_slice(rows);
        self.commit(vec![add])
    }

    /// Writes all rows again in one file.
    fn rewrite(&mut self, rows: Vec<Row>, change: bool) -> Result<Vec<Value>> {
        let gone = std::mem::take(&mut self.files).into_iter().map(|(path, _)| {
            json!({"remove": {"path": path, "deletionTimestamp": 0, "dataChange": change}})
        });
        let mut out: Vec<_> = gone.collect();
        let mut add = self.add(&rows)?;
        add["add"]["dataChange"] = change.into();
        out.push(add);
        self.rows = rows;
        Ok(out)
    }

    pub fn compact(&mut self) -> Result<()> {
        let actions = self.rewrite(self.rows.clone(), false)?;
        self.commit(actions)
    }

    pub fn change(&mut self, change: &Change) -> Result<()> {
        let (gone, new) = change.parts();
        let Some(gone) = gone else {
            return self.append(std::slice::from_ref(new.expect("one of them")));
        };
        let key = self.table.key_of(gone);
        let (old, mut rows): (Vec<_>, Vec<_>) =
            self.rows.clone().into_iter().partition(|r| self.table.key_of(r) == key);
        rows.extend(new.cloned());
        let (before, after) = match new {
            Some(_) => ("update_preimage", "update_postimage"),
            None => ("delete", ""),
        };
        let kinds = [vec![before; old.len()], vec![after; new.iter().count()]].concat();
        let changed = [old, new.cloned().into_iter().collect()].concat();
        let mut actions = self.rewrite(rows, true)?;
        if self.feed {
            let name = format!("_change_data/cdc-{}.parquet", self.version);
            let size = self.file(&name, &changed, Some(kinds))?;
            let cdc =
                json!({"path": name, "partitionValues": {}, "size": size, "dataChange": false});
            actions.push(json!({"cdc": cdc}));
        }
        self.commit(actions)
    }
}

pub struct Delta {
    pub feed: bool,
    pub bucket: Option<Arc<dyn Bucket>>,
}

impl Harness for Delta {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-delta"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Tables {
            feed: self.feed,
            bucket: self.bucket.clone().map(|b| (b, dir.to_string_lossy().replace(['/', '.'], ""))),
            dir: dir.into(),
            makers: Mutex::default(),
        }))
    }
    fn reads_as(&self, ty: &ColumnType, value: &Cell) -> (ColumnType, Cell) {
        if !matches!(ty, ColumnType::Uuid | ColumnType::Time) {
            return (ty.clone(), value.clone());
        }
        let schema =
            Schema { fields: vec![elver_sdk::protocol::Field::new("v", ty.clone(), true)] };
        let batch = to_batch(&schema, &[vec![value.clone()]]).unwrap();
        let text = json_value(batch.column(0), 0);
        (ColumnType::Text, text.as_str().map_or(Cell::Null, Cell::text))
    }
    fn widens(&self) -> bool {
        false
    }
}

struct Tables {
    feed: bool,
    bucket: Option<(Arc<dyn Bucket>, String)>,
    dir: PathBuf,
    makers: Mutex<HashMap<String, Maker>>,
}

impl Tables {
    fn place(&self, folder: &str) -> Value {
        match &self.bucket {
            None => json!({"path": self.dir.join(folder)}),
            Some((bucket, own)) => json!({
                "path": format!("{}/{own}/{folder}", bucket.url()), "storage": bucket.storage(),
            }),
        }
    }

    /// Changes a table here, and copies what is new to the store, the log last.
    fn with(&self, name: &str, change: impl FnOnce(&mut Maker) -> Result<()>) -> Result<()> {
        let mut makers = self.makers.lock().unwrap();
        let maker = makers.get_mut(name).expect("it was seeded");
        let before = if self.bucket.is_some() { all(&maker.folder) } else { vec![] };
        change(maker)?;
        if let Some((bucket, own)) = &self.bucket {
            let mut new = all(&maker.folder);
            new.retain(|f| !before.contains(f));
            new.sort_by_key(|f| (f.to_string_lossy().contains("_delta_log"), f.clone()));
            for file in new {
                let inside = file.strip_prefix(&self.dir).unwrap().display();
                bucket.put(&format!("{own}/{inside}"), &fs::read(&file)?)?;
            }
        }
        Ok(())
    }
}

fn all(folder: &Path) -> Vec<PathBuf> {
    let Ok(found) = fs::read_dir(folder) else { return vec![] };
    let each = |p: PathBuf| if p.is_dir() { all(&p) } else { vec![p] };
    found.flat_map(|e| each(e.unwrap().path())).collect()
}

impl Sandbox for Tables {
    fn source_settings(&self) -> Value {
        let mut settings = self.place("in");
        let makers = self.makers.lock().unwrap();
        let keys = makers.iter().map(|(name, m)| (name.clone(), json!(m.table.key)));
        settings["key"] = keys.collect::<Map<_, _>>().into();
        settings
    }
    fn sink_settings(&self) -> Value {
        self.place("out")
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let folder = self.dir.join("in").join(&table.name);
        let maker = Maker {
            folder,
            table: table.clone(),
            version: 0,
            files: vec![],
            rows: vec![],
            id: format!("id of {}", table.name),
            feed: self.feed && !table.key.is_empty(),
        };
        self.makers.lock().unwrap().insert(table.name.clone(), maker);
        self.with(&table.name, |maker| {
            let actions = maker.begin();
            maker.commit(actions)?;
            // Two files, so that every read has several.
            let (first, second) = rows.split_at(rows.len() / 3);
            maker.append(first)?;
            maker.append(second)
        })
    }
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        self.with(&table.name, |maker| changes.iter().try_for_each(|c| maker.change(c)))
    }
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let folder = self.dir.join("out").join(&table.name);
        if let Some((bucket, own)) = &self.bucket {
            // The log first, as the files it names are there before it.
            for part in ["_delta_log", ""] {
                let from = format!("{own}/out/{}/{part}", table.name);
                for name in bucket.list(&from)?.keys() {
                    let to = folder.join(&name[format!("{own}/out/{}/", table.name).len()..]);
                    let late = part.is_empty() && name.contains("/_delta_log/");
                    if late || to.exists() {
                        continue;
                    }
                    if let Some(content) = bucket.get(name)? {
                        put(&to, &content)?;
                    }
                }
            }
        }
        if !folder.join("_delta_log/00000000000000000000.json").exists() {
            return Ok(None);
        }
        read(&folder, table).map(Some)
    }
    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        // A file has types, so a value can only be wrong in a way they do not say.
        let nulls = vec![Cell::Null; table.schema.fields.len()];
        self.with(&table.name, |maker| maker.append(&[nulls]))?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        let makers = self.makers.lock().unwrap();
        let maker = &makers[&table.name];
        let inside = |v| format!("_delta_log/{v:020}.json");
        // The table begins again, with another one of the same name.
        for version in 0..maker.version {
            let path = maker.folder.join(inside(version));
            let text = fs::read_to_string(&path)?.replace(&maker.id, "another");
            put(&path, text.as_bytes())?;
            if let Some((bucket, own)) = &self.bucket {
                bucket.put(
                    &format!("{own}/in/{}/{}", table.name, inside(version)),
                    text.as_bytes(),
                )?;
            }
        }
        Ok(Staged::Done)
    }
}
