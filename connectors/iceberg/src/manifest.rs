//! Manifests, which name the files of a table, and the lists of them. All are Avro files.

use crate::spec::{Plain, Spec};
use crate::values::Datum;
use apache_avro::types::Value as Avro;
use apache_avro::Reader;
use elver_lake::fatal;
use elver_sdk::{Error, Result};
use flate2::write::DeflateEncoder;
use flate2::Compression;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::Write;

pub const DATA: i32 = 0;
pub const POSITIONS: i32 = 1;
pub const EQUALITY: i32 = 2;

const EXISTING: i32 = 0;
pub const ADDED: i32 = 1;
const DELETED: i32 = 2;

/// Of one block in a file. A reader needs each as a whole.
const BLOCK: usize = 64 << 10;

/// Which partition a file belongs to, by the fields of its spec.
pub type Part = Vec<Option<Datum>>;

/// A file with rows, or with what was deleted from others.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct File {
    pub content: i32,
    pub path: String,
    pub format: String,
    pub part: Part,
    pub rows: i64,
    pub size: i64,
    pub sizes: BTreeMap<i32, i64>,
    pub values: BTreeMap<i32, i64>,
    pub nulls: BTreeMap<i32, i64>,
    pub nans: BTreeMap<i32, i64>,
    pub lower: BTreeMap<i32, Vec<u8>>,
    pub upper: BTreeMap<i32, Vec<u8>>,
    pub key: Option<Vec<u8>>,
    pub splits: Vec<i64>,
    /// The columns that say which rows are deleted.
    pub equal: Vec<i32>,
    pub order: Option<i32>,
    pub first_row: Option<i64>,
    /// The only file that deletes are about.
    pub about: Option<String>,
    /// Where a deletion vector is in its file, and how long.
    pub blob: Option<(i64, i64)>,
}

/// A file in a manifest, and since when it is there.
#[derive(Debug, Clone)]
pub struct Entry {
    pub status: i32,
    pub snapshot: Option<i64>,
    pub sequence: i64,
    pub file_sequence: i64,
    pub spec: i32,
    pub file: File,
}

/// What a list says about the values of a field in one manifest.
#[derive(Debug, Clone, Default)]
pub struct Summary {
    null: bool,
    nan: Option<bool>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Default)]
pub struct Manifest {
    pub path: String,
    pub length: i64,
    pub spec: i32,
    /// About deletes, not rows.
    pub deletes: bool,
    pub sequence: i64,
    pub least: i64,
    pub snapshot: i64,
    /// Files that were added, that stay, and that are gone.
    pub files: [i32; 3],
    pub rows: [i64; 3],
    pub parts: Option<Vec<Summary>>,
    pub key: Option<Vec<u8>>,
    pub first_row: Option<i64>,
}

impl Manifest {
    pub fn is_live(&self) -> bool {
        self.files[0] + self.files[1] > 0
    }
}

/// A record that is being taken apart.
struct Record(Vec<(String, Avro)>);

fn missing(name: &str) -> Error {
    fatal(format!("a manifest has no {name}"))
}

impl Record {
    fn new(value: Avro) -> Result<Self> {
        match value {
            Avro::Record(fields) => Ok(Self(fields)),
            _ => Err(fatal("a manifest has something else than records")),
        }
    }

    /// `None` if it is null or not there.
    fn take(&mut self, names: &[&str]) -> Option<Avro> {
        let found = self.0.iter_mut().find(|(n, _)| names.contains(&n.as_str()))?;
        let value = std::mem::replace(&mut found.1, Avro::Null);
        let value = if let Avro::Union(_, value) = value { *value } else { value };
        (value != Avro::Null).then_some(value)
    }

    fn long(&mut self, names: &[&str]) -> Option<i64> {
        match self.take(names)? {
            Avro::Int(v) => Some(v.into()),
            Avro::Long(v) => Some(v),
            _ => None,
        }
    }

    fn int(&mut self, name: &str) -> Option<i32> {
        self.long(&[name])?.try_into().ok()
    }

    fn text(&mut self, name: &str) -> Result<String> {
        match self.take(&[name]) {
            Some(Avro::String(text)) => Ok(text),
            _ => Err(missing(name)),
        }
    }

    fn bytes(&mut self, name: &str) -> Option<Vec<u8>> {
        bytes(self.take(&[name])?)
    }

    fn list(&mut self, name: &str) -> Vec<Avro> {
        match self.take(&[name]) {
            Some(Avro::Array(all)) => all,
            _ => vec![],
        }
    }

    /// Values by the id of their column.
    fn map<T>(&mut self, name: &str, value: impl Fn(Avro) -> Option<T>) -> BTreeMap<i32, T> {
        let one = |pair: Avro| {
            let mut pair = Self::new(pair).ok()?;
            Some((pair.int("key")?, value(pair.take(&["value"])?)?))
        };
        self.list(name).into_iter().filter_map(one).collect()
    }
}

fn bytes(value: Avro) -> Option<Vec<u8>> {
    match value {
        Avro::Bytes(v) | Avro::Fixed(_, v) => Some(v),
        _ => None,
    }
}

fn long(value: Avro) -> Option<i64> {
    match value {
        Avro::Int(v) => Some(v.into()),
        Avro::Long(v) => Some(v),
        _ => None,
    }
}

fn datum(value: Avro, ty: Plain) -> Result<Option<Datum>> {
    Ok(Some(
        match value {
            Avro::Null => return Ok(None),
            Avro::Union(_, value) => return datum(*value, ty),
            Avro::Boolean(v) => Datum::Bool(v),
            Avro::Int(v) | Avro::Date(v) => Datum::Int(v),
            Avro::Long(v)
            | Avro::TimeMicros(v)
            | Avro::TimestampMicros(v)
            | Avro::TimestampNanos(v)
            | Avro::LocalTimestampMicros(v)
            | Avro::LocalTimestampNanos(v) => Datum::Long(v),
            Avro::Float(v) => Datum::Float(v.to_bits()),
            Avro::Double(v) => Datum::Double(v.to_bits()),
            Avro::String(v) => Datum::Text(v),
            Avro::Bytes(v) | Avro::Fixed(_, v) => Datum::Bytes(v),
            Avro::Uuid(v) => Datum::Bytes(v.as_bytes().to_vec()),
            Avro::Decimal(v) => Datum::Bytes(Vec::<u8>::try_from(v).map_err(fatal)?),
            other => return Err(fatal(format!("a partition has the value {other:?}"))),
        }
        .widened(ty),
    ))
}

fn records(bytes: &[u8]) -> Result<Vec<Record>> {
    let reader = Reader::new(bytes).map_err(fatal)?;
    reader.map(|value| Record::new(value.map_err(fatal)?)).collect()
}

/// The manifests that a list names.
pub fn list(bytes: &[u8]) -> Result<Vec<Manifest>> {
    let one = |mut r: Record| {
        let mut count = |names: [&str; 2]| r.long(&names).ok_or_else(|| missing(names[0]));
        // Whoever makes a list from this one has to say how many there are.
        let files = [
            count(["added_files_count", "added_data_files_count"])? as i32,
            count(["existing_files_count", "existing_data_files_count"])? as i32,
            count(["deleted_files_count", "deleted_data_files_count"])? as i32,
        ];
        let mut rows = |name| r.long(&[name]).ok_or_else(|| missing(name));
        let rows =
            [rows("added_rows_count")?, rows("existing_rows_count")?, rows("deleted_rows_count")?];
        let parts = match r.take(&["partitions"]) {
            Some(Avro::Array(all)) => Some(all.into_iter().map(summary).collect::<Result<_>>()?),
            _ => None,
        };
        Ok(Manifest {
            path: r.text("manifest_path")?,
            length: r.long(&["manifest_length"]).ok_or_else(|| missing("length"))?,
            spec: r.int("partition_spec_id").unwrap_or(0),
            deletes: r.int("content") == Some(1),
            sequence: r.long(&["sequence_number"]).unwrap_or(0),
            least: r.long(&["min_sequence_number"]).unwrap_or(0),
            snapshot: r.long(&["added_snapshot_id"]).ok_or_else(|| missing("snapshot"))?,
            files,
            rows,
            parts,
            key: r.bytes("key_metadata"),
            first_row: r.long(&["first_row_id"]),
        })
    };
    records(bytes)?.into_iter().map(one).collect()
}

fn summary(value: Avro) -> Result<Summary> {
    let mut r = Record::new(value)?;
    let flag = |v: Option<Avro>| match v {
        Some(Avro::Boolean(v)) => Some(v),
        _ => None,
    };
    Ok(Summary {
        null: flag(r.take(&["contains_null"])).unwrap_or(true),
        nan: flag(r.take(&["contains_nan"])),
        lower: r.bytes("lower_bound"),
        upper: r.bytes("upper_bound"),
    })
}

/// The files that a manifest names, without those that are gone. `types` are those of its spec.
pub fn entries(bytes: &[u8], of: &Manifest, types: &[Plain]) -> Result<Vec<Entry>> {
    let one = |mut r: Record| {
        let status = r.int("status").ok_or_else(|| missing("status"))?;
        let mut f = Record::new(r.take(&["data_file"]).ok_or_else(|| missing("data_file"))?)?;
        let part = match f.take(&["partition"]) {
            Some(value) => Record::new(value)?.0,
            None => vec![],
        };
        if part.len() != types.len() {
            return Err(fatal("the partition of a file does not fit its spec"));
        }
        let part = part.into_iter().zip(types).map(|((_, value), ty)| datum(value, *ty));
        let part = part.collect::<Result<_>>()?;
        let blob = (f.long(&["content_offset"]), f.long(&["content_size_in_bytes"]));
        let int = |v| long(v)?.try_into().ok();
        let file = File {
            content: f.int("content").unwrap_or(DATA),
            path: f.text("file_path")?,
            format: f.text("file_format")?.to_ascii_uppercase(),
            part,
            rows: f.long(&["record_count"]).ok_or_else(|| missing("record_count"))?,
            size: f.long(&["file_size_in_bytes"]).ok_or_else(|| missing("file size"))?,
            sizes: f.map("column_sizes", long),
            values: f.map("value_counts", long),
            nulls: f.map("null_value_counts", long),
            nans: f.map("nan_value_counts", long),
            lower: f.map("lower_bounds", self::bytes),
            upper: f.map("upper_bounds", self::bytes),
            key: f.bytes("key_metadata"),
            splits: f.list("split_offsets").into_iter().filter_map(long).collect(),
            equal: f.list("equality_ids").into_iter().filter_map(int).collect(),
            order: f.int("sort_order_id"),
            first_row: f.long(&["first_row_id"]),
            about: f.text("referenced_data_file").ok(),
            blob: blob.0.zip(blob.1),
        };
        // What is new has it from the manifest, as nobody knew it yet.
        let new = |known: Option<i64>| match known {
            Some(known) => Ok(known),
            None if status == ADDED || of.sequence == 0 => Ok(of.sequence),
            None => Err(missing("sequence number for a file")),
        };
        Ok(Entry {
            status,
            snapshot: r.long(&["snapshot_id"]).or(Some(of.snapshot)),
            sequence: new(r.long(&["sequence_number"]))?,
            file_sequence: new(r.long(&["file_sequence_number"]))?,
            spec: of.spec,
            file,
        })
    };
    let all = records(bytes)?.into_iter().map(one);
    all.filter(|e| !matches!(e, Ok(e) if e.status == DELETED)).collect()
}

/// Writes values as Avro has them. What may be null is a union with null as the first.
#[derive(Default)]
struct Out(Vec<u8>);

impl Out {
    fn long(&mut self, value: i64) {
        let mut v = ((value << 1) ^ (value >> 63)) as u64;
        while v >= 0x80 {
            self.0.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }

    fn bytes(&mut self, value: &[u8]) {
        self.long(value.len() as i64);
        self.0.extend_from_slice(value);
    }

    fn maybe<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) {
        self.long(value.is_some().into());
        if let Some(value) = value {
            write(self, value);
        }
    }

    fn list<T>(&mut self, all: impl ExactSizeIterator<Item = T>, write: impl Fn(&mut Self, T)) {
        if all.len() > 0 {
            self.long(all.len() as i64);
            all.for_each(|one| write(self, one));
        }
        self.long(0);
    }

    fn some<T>(&mut self, all: impl ExactSizeIterator<Item = T>, write: impl Fn(&mut Self, T)) {
        self.maybe((all.len() > 0).then_some(all), |out, all| out.list(all, write));
    }

    fn map<T>(&mut self, all: &BTreeMap<i32, T>, write: impl Fn(&mut Self, &T)) {
        self.some(all.iter(), |out, (id, value)| {
            out.long((*id).into());
            write(out, value);
        });
    }

    fn datum(&mut self, value: &Datum, ty: Plain) {
        match value {
            Datum::Bool(v) => self.0.push((*v).into()),
            Datum::Int(v) => self.long((*v).into()),
            Datum::Long(v) => self.long(*v),
            Datum::Float(v) => self.0.extend(v.to_le_bytes()),
            Datum::Double(v) => self.0.extend(v.to_le_bytes()),
            Datum::Decimal(v) => {
                let Plain::Decimal(precision, _) = ty else { return };
                self.0.extend(&v.to_be_bytes()[16 - digits(precision)..]);
            }
            Datum::Text(v) => self.bytes(v.as_bytes()),
            Datum::Bytes(v) if ty == Plain::Binary => self.bytes(v),
            Datum::Bytes(v) => self.0.extend(v),
        }
    }
}

/// The bytes that hold every number of so many digits.
fn digits(precision: u8) -> usize {
    let most = 10i128.pow(precision.min(38).into()) - 1;
    (1..16).find(|n| most < 1i128 << (8 * n - 1)).unwrap_or(16)
}

/// An Avro file with these records.
fn file(schema: &Value, metadata: &[(&str, String)], records: Vec<Vec<u8>>) -> Result<Vec<u8>> {
    let mut out = Out(b"Obj\x01".to_vec());
    let schema = ("avro.schema", schema.to_string());
    let codec = ("avro.codec", "deflate".to_string());
    let all: Vec<_> = [schema, codec].iter().chain(metadata).cloned().collect();
    out.list(all.iter(), |out, (name, value)| {
        out.bytes(name.as_bytes());
        out.bytes(value.as_bytes());
    });
    let sync = *uuid::Uuid::new_v4().as_bytes();
    out.0.extend(sync);
    let mut records = records.into_iter().peekable();
    while records.peek().is_some() {
        let (mut block, mut count) = (vec![], 0);
        while let Some(record) = records.next_if(|_| block.len() < BLOCK) {
            block.extend(record);
            count += 1;
        }
        let mut packed = DeflateEncoder::new(vec![], Compression::default());
        packed.write_all(&block)?;
        out.long(count);
        out.bytes(&packed.finish()?);
        out.0.extend(sync);
    }
    Ok(out.0)
}

fn field(name: &str, id: i32, ty: Value) -> Value {
    json!({"name": name, "type": ty, "field-id": id})
}

fn maybe(name: &str, id: i32, ty: Value) -> Value {
    json!({"name": name, "type": ["null", ty], "default": null, "field-id": id})
}

/// A map from the id of a column.
fn by_id(name: &str, id: i32, key: i32, value: &str) -> Value {
    let record = json!({"type": "record", "name": format!("k{key}_v{}", key + 1),
        "fields": [field("key", key, "int".into()), field("value", key + 1, value.into())]});
    maybe(name, id, json!({"type": "array", "logicalType": "map", "items": record}))
}

fn of_ids(name: &str, id: i32, element: i32, ty: &str) -> Value {
    maybe(name, id, json!({"type": "array", "items": ty, "element-id": element}))
}

/// A name as Avro allows it.
fn safe(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        match c {
            '0'..='9' if i == 0 => out.extend(['_', c]),
            '_' | 'a'..='z' | 'A'..='Z' | '0'..='9' => out.push(c),
            _ => out.push_str(&format!("_x{:X}", u32::from(c))),
        }
    }
    out
}

fn part_type(ty: Plain, id: i32) -> Value {
    let timed =
        |name: &str, utc| json!({"type": "long", "logicalType": name, "adjust-to-utc": utc});
    match ty {
        Plain::Bool => "boolean".into(),
        Plain::Int => "int".into(),
        Plain::Long => "long".into(),
        Plain::Float => "float".into(),
        Plain::Double => "double".into(),
        Plain::Text => "string".into(),
        Plain::Binary => "bytes".into(),
        Plain::Date => json!({"type": "int", "logicalType": "date"}),
        Plain::Time => json!({"type": "long", "logicalType": "time-micros"}),
        Plain::Timestamp { utc, nanos: false } => timed("timestamp-micros", utc),
        Plain::Timestamp { utc, nanos: true } => timed("timestamp-nanos", utc),
        Plain::Uuid => json!({"type": "fixed", "name": format!("uuid_{id}"), "size": 16,
                              "logicalType": "uuid"}),
        Plain::Fixed(n) => json!({"type": "fixed", "name": format!("fixed_{id}"), "size": n}),
        Plain::Decimal(p, s) => json!({"type": "fixed", "name": format!("decimal_{id}"),
            "size": digits(p), "logicalType": "decimal", "precision": p, "scale": s}),
    }
}

/// What the manifests of a commit have in common.
pub struct Writer<'a> {
    /// Of the table.
    pub version: u8,
    pub snapshot: i64,
    pub parent: Option<i64>,
    pub sequence: i64,
    pub schema: &'a Value,
}

/// Files for one manifest: new ones, those that stay, and those that are gone.
#[derive(Default)]
pub struct Files {
    pub added: Vec<File>,
    pub stay: Vec<Entry>,
    pub gone: Vec<Entry>,
}

impl Writer<'_> {
    fn schema(&self, spec: &Spec, types: &[Plain]) -> Value {
        let part = spec
            .fields
            .iter()
            .zip(types)
            .map(|(f, ty)| maybe(&safe(&f.name), f.field_id, part_type(*ty, f.field_id)));
        let part = json!({"type": "record", "name": "r102", "fields": part.collect::<Vec<_>>()});
        let mut data = vec![
            field("content", 134, "int".into()),
            field("file_path", 100, "string".into()),
            field("file_format", 101, "string".into()),
            field("partition", 102, part),
            field("record_count", 103, "long".into()),
            field("file_size_in_bytes", 104, "long".into()),
            by_id("column_sizes", 108, 117, "long"),
            by_id("value_counts", 109, 119, "long"),
            by_id("null_value_counts", 110, 121, "long"),
            by_id("nan_value_counts", 137, 138, "long"),
            by_id("lower_bounds", 125, 126, "bytes"),
            by_id("upper_bounds", 128, 129, "bytes"),
            maybe("key_metadata", 131, "bytes".into()),
            of_ids("split_offsets", 132, 133, "long"),
            of_ids("equality_ids", 135, 136, "int"),
            maybe("sort_order_id", 140, "int".into()),
        ];
        if self.version >= 3 {
            data.push(maybe("first_row_id", 142, "long".into()));
        }
        data.push(maybe("referenced_data_file", 143, "string".into()));
        if self.version >= 3 {
            data.push(maybe("content_offset", 144, "long".into()));
            data.push(maybe("content_size_in_bytes", 145, "long".into()));
        }
        json!({"type": "record", "name": "manifest_entry", "fields": [
            field("status", 0, "int".into()),
            maybe("snapshot_id", 1, "long".into()),
            maybe("sequence_number", 3, "long".into()),
            maybe("file_sequence_number", 4, "long".into()),
            field("data_file", 2, json!({"type": "record", "name": "r2", "fields": data})),
        ]})
    }

    /// `known`: since when the file is there, if that is before this commit.
    fn entry(&self, status: i32, file: &File, types: &[Plain], known: Option<&Entry>) -> Vec<u8> {
        let mut out = Out::default();
        out.long(status.into());
        let snapshot =
            known.filter(|_| status == EXISTING).map_or(Some(self.snapshot), |e| e.snapshot);
        out.maybe(snapshot, Out::long);
        out.maybe(known.map(|e| e.sequence), Out::long);
        out.maybe(known.map(|e| e.file_sequence), Out::long);
        out.long(file.content.into());
        out.bytes(file.path.as_bytes());
        out.bytes(file.format.as_bytes());
        for (value, ty) in file.part.iter().zip(types) {
            out.maybe(value.as_ref(), |out, value| out.datum(value, *ty));
        }
        out.long(file.rows);
        out.long(file.size);
        for map in [&file.sizes, &file.values, &file.nulls, &file.nans] {
            out.map(map, |out, v| out.long(*v));
        }
        for map in [&file.lower, &file.upper] {
            out.map(map, |out, v| out.bytes(v));
        }
        out.maybe(file.key.as_ref(), |out, v| out.bytes(v));
        out.some(file.splits.iter(), |out, v| out.long(*v));
        out.some(file.equal.iter(), |out, v| out.long((*v).into()));
        out.maybe(file.order, |out, v| out.long(v.into()));
        if self.version >= 3 {
            out.maybe(file.first_row, Out::long);
        }
        out.maybe(file.about.as_ref(), |out, v| out.bytes(v.as_bytes()));
        if self.version >= 3 {
            out.maybe(file.blob.map(|b| b.0), Out::long);
            out.maybe(file.blob.map(|b| b.1), Out::long);
        }
        out.0
    }

    /// The bytes of a manifest, and what a list says about it, but for its path. `types` are those
    /// of the fields of `spec`.
    pub fn manifest(
        &self,
        (spec, types): (&Spec, &[Plain]),
        deletes: bool,
        files: &Files,
    ) -> Result<(Vec<u8>, Manifest)> {
        let added = files.added.iter().map(|f| self.entry(ADDED, f, types, None));
        let stay = files.stay.iter().map(|e| self.entry(EXISTING, &e.file, types, Some(e)));
        let gone = files.gone.iter().map(|e| self.entry(DELETED, &e.file, types, Some(e)));
        let records: Vec<_> = added.chain(stay).chain(gone).collect();
        let metadata = [
            ("schema", self.schema.to_string()),
            ("schema-id", self.schema["schema-id"].as_i64().unwrap_or(0).to_string()),
            ("partition-spec", json!(spec.fields).to_string()),
            ("partition-spec-id", spec.spec_id.to_string()),
            ("format-version", self.version.to_string()),
            ("content", if deletes { "deletes" } else { "data" }.into()),
        ];
        let bytes = file(&self.schema(spec, types), &metadata, records)?;
        let all = |entries: &[Entry]| entries.iter().map(|e| e.file.rows).sum();
        let every = files.stay.iter().chain(&files.gone).map(|e| &e.file.part);
        let every: Vec<_> = files.added.iter().map(|f| &f.part).chain(every).collect();
        let parts = (0..types.len()).map(|i| Summary::new(every.iter().map(|p| &p[i])));
        let manifest = Manifest {
            path: String::new(),
            length: bytes.len() as i64,
            spec: spec.spec_id,
            deletes,
            sequence: self.sequence,
            least: files.stay.iter().map(|e| e.sequence).min().unwrap_or(self.sequence),
            snapshot: self.snapshot,
            files: [&files.added.len(), &files.stay.len(), &files.gone.len()].map(|n| *n as i32),
            rows: [files.added.iter().map(|f| f.rows).sum(), all(&files.stay), all(&files.gone)],
            parts: Some(parts.collect()),
            key: None,
            first_row: None,
        };
        Ok((bytes, manifest))
    }

    pub fn list(&self, manifests: &[Manifest]) -> Result<Vec<u8>> {
        let summary = json!({"type": "record", "name": "r508", "fields": [
            field("contains_null", 509, "boolean".into()),
            maybe("contains_nan", 518, "boolean".into()),
            maybe("lower_bound", 510, "bytes".into()),
            maybe("upper_bound", 511, "bytes".into()),
        ]});
        let mut fields = vec![
            field("manifest_path", 500, "string".into()),
            field("manifest_length", 501, "long".into()),
            field("partition_spec_id", 502, "int".into()),
            field("content", 517, "int".into()),
            field("sequence_number", 515, "long".into()),
            field("min_sequence_number", 516, "long".into()),
            field("added_snapshot_id", 503, "long".into()),
            field("added_files_count", 504, "int".into()),
            field("existing_files_count", 505, "int".into()),
            field("deleted_files_count", 506, "int".into()),
            field("added_rows_count", 512, "long".into()),
            field("existing_rows_count", 513, "long".into()),
            field("deleted_rows_count", 514, "long".into()),
            maybe("partitions", 507, json!({"type": "array", "items": summary, "element-id": 508})),
            maybe("key_metadata", 519, "bytes".into()),
        ];
        if self.version >= 3 {
            fields.push(maybe("first_row_id", 520, "long".into()));
        }
        let one = |m: &Manifest| {
            let mut out = Out::default();
            out.bytes(m.path.as_bytes());
            out.long(m.length);
            out.long(m.spec.into());
            out.long(m.deletes.into());
            [m.sequence, m.least, m.snapshot].into_iter().for_each(|v| out.long(v));
            m.files.iter().for_each(|v| out.long((*v).into()));
            m.rows.iter().for_each(|v| out.long(*v));
            out.maybe(m.parts.as_ref(), |out, parts| {
                out.list(parts.iter(), |out, s| {
                    out.0.push(s.null.into());
                    out.maybe(s.nan, |out, v| out.0.push(v.into()));
                    out.maybe(s.lower.as_ref(), |out, v| out.bytes(v));
                    out.maybe(s.upper.as_ref(), |out, v| out.bytes(v));
                });
            });
            out.maybe(m.key.as_ref(), |out, v| out.bytes(v));
            if self.version >= 3 {
                out.maybe(m.first_row, Out::long);
            }
            out.0
        };
        let schema = json!({"type": "record", "name": "manifest_file", "fields": fields});
        let parent = self.parent.map_or("null".into(), |id| id.to_string());
        let metadata = [
            ("snapshot-id", self.snapshot.to_string()),
            ("parent-snapshot-id", parent),
            ("sequence-number", self.sequence.to_string()),
            ("format-version", self.version.to_string()),
        ];
        file(&schema, &metadata, manifests.iter().map(one).collect())
    }
}

impl Summary {
    fn new<'a>(values: impl Iterator<Item = &'a Option<Datum>>) -> Self {
        let (mut out, mut ends) = (Self { nan: Some(false), ..Self::default() }, None);
        for value in values {
            match value {
                None => out.null = true,
                Some(v) if v.is_nan() => out.nan = Some(true),
                Some(v) => {
                    let (low, high) = ends.get_or_insert((v, v));
                    if v.order(low).is_lt() {
                        *low = v;
                    }
                    if v.order(high).is_gt() {
                        *high = v;
                    }
                }
            }
        }
        let (low, high) = ends.map(|(a, b)| (a.to_bytes(), b.to_bytes())).unzip();
        Self { lower: low, upper: high, ..out }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::PartField;
    use crate::transform::Transform;

    #[test]
    fn what_is_written_is_read_again() {
        let all = [
            (Plain::Bool, Datum::Bool(true)),
            (Plain::Int, Datum::Int(-3)),
            (Plain::Date, Datum::Int(9)),
            (Plain::Long, Datum::Long(1 << 40)),
            (Plain::Time, Datum::Long(7)),
            (Plain::Timestamp { utc: true, nanos: false }, Datum::Long(-7)),
            (Plain::Timestamp { utc: false, nanos: true }, Datum::Long(8)),
            (Plain::Float, Datum::Float(1f32.to_bits())),
            (Plain::Double, Datum::Double(f64::NAN.to_bits())),
            (Plain::Decimal(9, 2), Datum::Decimal(-5)),
            (Plain::Decimal(38, 2), Datum::Decimal(10i128.pow(37))),
            (Plain::Text, Datum::Text("é".into())),
            (Plain::Uuid, Datum::Bytes(vec![9; 16])),
            (Plain::Fixed(3), Datum::Bytes(vec![1, 2, 3])),
            (Plain::Binary, Datum::Bytes(vec![1])),
        ];
        let types: Vec<_> = all.iter().map(|(ty, _)| *ty).collect();
        let field = |i: usize| PartField {
            source_id: i as i32,
            field_id: 1000 + i as i32,
            name: format!("{i} é"),
            transform: Transform::Identity,
        };
        let spec = Spec { spec_id: 4, fields: (0..all.len()).map(field).collect() };
        let whole: Part = all.iter().map(|(_, v)| Some(v.clone())).collect();
        let new = File {
            path: "s3://a/b".into(),
            format: "PARQUET".into(),
            part: whole.clone(),
            rows: 5,
            size: 100,
            sizes: BTreeMap::from([(1, 9)]),
            nulls: BTreeMap::from([(1, 0), (2, 3)]),
            lower: BTreeMap::from([(1, vec![1, 2])]),
            splits: vec![4, 90],
            order: Some(0),
            about: Some("x".into()),
            blob: Some((4, 40)),
            ..File::default()
        };
        let empty = File { part: vec![None; all.len()], rows: 2, ..new.clone() };
        let old = |sequence| Entry {
            status: ADDED,
            snapshot: Some(1),
            sequence,
            file_sequence: sequence,
            spec: 4,
            file: empty.clone(),
        };
        let schema = json!({"schema-id": 2, "type": "struct", "fields": []});
        let writer =
            Writer { version: 3, snapshot: 77, parent: None, sequence: 9, schema: &schema };
        let files = Files { added: vec![new], stay: vec![old(3), old(2)], gone: vec![old(1)] };
        let (bytes, mut manifest) = writer.manifest((&spec, &types), true, &files).unwrap();
        manifest.path = "s3://a/m".into();
        assert_eq!((manifest.files, manifest.rows, manifest.least), ([1, 2, 1], [5, 4, 2], 2));
        let read = list(&writer.list(&vec![manifest; 3000]).unwrap()).unwrap();
        assert_eq!(read.len(), 3000);
        let read = &read[2999];
        assert_eq!((read.files, read.rows, read.deletes), ([1, 2, 1], [5, 4, 2], true));
        assert_eq!((read.sequence, read.least, read.snapshot, read.spec), (9, 2, 77, 4));
        let parts = read.parts.as_ref().unwrap();
        assert!(parts.iter().all(|s| s.null));
        assert_eq!((parts[8].nan, &parts[8].lower), (Some(true), &None));
        assert_eq!(parts[1].upper.as_deref(), Some(&(-3i32).to_le_bytes()[..]));
        let entries = entries(&bytes, read, &types).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!((entries[0].sequence, entries[0].snapshot), (9, Some(77)));
        assert_eq!((entries[1].sequence, entries[1].snapshot), (3, Some(1)));
        let file = &entries[0].file;
        assert_eq!((&file.part, file.rows, file.size), (&whole, 5, 100));
        assert_eq!(
            (&file.splits[..], file.blob, file.equal.len()),
            (&[4, 90][..], Some((4, 40)), 0)
        );
        assert_eq!((file.nulls[&2], &file.lower[&1][..]), (3, &[1, 2][..]));
        assert!(entries[1].file.part.iter().all(Option::is_none));
        assert!(self::entries(&bytes, read, &types[1..]).is_err());
    }
}
