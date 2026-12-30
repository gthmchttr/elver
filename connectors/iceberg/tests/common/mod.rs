//! Iceberg tables as the tests read and write them, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use apache_avro::types::Value as Avro;
use apache_avro::{Codec, Reader, Schema as AvroSchema, Writer};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::{cast, filter_record_batch};
use elver_sdk::arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{ColumnType, Error, Result, Schema};
use elver_testkit::conformance::{Change, Harness, Sandbox, Staged};
use elver_testkit::data::{from_batch, to_batch, Cell, Row, TableDef};
use elver_testkit::files::{put, Bucket};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-iceberg");
/// Where the catalog puts tables, as `connectors/index.toml` tells it.
const WAREHOUSE: &str = "/tmp/elver-iceberg";
pub const ID: &str = "PARQUET:field_id";

/// The address of a catalog, or nothing to test with.
pub fn catalog() -> Option<String> {
    match std::env::var("ELVER_TEST_ICEBERG") {
        Ok(address) if !address.is_empty() => Some(address),
        _ => {
            println!("ELVER_TEST_ICEBERG is not set, so nothing is tested");
            None
        }
    }
}

pub fn fatal(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

/// A request, and what comes back: a status and a body.
#[derive(Clone)]
pub struct Call {
    pub method: String,
    pub path: String,
    pub headers: String,
    pub body: Vec<u8>,
}
pub type Reply = (u16, Vec<u8>);

impl Call {
    fn read(from: &mut TcpStream) -> std::io::Result<Self> {
        let (mut bytes, mut part) = (vec![], [0; 1 << 14]);
        loop {
            let end = bytes.windows(4).position(|w| w == b"\r\n\r\n");
            if let Some(end) = end {
                let head = String::from_utf8_lossy(&bytes[..end]).into_owned();
                let (first, headers) = head.split_once("\r\n").unwrap_or((&head, ""));
                let length = headers.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse().ok())?
                });
                if bytes.len() >= end + 4 + length.unwrap_or(0) {
                    let mut words = first.split(' ').map(String::from);
                    let mut word = || words.next().unwrap_or_default();
                    let (method, path) = (word(), word());
                    return Ok(Self {
                        method,
                        path,
                        headers: headers.into(),
                        body: bytes[end + 4..].to_vec(),
                    });
                }
            }
            match from.read(&mut part)? {
                0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
                n => bytes.extend(&part[..n]),
            }
        }
    }

    /// Hands it on to a server.
    pub fn send(&self, server: &str) -> Reply {
        let server = server.trim_start_matches("http://");
        let mut to = TcpStream::connect(server).unwrap();
        let (method, path, length) = (&self.method, &self.path, self.body.len());
        let kind = match self.headers.contains("urlencoded") {
            true => "application/x-www-form-urlencoded",
            false => "application/json",
        };
        let head = format!(
            "{method} {path} HTTP/1.0\r\nHost: {server}\r\nContent-Type: {kind}\r\n\
             Content-Length: {length}\r\n\r\n"
        );
        to.write_all(&[head.as_bytes(), &self.body].concat()).unwrap();
        let mut answer = vec![];
        to.read_to_end(&mut answer).unwrap();
        let end = answer.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let status = String::from_utf8_lossy(&answer[9..12]).parse().unwrap();
        (status, answer[end + 4..].to_vec())
    }
}

/// A server that answers like this. `None` closes the connection without an answer.
pub fn serve(answer: impl Fn(Call) -> Option<Reply> + Send + Sync + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}", listener.local_addr().unwrap());
    let answer = Arc::new(answer);
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let (mut client, answer) = (client.unwrap(), answer.clone());
            std::thread::spawn(move || {
                let Ok(call) = Call::read(&mut client) else { return };
                let Some((status, body)) = answer(call) else { return };
                let head = format!(
                    "HTTP/1.1 {status} x\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = client.write_all(&[head.as_bytes(), &body].concat());
            });
        }
    });
    at
}

fn escape(text: &str) -> String {
    let safe = |b: u8| b.is_ascii_alphanumeric() || b"_-.".contains(&b);
    let one = |b: u8| if safe(b) { char::from(b).to_string() } else { format!("%{b:02X}") };
    text.bytes().map(one).collect()
}

/// Two namespaces and the folder their files are in, which can be one of an object store.
#[derive(Clone)]
pub struct Place {
    pub server: String,
    pub space: String,
    /// What the paths of files begin with.
    pub base: String,
    dir: PathBuf,
    bucket: Option<(Arc<dyn Bucket>, String)>,
}

impl Place {
    pub fn new(server: &str, dir: &Path, bucket: Option<Arc<dyn Bucket>>) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let local = dir.to_string_lossy().into_owned();
        let own: String = local.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
        let space = format!("{own}_{}", NEXT.fetch_add(1, SeqCst));
        let base = match &bucket {
            Some(bucket) => format!("{}/{own}", bucket.url()),
            None => local,
        };
        // The catalog knows another folder instead, as it only writes files of its own.
        let (real, ours) = (server.to_string(), format!("{base}/"));
        let theirs = format!("{WAREHOUSE}/{space}_");
        let server = serve(move |mut call| {
            let body = String::from_utf8(call.body).unwrap();
            call.body = body.replace(&ours, &theirs).into_bytes();
            let (status, body) = call.send(&real);
            let body = String::from_utf8(body).unwrap();
            Some((status, body.replace(&theirs, &ours).into_bytes()))
        });
        let new = Self { server, space, base, dir: dir.into(), bucket: bucket.map(|b| (b, own)) };
        for part in ["in", "out"] {
            new.call("POST", "", json!({"namespace": [new.space(part)]})).unwrap();
        }
        new
    }

    pub fn space(&self, part: &str) -> String {
        format!("{}_{part}", self.space)
    }

    /// Asks the catalog. `path` comes after the one of namespaces.
    pub fn call(&self, method: &str, path: &str, body: Value) -> Result<Value> {
        let call = Call {
            method: method.into(),
            path: format!("/v1/namespaces{path}"),
            headers: String::new(),
            body: if body.is_null() { vec![] } else { body.to_string().into() },
        };
        let (status, answer) = call.send(&self.server);
        if status >= 300 {
            let answer = String::from_utf8_lossy(&answer);
            return Err(fatal(format!("{method} {path}: {status} {answer}")));
        }
        Ok(serde_json::from_slice(&answer).unwrap_or_default())
    }

    fn at(&self, part: &str, table: &str) -> String {
        format!("/{}/tables/{}", self.space(part), escape(table))
    }

    /// The metadata of a table.
    pub fn table(&self, part: &str, table: &str) -> Option<Value> {
        let found = self.call("GET", &self.at(part, table), Value::Null);
        match found {
            Ok(found) => Some(found["metadata"].clone()),
            Err(e) if e.message.contains("NoSuchTable") => None,
            Err(e) => panic!("{e}"),
        }
    }

    pub fn commit(&self, part: &str, table: &str, must: Value, updates: Value) -> Result<Value> {
        let body = json!({"requirements": must, "updates": updates});
        self.call("POST", &self.at(part, table), body)
    }

    fn inside<'a>(&self, path: &'a str) -> &'a str {
        path.strip_prefix(&self.base).unwrap_or_else(|| panic!("{path}")).trim_start_matches('/')
    }

    pub fn get(&self, path: &str) -> Vec<u8> {
        let name = self.inside(path);
        match &self.bucket {
            Some((bucket, own)) => bucket.get(&format!("{own}/{name}")).unwrap().unwrap(),
            None => fs::read(self.dir.join(name)).unwrap_or_else(|e| panic!("{path}: {e}")),
        }
    }

    pub fn put(&self, path: &str, content: &[u8]) -> Result<()> {
        let name = self.inside(path);
        match &self.bucket {
            Some((bucket, own)) => bucket.put(&format!("{own}/{name}"), content),
            None => put(&self.dir.join(name), content),
        }
    }

    /// Settings for tables in one of the namespaces.
    pub fn config(&self, part: &str) -> Value {
        let mut out = json!({
            "catalog": self.server, "allow_http": true, "namespace": self.space(part),
        });
        if let Some((bucket, _)) = &self.bucket {
            out["storage"] = bucket.storage();
        }
        out
    }

    /// The rows of a table, after a look at whether everything about it agrees.
    pub fn read(&self, part: &str, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let Some(meta) = self.table(part, &table.name) else { return Ok(None) };
        let live = self.live(&meta);
        let all = meta["schemas"].as_array().unwrap();
        let schema = all.iter().find(|s| s["schema-id"] == meta["current-schema-id"]).unwrap();
        let known = schema["fields"].as_array().unwrap();
        let mut there: Vec<_> = known.iter().map(|f| f["name"].as_str().unwrap()).collect();
        let mut wanted: Vec<_> = table.schema.fields.iter().map(|f| f.name.as_str()).collect();
        there.sort_unstable();
        wanted.sort_unstable();
        if there != wanted {
            return Err(fatal(format!("the table has {there:?}, not {wanted:?}")));
        }
        let mut gone: BTreeMap<String, Vec<(i64, RoaringTreemap)>> = BTreeMap::new();
        for (sequence, file) in live.iter().filter(|(_, f)| f["content"] != 0) {
            assert_eq!(file["content"], 1, "equality deletes are not written");
            for batch in self.parquet(file) {
                let paths = batch.column(0).as_string::<i32>();
                let numbers =
                    batch.column(1).as_primitive::<elver_sdk::arrow::datatypes::Int64Type>();
                for (path, n) in paths.iter().zip(numbers.values()) {
                    let all = gone.entry(path.unwrap().into()).or_default();
                    match all.last_mut() {
                        Some((s, rows)) if s == sequence => assert!(rows.insert(*n as u64)),
                        _ => all.push((*sequence, RoaringTreemap::from([*n as u64]))),
                    }
                }
            }
        }
        let to = to_arrow(&table.schema);
        let (mut rows, mut total) = (vec![], 0);
        for (sequence, file) in live.iter().filter(|(_, f)| f["content"] == 0) {
            let path = file["file_path"].as_str().unwrap();
            let mut deleted = RoaringTreemap::new();
            for (at, rows) in gone.remove(path).unwrap_or_default() {
                assert!(at >= *sequence, "deletes that come before the file");
                deleted |= rows;
            }
            let mut first = 0;
            for batch in self.parquet(file) {
                let n = batch.num_rows();
                let column = |f: &ArrowField| -> Result<ArrayRef> {
                    let id = &known.iter().find(|k| k["name"] == *f.name()).unwrap()["id"];
                    let schema = batch.schema();
                    let has = |f: &std::sync::Arc<ArrowField>| {
                        f.metadata()[ID].parse() == Ok(id.as_i64().unwrap())
                    };
                    match schema.fields().iter().position(has) {
                        Some(i) => cast(batch.column(i), f.data_type()).map_err(fatal),
                        None => Ok(new_null_array(f.data_type(), n)),
                    }
                };
                let columns = to.fields().iter().map(|f| column(f)).collect::<Result<_>>()?;
                let options = RecordBatchOptions::new().with_row_count(Some(n));
                let batch = RecordBatch::try_new_with_options(to.clone(), columns, &options);
                let keep = (first..first + n as u64).map(|i| Some(!deleted.contains(i)));
                first += n as u64;
                let batch = filter_record_batch(&batch.map_err(fatal)?, &keep.collect());
                rows.extend(from_batch(&table.schema, &batch.map_err(fatal)?));
            }
            total += first;
        }
        // One file can have deletes for several, of which some are gone.
        let alone = |(_, f): &(i64, Value)| f["referenced_data_file"].is_string();
        let named = |path: &str| live.iter().any(|(_, f)| f["file_path"] == *path);
        for (_, file) in live.iter().filter(|f| alone(f)) {
            assert!(named(file["referenced_data_file"].as_str().unwrap()), "{file}");
        }
        if let Some(now) = current(&meta) {
            assert_eq!(now["summary"]["total-records"], total.to_string());
        }
        Ok(Some(rows))
    }

    /// The batches of a file that a manifest names.
    fn parquet(&self, file: &Value) -> Vec<RecordBatch> {
        let bytes = self.get(file["file_path"].as_str().unwrap());
        assert_eq!(file["file_size_in_bytes"], bytes.len());
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(file["record_count"], reader.metadata().file_metadata().num_rows());
        reader.build().unwrap().map(|b| b.unwrap()).collect()
    }

    /// The files of the present snapshot, each with its sequence number.
    pub fn live(&self, meta: &Value) -> Vec<(i64, Value)> {
        let Some(now) = current(meta) else { return vec![] };
        let mut out = vec![];
        for manifest in avro(&self.get(now["manifest-list"].as_str().unwrap())) {
            let bytes = self.get(manifest["manifest_path"].as_str().unwrap());
            assert_eq!(manifest["manifest_length"], bytes.len());
            for entry in avro(&bytes) {
                let status = entry["status"].as_i64().unwrap();
                let sequence = match status {
                    1 if entry["sequence_number"].is_null() => &manifest["sequence_number"],
                    _ => &entry["sequence_number"],
                };
                if status != 2 {
                    out.push((sequence.as_i64().unwrap(), entry["data_file"].clone()));
                }
            }
        }
        out
    }
}

pub fn current(meta: &Value) -> Option<&Value> {
    let is = |s: &&Value| s["snapshot-id"] == meta["current-snapshot-id"];
    meta["snapshots"].as_array()?.iter().find(is)
}

fn avro(bytes: &[u8]) -> Vec<Value> {
    let records = Reader::new(bytes).unwrap();
    records.map(|r| Value::try_from(r.unwrap()).unwrap()).collect()
}

fn iceberg_type(ty: &ColumnType) -> String {
    match ty {
        ColumnType::Bool => "boolean".into(),
        ColumnType::Int16 | ColumnType::Int32 => "int".into(),
        ColumnType::Int64 => "long".into(),
        ColumnType::Float32 => "float".into(),
        ColumnType::Float64 => "double".into(),
        ColumnType::Decimal { precision, scale } => format!("decimal({precision}, {scale})"),
        ColumnType::Binary => "binary".into(),
        ColumnType::Date => "date".into(),
        ColumnType::Time => "time".into(),
        ColumnType::Timestamp { utc: true } => "timestamptz".into(),
        ColumnType::Timestamp { utc: false } => "timestamp".into(),
        ColumnType::Uuid => "uuid".into(),
        ColumnType::Text | ColumnType::Json | ColumnType::NumericText => "string".into(),
    }
}

/// How another program says that rows are gone.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Positions,
    Values,
    Vectors,
}

/// A table as another program writes it, one snapshot for each call.
pub struct Maker {
    pub place: Place,
    pub table: TableDef,
    pub version: i32,
    /// How rows are deleted, one after the other.
    pub kinds: Vec<Kind>,
    /// Each file with its rows, and which of them are gone.
    files: Vec<(String, Vec<Row>, RoaringTreemap)>,
    /// What the present snapshot has, about files with rows and about deletes.
    manifests: Vec<Value>,
    /// The ones about all deletes with vectors, which have only one for each file.
    vectors: Vec<Value>,
    sequence: i64,
    pub snapshots: Vec<i64>,
    names: u32,
    /// Whether files say which columns they have.
    pub ids: bool,
}

const MANIFEST: &str = r#"{"type": "record", "name": "manifest_file", "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "field-id": 517},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "existing_files_count", "type": "int", "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514}]}"#;

const ENTRY: &str = r#"{"type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int", "field-id": 0},
    {"name": "snapshot_id", "type": ["null", "long"], "field-id": 1},
    {"name": "sequence_number", "type": ["null", "long"], "field-id": 3},
    {"name": "file_sequence_number", "type": ["null", "long"], "field-id": 4},
    {"name": "data_file", "field-id": 2, "type": {"type": "record", "name": "r2", "fields": [
        {"name": "content", "type": "int", "field-id": 134},
        {"name": "file_path", "type": "string", "field-id": 100},
        {"name": "file_format", "type": "string", "field-id": 101},
        {"name": "partition", "field-id": 102,
            "type": {"type": "record", "name": "r102", "fields": []}},
        {"name": "record_count", "type": "long", "field-id": 103},
        {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
        {"name": "equality_ids", "field-id": 135, "type": {"type": "array", "items": "int"}},
        {"name": "referenced_data_file", "type": ["null", "string"], "field-id": 143},
        {"name": "content_offset", "type": ["null", "long"], "field-id": 144},
        {"name": "content_size_in_bytes", "type": ["null", "long"], "field-id": 145}]}}]}"#;

fn to_avro(value: &Value) -> Avro {
    match value {
        Value::Null => Avro::Null,
        Value::Bool(v) => Avro::Boolean(*v),
        Value::Number(v) => Avro::Long(v.as_i64().unwrap()),
        Value::String(v) => Avro::String(v.clone()),
        Value::Array(all) => Avro::Array(all.iter().map(to_avro).collect()),
        Value::Object(all) => {
            Avro::Record(all.iter().map(|(k, v)| (k.clone(), to_avro(v))).collect())
        }
    }
}

fn write_avro(schema: &str, records: &[Value], more: &[(&str, &str)]) -> Vec<u8> {
    let schema = AvroSchema::parse_str(schema).unwrap();
    let mut out = Writer::with_codec(&schema, vec![], Codec::Null).unwrap();
    for (name, value) in more {
        out.add_user_metadata(name.to_string(), value).unwrap();
    }
    for record in records {
        let value = to_avro(record).resolve(&schema).unwrap();
        out.append_value(value).unwrap();
    }
    out.into_inner().unwrap()
}

impl Maker {
    pub fn new(place: &Place, table: &TableDef, version: i32) -> Result<Self> {
        let field = |(i, f): (usize, &elver_sdk::protocol::Field)| {
            json!({"id": i + 1, "name": f.name, "required": !f.nullable,
                   "type": iceberg_type(&f.ty)})
        };
        let fields: Vec<_> = table.schema.fields.iter().enumerate().map(field).collect();
        let mut properties = json!({"format-version": version.to_string()});
        for (i, f) in table.schema.fields.iter().enumerate() {
            let said = match f.ty {
                ColumnType::Json => "json",
                ColumnType::NumericText => "numeric",
                _ => continue,
            };
            properties[format!("elver-type.{}", i + 1)] = said.into();
        }
        let schema = json!({"type": "struct", "schema-id": 0, "fields": fields});
        place.call(
            "POST",
            &format!("/{}/tables", place.space("in")),
            json!({"name": table.name, "schema": schema, "properties": properties}),
        )?;
        let kinds = match version {
            3 => vec![Kind::Vectors, Kind::Values],
            _ => vec![Kind::Positions, Kind::Values],
        };
        Ok(Self {
            place: place.clone(),
            table: table.clone(),
            version,
            kinds,
            files: vec![],
            manifests: vec![],
            vectors: vec![],
            sequence: 0,
            snapshots: vec![],
            names: 0,
            ids: true,
        })
    }

    pub fn rows(&self) -> Vec<Row> {
        let live = self.files.iter().flat_map(|(_, rows, gone)| {
            rows.iter().enumerate().filter(|(i, _)| !gone.contains(*i as u64))
        });
        live.map(|(_, row)| row.clone()).collect()
    }

    pub fn file(&self, i: usize) -> &str {
        &self.files[i].0
    }

    fn name(&mut self, ending: &str) -> String {
        self.names += 1;
        // Not in the folder that another program would take.
        format!("{}/in/files of {}/{}.{ending}", self.place.base, self.table.name, self.names)
    }

    fn write(&mut self, schema: ArrowSchema, arrays: Vec<ArrayRef>, rows: usize) -> Result<Value> {
        let schema = Arc::new(schema);
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(schema.clone(), arrays, &options);
        let mut out = vec![];
        let mut writer = ArrowWriter::try_new(&mut out, schema, None).map_err(fatal)?;
        writer.write(&batch.map_err(fatal)?).map_err(fatal)?;
        writer.close().map_err(fatal)?;
        let path = self.name("parquet");
        self.place.put(&path, &out)?;
        Ok(json!({
            "content": 0, "file_path": path, "file_format": "PARQUET", "partition": {},
            "record_count": rows, "file_size_in_bytes": out.len(), "equality_ids": [],
            "referenced_data_file": null, "content_offset": null, "content_size_in_bytes": null,
        }))
    }

    /// A file with these columns of rows.
    fn data(&mut self, rows: &[Row], columns: &[usize]) -> Result<Value> {
        let mut fields = self.table.schema.fields.clone();
        fields.iter_mut().for_each(|f| f.nullable = true);
        let batch = to_batch(&Schema { fields }, rows)?;
        let (mut fields, mut arrays) = (vec![], vec![]);
        for i in columns {
            let array = match batch.column(*i).data_type() {
                DataType::Int16 => cast(batch.column(*i), &DataType::Int32).map_err(fatal)?,
                _ => batch.column(*i).clone(),
            };
            let id = HashMap::from([(ID.to_string(), (i + 1).to_string())]);
            // Names do not count if there are ids.
            let field = ArrowField::new(format!("c{i}"), array.data_type().clone(), true);
            fields.push(if self.ids { field.with_metadata(id) } else { field });
            arrays.push(array);
        }
        self.write(ArrowSchema::new(fields), arrays, rows.len())
    }

    /// Writes a manifest with these new files.
    fn manifest(&mut self, id: i64, files: &[Value]) -> Result<Value> {
        let content = i32::from(files[0]["content"] != 0);
        let entry = |file: &Value| {
            json!({"status": 1, "snapshot_id": id, "sequence_number": null,
                   "file_sequence_number": null, "data_file": file})
        };
        let entries: Vec<_> = files.iter().map(entry).collect();
        let kind = if content == 0 { "data" } else { "deletes" };
        let version = self.version.to_string();
        let about = [("content", kind), ("format-version", &version), ("partition-spec-id", "0")];
        let bytes = write_avro(ENTRY, &entries, &about);
        let path = self.name("avro");
        self.place.put(&path, &bytes)?;
        let rows: i64 = files.iter().map(|f| f["record_count"].as_i64().unwrap()).sum();
        let sequence = self.sequence + 1;
        Ok(json!({
            "manifest_path": path, "manifest_length": bytes.len(), "partition_spec_id": 0,
            "content": content, "sequence_number": sequence, "min_sequence_number": sequence,
            "added_snapshot_id": id, "added_files_count": files.len(),
            "existing_files_count": 0, "deleted_files_count": 0, "added_rows_count": rows,
            "existing_rows_count": 0, "deleted_rows_count": 0,
        }))
    }

    /// What the table has now, as others may have written to it. Returns its snapshot.
    pub fn follow(&mut self) -> Value {
        let meta = self.place.table("in", &self.table.name).unwrap();
        self.sequence = meta["last-sequence-number"].as_i64().unwrap_or(0);
        let Some(now) = current(&meta) else { return Value::Null };
        self.manifests = avro(&self.place.get(now["manifest-list"].as_str().unwrap()));
        now["snapshot-id"].clone()
    }

    /// A snapshot that adds these files to what stays.
    fn commit(
        &mut self,
        operation: &str,
        keep: impl Fn(&Value) -> bool,
        files: [&[Value]; 2],
    ) -> Result<()> {
        loop {
            let parent = self.follow();
            self.manifests.retain(&keep);
            let id = (Uuid::new_v4().as_u64_pair().0 >> 1) as i64;
            for files in files.into_iter().filter(|f| !f.is_empty()) {
                let new = self.manifest(id, files)?;
                if files[0]["file_format"] == "PUFFIN" {
                    self.vectors.push(new["manifest_path"].clone());
                }
                self.manifests.push(new);
            }
            let list = self.name("avro");
            self.place.put(&list, &write_avro(MANIFEST, &self.manifests, &[]))?;
            self.sequence += 1;
            let total = self.manifests.iter().filter(|m| m["content"] == 0).map(|m| {
                let rows = |name: &str| m[name].as_i64().unwrap();
                rows("added_rows_count") + rows("existing_rows_count")
            });
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            let mut snapshot = json!({
                "snapshot-id": id, "sequence-number": self.sequence, "manifest-list": list,
                "timestamp-ms": now, "schema-id": 0,
                "summary": {
                    "operation": operation, "total-records": total.sum::<i64>().to_string(),
                },
            });
            if !parent.is_null() {
                snapshot["parent-snapshot-id"] = parent.clone();
            }
            if self.version == 3 {
                snapshot["first-row-id"] = (1000 * self.sequence).into();
                snapshot["added-rows"] = 1000.into();
            }
            let updates = json!([
                {"action": "add-snapshot", "snapshot": snapshot},
                {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
                 "snapshot-id": id},
            ]);
            let must = json!([
                {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent},
            ]);
            match self.place.commit("in", &self.table.name, must, updates) {
                Err(e) if e.message.contains(": 409 ") => continue,
                Err(e) => return Err(e),
                Ok(_) => {}
            }
            self.snapshots.push(id);
            return Ok(());
        }
    }

    fn add(&mut self, rows: &[Row]) -> Result<Value> {
        let columns: Vec<_> = (0..self.table.schema.fields.len()).collect();
        let file = self.data(rows, &columns)?;
        let path = file["file_path"].as_str().unwrap().into();
        self.files.push((path, rows.to_vec(), RoaringTreemap::new()));
        Ok(file)
    }

    pub fn append(&mut self, rows: &[Row]) -> Result<()> {
        let file = self.add(rows)?;
        self.commit("append", |_| true, [&[file], &[]])
    }

    /// Adds a file with any columns.
    pub fn append_file(&mut self, schema: ArrowSchema, arrays: Vec<ArrayRef>) -> Result<()> {
        let rows = arrays[0].len();
        let file = self.write(schema, arrays, rows)?;
        self.commit("append", |_| true, [&[file], &[]])
    }

    /// Writes all rows again in one file.
    pub fn compact(&mut self) -> Result<()> {
        let rows = self.rows();
        self.files = vec![];
        let file = self.add(&rows)?;
        self.commit("replace", |_| false, [&[file], &[]])
    }

    pub fn nothing(&mut self) -> Result<()> {
        self.commit("append", |_| true, [&[], &[]])
    }

    /// Forgets all snapshots but the last.
    pub fn expire(&mut self) -> Result<()> {
        let old = &self.snapshots[..self.snapshots.len() - 1];
        let updates = json!([{"action": "remove-snapshots", "snapshot-ids": old}]);
        self.update(updates)
    }

    pub fn update(&self, updates: Value) -> Result<()> {
        self.place.commit("in", &self.table.name, json!([]), updates).map(drop)
    }

    /// Says that the rows with a key are gone, and adds others.
    pub fn delete(&mut self, key: &Row, new: &[Row]) -> Result<()> {
        let mut gone = vec![];
        for (path, rows, before) in &mut self.files {
            for (i, row) in rows.iter().enumerate() {
                if self.table.key_of(row) == *key && before.insert(i as u64) {
                    gone.push((path.clone(), i as i64));
                }
            }
        }
        self.kinds.rotate_left(1);
        let mut old = vec![];
        let deletes = match self.kinds.last().unwrap() {
            Kind::Positions if gone.is_empty() => vec![],
            Kind::Positions => {
                gone.sort();
                let paths = StringArray::from_iter_values(gone.iter().map(|(p, _)| p));
                let numbers = Int64Array::from_iter_values(gone.iter().map(|(_, n)| *n));
                let schema = ArrowSchema::new(vec![
                    ArrowField::new("file_path", DataType::Utf8, false),
                    ArrowField::new("pos", DataType::Int64, false),
                ]);
                let arrays: Vec<ArrayRef> = vec![Arc::new(paths), Arc::new(numbers)];
                let mut file = self.write(schema, arrays, gone.len())?;
                file["content"] = 1.into();
                vec![file]
            }
            Kind::Values => {
                let mut row = vec![Cell::Null; self.table.schema.fields.len()];
                let columns: Vec<_> =
                    self.table.key.iter().map(|k| self.table.column(k).unwrap()).collect();
                columns.iter().zip(key).for_each(|(c, v)| row[*c] = v.clone());
                let mut file = self.data(&[row], &columns)?;
                file["content"] = 2.into();
                file["equality_ids"] = columns.iter().map(|c| c + 1).collect();
                vec![file]
            }
            // Everything that is gone from a file is in its only vector.
            Kind::Vectors => {
                old = std::mem::take(&mut self.vectors);
                self.vectors()?
            }
        };
        let data = if new.is_empty() { vec![] } else { vec![self.add(new)?] };
        self.commit("overwrite", |m| !old.contains(&m["manifest_path"]), [&data, &deletes])
    }

    fn vectors(&mut self) -> Result<Vec<Value>> {
        let gone: Vec<_> = self.files.iter().filter(|(_, _, gone)| !gone.is_empty()).collect();
        let gone: Vec<_> = gone.into_iter().map(|(p, _, g)| (p.clone(), g.clone())).collect();
        if gone.is_empty() {
            return Ok(vec![]);
        }
        let path = self.name("puffin");
        let (mut bytes, mut out) = (b"PFA1".to_vec(), vec![]);
        for (about, rows) in gone {
            let mut body = 1_681_511_377_u32.to_le_bytes().to_vec();
            rows.serialize_into(&mut body).unwrap();
            let at = bytes.len();
            bytes.extend((body.len() as u32).to_be_bytes());
            bytes.extend(&body);
            bytes.extend(crc32fast::hash(&body).to_be_bytes());
            out.push(json!({
                "content": 1, "file_path": path, "file_format": "PUFFIN", "partition": {},
                "record_count": rows.len(), "file_size_in_bytes": 1, "equality_ids": [],
                "referenced_data_file": about, "content_offset": at,
                "content_size_in_bytes": bytes.len() - at,
            }));
        }
        self.place.put(&path, &bytes)?;
        Ok(out)
    }

    pub fn change(&mut self, change: &Change) -> Result<()> {
        let (gone, new) = change.parts();
        match gone {
            Some(gone) => {
                let key = self.table.key_of(gone);
                self.delete(&key, new.map_or(&[], std::slice::from_ref))
            }
            None => self.append(std::slice::from_ref(new.expect("one of them"))),
        }
    }
}

pub struct Iceberg {
    pub server: String,
    /// Of the tables that are read.
    pub version: i32,
    pub bucket: Option<Arc<dyn Bucket>>,
}

impl Harness for Iceberg {
    fn command(&self) -> Command {
        Command::new(PROGRAM)
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        let place = Place::new(&self.server, dir, self.bucket.clone());
        Ok(Box::new(Tables { place, version: self.version, makers: Mutex::default() }))
    }
    fn reads_as(&self, ty: &ColumnType, value: &Cell) -> (ColumnType, Cell) {
        let ty = if *ty == ColumnType::Int16 { ColumnType::Int32 } else { ty.clone() };
        (ty, value.clone())
    }
    fn widens(&self) -> bool {
        // The places of a decimal are fixed.
        false
    }
}

struct Tables {
    place: Place,
    version: i32,
    makers: Mutex<HashMap<String, Maker>>,
}

impl Tables {
    fn with(&self, name: &str, change: impl FnOnce(&mut Maker) -> Result<()>) -> Result<()> {
        change(self.makers.lock().unwrap().get_mut(name).expect("it was seeded"))
    }
}

impl Sandbox for Tables {
    fn source_settings(&self) -> Value {
        let mut settings = self.place.config("in");
        let makers = self.makers.lock().unwrap();
        let keys = makers.iter().map(|(name, m)| (name.clone(), json!(m.table.key)));
        settings["key"] = keys.collect::<Map<_, _>>().into();
        settings
    }
    fn sink_settings(&self) -> Value {
        self.place.config("out")
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let mut maker = Maker::new(&self.place, table, self.version)?;
        // Two files, so that every read has several.
        let (first, second) = rows.split_at(rows.len() / 3);
        maker.append(first)?;
        maker.append(second)?;
        self.makers.lock().unwrap().insert(table.name.clone(), maker);
        Ok(())
    }
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        self.with(&table.name, |maker| changes.iter().try_for_each(|c| maker.change(c)))
    }
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        self.place.read("out", table)
    }
    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        // A file has types, so a value can only be wrong in a way they do not say.
        let nulls = vec![Cell::Null; table.schema.fields.len()];
        self.with(&table.name, |maker| maker.append(&[nulls]))?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        self.with(&table.name, |maker| {
            maker.nothing()?;
            maker.nothing()?;
            maker.expire()
        })?;
        Ok(Staged::Done)
    }
}
