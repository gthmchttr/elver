//! What the conformance suite cannot know about Parquet and files.

mod common;

use common::{encode, encode_rows, put, read_files, visible};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::buffer::OffsetBuffer;
use elver_sdk::arrow::datatypes as arrow;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::errors::{kept, Kept};
use elver_testkit::lock;
use elver_testkit::lookup;
use elver_testkit::peer::{Capture, Feed};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use serde_json::{json, Value};
use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tempfile::{tempdir, TempDir};
use ColumnType as T;

fn start(role: Role, config: Value) -> Result<Client> {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-parquet"));
    let client = Client::spawn(command, Duration::from_secs(20))?;
    client.call(Request::Configure { role, config })?;
    Ok(client)
}

struct Got {
    schema: Schema,
    rows: Vec<Row>,
    rejected: Rejected,
    partitions: usize,
}

fn open(source: &Client, stream: &str, mode: ReadMode) -> Result<()> {
    let stream = StreamId { namespace: None, name: stream.into() };
    let streams = vec![StreamOpen { stream, cursor: None }];
    source.call(Request::OpenRead(OpenSpec { streams, mode })).map(drop)
}

fn plan(source: &Client, target_partitions: u32, max_rejected: u64) -> Result<StreamPlan> {
    let spec = ReadSpec {
        columns: None,
        window: None,
        target_partitions,
        max_rejected,
        required: vec![],
        keep_rejected: false,
    };
    match source.call(Request::PlanRead { stream: 0, spec })? {
        Response::ReadPlan(plan) => Ok(plan),
        other => panic!("{other:?}"),
    }
}

/// Reads an open stream. Rows come in the order of the partitions.
fn read(source: &Client, plan: StreamPlan) -> Result<Got> {
    let dir = tempdir()?;
    let schema = plan.lane_schema()?;
    let (mut rows, mut rejected) = (vec![], Rejected::default());
    let partitions = plan.partitions.len();
    for partition in plan.partitions {
        let lane = LaneSpec::new(dir.path(), &partition.index.to_string())?;
        let capture = Capture::bind(&lane)?;
        let waiting = source.send(Request::ReadPartition { stream: 0, partition, lane })?;
        let sent = capture.accept(|| None).and_then(|s| capture.read(s, &schema));
        let Response::Read { rejected: mine, .. } = waiting.wait()? else { panic!() };
        rows.extend(sent?);
        rejected.count += mine.count;
        rejected.samples.extend(mine.samples);
    }
    source.call(Request::FinishRead)?;
    Ok(Got { schema: plan.schema, rows, rejected, partitions })
}

fn read_with(config: Value, stream: &str, partitions: u32, max_rejected: u64) -> Result<Got> {
    let source = start(Role::Source, config)?;
    open(&source, stream, ReadMode::Table)?;
    read(&source, plan(&source, partitions, max_rejected)?)
}

fn int(v: i64) -> Cell {
    Cell::Int(v)
}

fn t(v: &str) -> Cell {
    Cell::text(v)
}

/// One file with these columns, read with these settings on top of its path.
fn read_columns(columns: Vec<(&str, ArrayRef)>, settings: Value, rejected: u64) -> Result<Got> {
    let dir = tempdir()?;
    let path = dir.path().join("t.parquet");
    put(&path, &encode(&[RecordBatch::try_from_iter(columns).unwrap()], 1000)?)?;
    let mut config = json!({"path": path});
    config.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
    read_with(config, "t", 1, rejected)
}

#[test]
fn times_finer_than_microseconds() {
    let read = |how: &str, rejected| {
        let times = TimestampNanosecondArray::from(vec![Some(2000), Some(-1), None]);
        let ids = Int64Array::from(vec![1, 2, 3]);
        let columns: Vec<(&str, ArrayRef)> = vec![("id", Arc::new(ids)), ("at", Arc::new(times))];
        read_columns(columns, json!({"nanoseconds": how}), rejected)
    };
    let refused = read("error", 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::BadRows);
    assert!(refused.message.starts_with("t.parquet, row 2, column \"at\""), "{refused}");
    let some = read("error", 1).unwrap();
    assert_eq!(some.rows, [vec![int(1), int(2)], vec![int(3), Cell::Null]]);
    assert_eq!(some.rejected.count, 1);
    // Earlier, not nearer to 1970.
    assert_eq!(read("cut", 0).unwrap().rows[1], [int(2), int(-1)]);
    let text = read("text", 0).unwrap();
    assert_eq!(text.schema.fields[1].ty, T::Text);
    assert_eq!(text.rows[1][1], t("1969-12-31T23:59:59.999999999"));
}

#[test]
fn nested_columns_are_json() {
    let item = |ty| Arc::new(arrow::Field::new("item", ty, true));
    let numbers = Float64Array::from(vec![Some(1.5), None, Some(f64::NAN)]);
    let offsets = OffsetBuffer::from_lengths([2, 0, 1]);
    let list = ListArray::new(item(arrow::DataType::Float64), offsets, Arc::new(numbers), None);
    let got = read_columns(vec![("l", Arc::new(list))], json!({}), 1).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Json);
    assert_eq!(got.rows, [vec![t("[1.5,null]")], vec![t("[]")]]);
    assert!(got.rejected.samples[0].contains("row 3, column \"l\": NaN"), "{:?}", got.rejected);
}

/// Files of one stream may differ, as long as one type holds all their values.
#[test]
fn files_with_other_columns() {
    let dir = tempdir().unwrap();
    let add = |name: &str, columns: &[(&str, T)], row: Row| {
        let mut table = TableDef::new("t", columns, &[]);
        table.schema.fields.iter_mut().for_each(|f| f.nullable = false);
        let path = dir.path().join("t").join(name);
        put(&path, &encode_rows(&table, &[row], 10).unwrap()).unwrap();
    };
    let config = || json!({"path": dir.path()});
    add("1.parquet", &[("a", T::Int32), ("b", T::Text)], vec![int(1), t("x")]);
    add("2.parquet", &[("c", T::Date), ("a", T::Int64)], vec![int(3), int(2)]);
    let got = read_with(config(), "t", 1, 0).unwrap();
    let mut rows = got.rows;
    rows.sort();
    assert_eq!(rows, [vec![int(1), t("x"), Cell::Null], vec![int(2), Cell::Null, int(3)]]);
    let fields: Vec<_> =
        got.schema.fields.iter().map(|f| (&f.name[..], f.ty.clone(), f.nullable)).collect();
    assert_eq!(fields, [("a", T::Int64, false), ("b", T::Text, true), ("c", T::Date, true)]);

    add("3.parquet", &[("a", T::Text)], vec![t("7")]);
    let refused = read_with(config(), "t", 1, 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Schema);
    assert!(refused.message.contains("t/3.parquet: column \"a\""), "{refused}");
}

/// Lanes share even a single row group, and every row comes once.
#[test]
fn a_large_row_group_is_shared() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let mut seed = 1u64;
    let mut noise = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 1) as i64
    };
    let rows: Vec<Row> = (0..700_000).map(|i| vec![int(i), int(noise())]).collect();
    let table = table(&[("id", T::Int64), ("v", T::Int64)]);
    put(&path, &encode_rows(&table, &rows, 1_000_000).unwrap()).unwrap();
    for partitions in [1, 3, 4] {
        let mut got = read_with(json!({"path": path}), "t", partitions, 0).unwrap();
        assert_eq!(got.partitions, partitions as usize);
        got.rows.sort();
        assert!(got.rows == rows, "{partitions} partitions");
    }
}

/// Only row groups that can have rows inside a window are read.
#[test]
fn windows_use_statistics() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    type Kind = (T, fn(i64) -> Cell, fn(i64) -> CursorValue);
    let kinds: [Kind; 4] = [
        (T::Int32, int, CursorValue::Int),
        (T::Date, int, |v| CursorValue::Date(v as i32)),
        (T::Text, |v| t(&format!("k{v:04}")), |v| CursorValue::Text(format!("k{v:04}"))),
        (
            T::Decimal { precision: 9, scale: 2 },
            |v| Cell::decimal((v * 100).into()),
            |v| CursorValue::Decimal(v.to_string()),
        ),
    ];
    for (ty, cell, value) in kinds {
        let table = table(&[("at", ty.clone())]);
        let mut rows: Vec<Row> = (0..100).map(|v| vec![cell(v)]).collect();
        rows.push(vec![Cell::Null]);
        let mut file = encode_rows(&table, &rows, 10).unwrap();
        // The first group is broken, so whoever reads it fails.
        file[4..12].fill(0xff);
        put(&path, &file).unwrap();
        let source = start(Role::Source, json!({"path": path})).unwrap();
        let streams = vec![StreamOpen { stream: id("t"), cursor: Some("at".into()) }];
        let opened = source.call(Request::OpenRead(OpenSpec { streams, mode: ReadMode::Table }));
        if ty == T::Text {
            continue; // The highest text may be cut, so all of it is read to find it.
        }
        let Response::ReadOpened(opened) = opened.unwrap_or_else(|e| panic!("{ty:?}: {e}")) else {
            panic!()
        };
        let bounds = opened.cursors[0].clone().unwrap();
        assert!(bounds.has_nulls);
        assert_eq!(bounds.max, Some(value(99)), "{ty:?}");
        let window = Window {
            cursor: "at".into(),
            lower: Some(Bound { value: value(9), inclusive: false }),
            upper: Some(Bound { value: value(35), inclusive: true }),
            include_nulls: false,
        };
        let spec = ReadSpec {
            columns: None,
            window: Some(window),
            target_partitions: 2,
            max_rejected: 0,
            required: vec![],
            keep_rejected: false,
        };
        let request = Request::PlanRead { stream: 0, spec };
        let Response::ReadPlan(plan) = source.call(request).unwrap() else { panic!() };
        let mut got = read(&source, plan).unwrap().rows;
        got.sort_by(|a, b| a[0].order(&b[0]));
        assert_eq!(got, rows[10..36], "{ty:?}");
    }
}

#[test]
fn files_that_are_no_parquet() {
    let good = encode_rows(&pairs(), &[pair(1, "one"), pair(2, "two")], 10).unwrap();
    let mut flipped = good.clone();
    flipped[8..40].iter_mut().for_each(|b| *b ^= 0xff);
    let short = good[..good.len() - 9].to_vec();
    for content in [vec![], b"id,v\n1,one\n".to_vec(), short, flipped] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        put(&path, &content).unwrap();
        let refused = read_with(json!({"path": path}), "t", 1, 1000).err().unwrap();
        assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
        assert!(refused.message.contains("t.parquet"), "{refused}");
    }
}

// The sink.

fn table(columns: &[(&str, T)]) -> TableDef {
    TableDef::new("t", columns, &[])
}

fn id(name: &str) -> StreamId {
    StreamId { namespace: None, name: name.into() }
}

struct Loader {
    client: Client,
    run: String,
    dir: TempDir,
    lanes: std::cell::Cell<u32>,
}

impl Loader {
    fn lock(config: &Value, stream: &str, run: &str) -> Result<(Self, TargetStatus)> {
        let client = start(Role::Sink, config.clone())?;
        let status = lock(&client, &[id(stream)], run)?.remove(0);
        let (run, dir) = (run.into(), tempdir()?);
        Ok((Self { client, run, dir, lanes: Default::default() }, status))
    }
    fn prepare(&self, table: &TableDef, mode: WriteMode, status: &TargetStatus) -> Result<()> {
        let schema = table.schema.clone();
        let alter = status.schema.as_ref().map(|s| schema.changes_for(s)).transpose()?;
        let alter = alter.unwrap_or_default();
        let load = StreamLoad {
            schema,
            mode,
            key: vec![],
            changes: false,
            alter,
            dedup_cursor: None,
            errors: false,
        };
        self.client.call(Request::Prepare { streams: vec![load] }).map(drop)
    }
    fn write(&self, table: &TableDef, chunk: u32, rows: &[Row]) -> Result<()> {
        let partition = self.lanes.replace(self.lanes.get() + 1);
        let lane = LaneSpec::new(self.dir.path(), &partition.to_string())?;
        self.client.call(Request::BindLane { lane: lane.clone() })?;
        let slot = Slot { stream: 0, partition, chunk };
        let waiting = self.client.send(Request::WriteLane { lane: lane.clone(), slot })?;
        let mut feed = Feed::connect(&lane, &table.schema)?;
        feed.send(rows)?;
        feed.finish()?;
        waiting.wait().map(drop)
    }
    fn send_commit(&self, chunk: u32, last: bool, rows: usize) -> Result<client::InFlight> {
        let state = json!({"run": self.run});
        let streams = vec![StreamCommit { staged_rows: rows as u64, state }];
        self.client.send(Request::Commit(CommitSpec { chunk, last, streams }))
    }
    fn commit(&self, chunk: u32, last: bool, rows: usize) -> Result<()> {
        self.send_commit(chunk, last, rows)?.wait().map(drop)
    }
}

fn load(config: &Value, run: &str, mode: WriteMode, table: &TableDef, rows: &[Row]) -> Result<()> {
    let (l, status) = Loader::lock(config, &table.name, run)?;
    l.prepare(table, mode, &status)?;
    l.write(table, 0, rows)?;
    l.commit(0, true, rows.len())
}

fn pairs() -> TableDef {
    table(&[("id", T::Int64), ("v", T::Text)])
}
fn pair(i: i64, v: &str) -> Row {
    vec![int(i), t(v)]
}

/// What the file says: its codec and the rows of each row group.
fn layout(path: &std::path::Path) -> (Vec<Compression>, Vec<i64>) {
    let file = fs::File::open(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let groups = reader.metadata().row_groups();
    (
        groups.iter().map(|g| g.column(0).compression()).collect(),
        groups.iter().map(|g| g.num_rows()).collect(),
    )
}

#[test]
fn row_groups_and_compression() {
    for (name, codec) in [
        ("snappy", Compression::SNAPPY),
        ("lz4", Compression::LZ4_RAW),
        ("none", Compression::UNCOMPRESSED),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        let config = json!({"path": path, "compression": name, "row_group_rows": 40});
        let rows: Vec<_> = (0..100).map(|i| pair(i, "v")).collect();
        load(&config, "run", WriteMode::Replace, &pairs(), &rows).unwrap();
        assert_eq!(layout(&path), (vec![codec; 3], vec![40, 40, 20]));
        assert_eq!(read_files(&pairs(), &[path]).unwrap(), rows);
    }
}

/// A single file has the row groups of all chunks and lanes, and is a good file without any.
#[test]
fn one_file_from_many_lanes_and_chunks() {
    let rows = |(from, to): (i64, i64)| (from..to).map(|i| pair(i, "v")).collect::<Vec<_>>();
    let loads: [&[&[(i64, i64)]]; 5] = [
        &[&[(0, 0)]],
        &[&[(0, 0)], &[(0, 1)], &[(1, 1)], &[(1, 9), (9, 9), (9, 20)]],
        &[&[(0, 3), (3, 3)], &[(3, 3)]],
        &[&[], &[(0, 12), (12, 13)]],
        &[&[], &[]],
    ];
    for path in ["{stream}.parquet", "out"] {
        for chunks in loads {
            let dir = tempdir().unwrap();
            let config = json!({"path": dir.path().join(path)});
            let (l, status) = Loader::lock(&config, "t", "run").unwrap();
            l.prepare(&pairs(), WriteMode::Replace, &status).unwrap();
            for (n, lanes) in chunks.iter().enumerate() {
                for lane in *lanes {
                    l.write(&pairs(), n as u32, &rows(*lane)).unwrap();
                }
                let count = lanes.iter().map(|(a, b)| (b - a) as usize).sum();
                l.commit(n as u32, n + 1 == chunks.len(), count).unwrap();
            }
            let files = match path {
                "out" => visible(&dir.path().join("out/t")).unwrap(),
                _ => vec![dir.path().join("t.parquet")],
            };
            assert!(!files.is_empty());
            let mut got = read_files(&pairs(), &files).unwrap();
            got.sort();
            let total = chunks.iter().copied().flatten().map(|(a, b)| b - a).sum();
            assert_eq!(got, rows((0, total)), "{path} {chunks:?}");
        }
    }
}

/// Chunks of a replace survive the process, but only for the run they belong to.
#[test]
fn a_replace_in_chunks_goes_on_after_a_crash() {
    for path in ["out", "{stream}.parquet"] {
        let one_file = path != "out";
        let dir = tempdir().unwrap();
        let config = json!({"path": dir.path().join(path)});
        let table = pairs();
        let files = || {
            if one_file {
                vec![dir.path().join(path.replace("{stream}", "t"))]
            } else {
                visible(&dir.path().join("out/t")).unwrap()
            }
        };
        let rows = || read_files(&table, &files()).unwrap();
        load(&config, "old", WriteMode::Replace, &table, &[pair(0, "old")]).unwrap();
        let chunk = |l: &Loader, n: u32, last| -> Result<()> {
            l.write(&table, n, &[pair(n.into(), "new")])?;
            l.commit(n, last, 1)
        };
        let begin = |run| {
            let (l, status) = Loader::lock(&config, "t", run).unwrap();
            l.prepare(&table, WriteMode::Replace, &status).unwrap();
            (l, status)
        };
        let (l, _) = begin("long");
        chunk(&l, 0, false).unwrap();
        l.write(&table, 1, &[pair(99, "lost")]).unwrap();
        l.client.kill();
        drop(l);
        assert_eq!(rows(), [pair(0, "old")]);

        let (l, status) = begin("long");
        assert_eq!(status.last_commit.unwrap().chunk, 0);
        chunk(&l, 1, false).unwrap();
        l.client.call(Request::Abort).unwrap();
        drop(l);
        let (l, _) = begin("long");
        chunk(&l, 2, true).unwrap();
        assert!(lookup(&l.client, "long", 1).unwrap().is_some());
        drop(l);
        let mut got = rows();
        got.sort();
        assert_eq!(got, [pair(0, "new"), pair(1, "new"), pair(2, "new")], "{path}");

        // Another run starts from nothing, and cannot leave out the chunks before.
        let (l, _) = begin("a");
        chunk(&l, 0, false).unwrap();
        drop(l);
        let (l, status) = begin("b");
        assert_eq!(status.last_commit.unwrap().run_id, "long");
        assert!(chunk(&l, 1, true).is_err());
        assert_eq!(rows().len(), 3);
    }
}

#[test]
fn settings_are_checked() {
    let dir = tempdir().unwrap();
    for (role, path, settings, part) in [
        (Role::Source, "x", json!({"nanoseconds": "round"}), "nanoseconds"),
        (Role::Source, "x", json!({"types": {"a": "int"}}), "types"),
        (Role::Sink, "x.parquet.gz", json!({}), "inside the file"),
        (Role::Sink, "x-{stream}", json!({}), ".parquet"),
        (Role::Sink, "x", json!({"compression": "rar"}), "compression"),
        (Role::Sink, "x", json!({"row_group_rows": 0}), "1 or more"),
    ] {
        let mut config = json!({"path": dir.path().join(path)});
        config.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
        let message = start(role, config).err().expect("refused").message;
        assert!(message.contains(part), "{message}");
    }
}

#[test]
fn a_rejected_row_is_kept_once_with_what_the_file_has() {
    let dir = tempdir().unwrap();
    let times = TimestampNanosecondArray::from(vec![Some(2000), Some(-1), Some(1), Some(3000)]);
    let utc = TimestampMicrosecondArray::from(vec![1, 2, 3, 1_767_465_600_000_000]);
    let utc = utc.with_timezone("UTC");
    let nan = Float64Array::from(vec![1.0, f64::NAN, 2.0, 3.0]);
    let list = ListArray::new(
        Arc::new(arrow::Field::new("item", arrow::DataType::Float64, true)),
        OffsetBuffer::from_lengths([1, 1, 1, 1]),
        Arc::new(nan),
        None,
    );
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4]))),
        ("at", Arc::new(times)),
        ("utc", Arc::new(utc)),
        ("l", Arc::new(list)),
        ("v", Arc::new(StringArray::from(vec![Some("a"), Some("b"), None, None]))),
    ];
    let path = dir.path().join("t.parquet");
    put(&path, &encode(&[RecordBatch::try_from_iter(columns).unwrap()], 1000).unwrap()).unwrap();
    let source = start(Role::Source, json!({"path": path, "nanoseconds": "error"})).unwrap();
    open(&source, "t", ReadMode::Table).unwrap();
    let spec = ReadSpec {
        columns: None,
        window: None,
        target_partitions: 1,
        max_rejected: 9,
        required: vec!["v".into()],
        keep_rejected: true,
    };
    let Response::ReadPlan(plan) = source.call(Request::PlanRead { stream: 0, spec }).unwrap()
    else {
        panic!()
    };
    let lane = LaneSpec::new(dir.path(), "0").unwrap();
    let capture = Capture::bind(&lane).unwrap();
    let (schema, partition) = (plan.lane_schema().unwrap(), plan.partitions[0].clone());
    let waiting = source.send(Request::ReadPartition { stream: 0, partition, lane }).unwrap();
    let rows = capture.accept(|| None).and_then(|s| capture.read(s, &schema)).unwrap();
    let Response::Read { rejected, .. } = waiting.wait().unwrap() else { panic!() };
    assert_eq!((rows.len(), rejected.count), (1, 3));
    let kept = kept(&source, dir.path()).unwrap();
    let place = |k: &Kept| (k.source.clone().unwrap(), k.line, k.column.clone().unwrap());
    let at = |row, column: &str| ("t.parquet".to_string(), Some(row), column.to_string());
    let places: Vec<_> = kept.iter().map(place).collect();
    assert_eq!(places, [at(2, "at"), at(3, "at"), at(4, "v")]);
    let raw: Vec<_> = kept.iter().map(|k| k.raw.as_deref().unwrap()).collect();
    let expected = [
        r#"{"id":2,"at":"1969-12-31T23:59:59.999999999","utc":"1970-01-01T00:00:00.000002Z","l":"[NaN]","v":"b"}"#,
        r#"{"id":3,"at":"1970-01-01T00:00:00.000000001","utc":"1970-01-01T00:00:00.000003Z","l":"[2.0]","v":null}"#,
        r#"{"id":4,"at":"1970-01-01T00:00:00.000003","utc":"2026-01-03T18:40:00Z","l":"[3.0]","v":null}"#,
    ];
    assert_eq!(raw, expected);
}
