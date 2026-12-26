//! What the conformance suite cannot know about Parquet and files.

mod common;

use common::{encode, encode_rows, put, read_files, visible};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::buffer::OffsetBuffer;
use elver_sdk::arrow::datatypes as arrow;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::errors::{keep, kept, Kept};
use elver_testkit::lock;
use elver_testkit::lookup;
use elver_testkit::peer::{Capture, Feed};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::data_type::{Int96, Int96Type};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tempfile::{tempdir, TempDir};
use ColumnType as T;

fn start(role: Role, config: Value) -> Result<Client> {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-parquet"));
    let client = Client::spawn(command, Duration::from_secs(20))?;
    client.call(Request::Configure { role, config, streams: vec![] })?;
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
    let columns = columns.into_iter().map(|(name, array)| (name, array, true));
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    put(&path, &encode(&[batch], 1000)?)?;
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

/// A column of texts that the file says are something else.
fn labelled(name: &str, label: &str, values: &[&str]) -> RecordBatch {
    let metadata: HashMap<_, _> = [("ARROW:extension:name".to_string(), label.to_string())].into();
    let field = arrow::Field::new(name, arrow::DataType::Utf8, true).with_metadata(metadata);
    let schema = Arc::new(arrow::Schema::new(vec![field]));
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(values.to_vec()))]).unwrap()
}

/// Types that Elver has no name for, but other programs write.
#[test]
fn types_of_other_programs() {
    let wide = arrow::i256::from_i128(-12_345_678);
    let decimals = Decimal256Array::from(vec![wide]).with_precision_and_scale(50, 3).unwrap();
    let shared: DictionaryArray<arrow::Int32Type> = vec!["again"].into_iter().collect();
    let shown = TimestampMillisecondArray::from(vec![-1]).with_timezone("+05:30");
    let kinds: Vec<(ArrayRef, T, Cell)> = vec![
        (Arc::new(Int8Array::from(vec![-128])), T::Int16, int(-128)),
        (Arc::new(UInt8Array::from(vec![255])), T::Int16, int(255)),
        (Arc::new(UInt16Array::from(vec![65_535])), T::Int32, int(65_535)),
        (Arc::new(UInt32Array::from(vec![u32::MAX])), T::Int64, int(u32::MAX.into())),
        (
            Arc::new(UInt64Array::from(vec![u64::MAX])),
            T::Decimal { precision: 20, scale: 0 },
            Cell::decimal(u64::MAX.into()),
        ),
        (Arc::new(decimals), T::NumericText, t("-12345.678")),
        (Arc::new(LargeStringArray::from(vec!["large"])), T::Text, t("large")),
        (Arc::new(StringViewArray::from(vec!["view"])), T::Text, t("view")),
        (Arc::new(shared), T::Text, t("again")),
        (
            Arc::new(LargeBinaryArray::from(vec![&b"\0\xff"[..]])),
            T::Binary,
            Cell::Bytes(vec![0, 255]),
        ),
        (Arc::new(Time32SecondArray::from(vec![61])), T::Time, int(61_000_000)),
        (Arc::new(Time32MillisecondArray::from(vec![61])), T::Time, int(61_000)),
        (
            Arc::new(TimestampSecondArray::from(vec![-1])),
            T::Timestamp { utc: false },
            int(-1_000_000),
        ),
        (Arc::new(shown), T::Timestamp { utc: true }, int(-1000)),
        (Arc::new(NullArray::new(1)), T::Text, Cell::Null),
    ];
    for (array, ty, cell) in kinds {
        let what = array.data_type().clone();
        let got = read_columns(vec![("c", array)], json!({}), 0);
        let got = got.unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!((&got.schema.fields[0].ty, &got.rows[0][0]), (&ty, &cell), "{what}");
    }
}

/// Values outside of what a lane can carry are bad rows, not other values.
#[test]
fn times_that_are_too_large() {
    let times = TimestampMillisecondArray::from(vec![0, i64::MAX, i64::MIN]);
    let got = read_columns(vec![("at", Arc::new(times))], json!({}), 2).unwrap();
    assert_eq!((got.rows, got.rejected.count), (vec![vec![int(0)]], 2));
    let sample = &got.rejected.samples[0];
    assert!(sample.contains("row 2, column \"at\": a value that is too large"), "{sample}");
}

#[test]
fn times_of_day_finer_than_microseconds() {
    let read = |how: &str, rejected| {
        let times = Time64NanosecondArray::from(vec![1000, 1999]);
        read_columns(vec![("at", Arc::new(times))], json!({"nanoseconds": how}), rejected).unwrap()
    };
    let some = read("error", 1);
    assert_eq!((some.rows, some.rejected.count), (vec![vec![int(1)]], 1));
    assert_eq!(read("cut", 0).rows, [[int(1)], [int(1)]]);
    let text = read("text", 0).rows;
    assert_eq!(text, [[t("00:00:00.000001")], [t("00:00:00.000001999")]]);
}

/// The zone a file prefers says how to show a time, not when it was.
#[test]
fn fine_times_with_a_zone_are_shown_in_utc() {
    let times = TimestampNanosecondArray::from(vec![1]).with_timezone("+05:30");
    let settings = json!({"nanoseconds": "text"});
    let got = read_columns(vec![("at", Arc::new(times))], settings, 0).unwrap();
    assert_eq!(got.rows, [[t("1970-01-01T00:00:00.000000001Z")]]);
}

fn json_of(got: &Got) -> Vec<Value> {
    let parse = |row: &Row| match &row[0] {
        Cell::Text(text) => serde_json::from_str(text).unwrap_or_else(|e| panic!("{text}: {e}")),
        Cell::Null => Value::String("no value".into()),
        other => panic!("{other:?}"),
    };
    got.rows.iter().map(parse).collect()
}

#[test]
fn structs_are_json_objects() {
    let field =
        |name: &str, a: &ArrayRef| Arc::new(arrow::Field::new(name, a.data_type().clone(), true));
    let amount = Decimal128Array::from(vec![Some(-105), None, Some(0)]);
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("say \"hi\"", Arc::new(StringArray::from(vec![Some("a\n\"b\""), None, Some("")]))),
        ("flag", Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)]))),
        ("amount", Arc::new(amount.with_precision_and_scale(5, 2).unwrap())),
        ("day", Arc::new(Date32Array::from(vec![Some(0), None, Some(1)]))),
        ("at", Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None, Some(0)]))),
        ("small", Arc::new(Float32Array::from(vec![Some(0.5), None, Some(-1.0)]))),
    ];
    let fields = columns.iter().map(|(n, a)| field(n, a)).collect::<Vec<_>>();
    let arrays = columns.into_iter().map(|(_, a)| a).collect();
    let inner = StructArray::new(fields.into(), arrays, Some(vec![true, true, false].into()));
    let inner: ArrayRef = Arc::new(inner);
    let outer = StructArray::from(vec![(field("in", &inner), inner)]);
    let got = read_columns(vec![("s", Arc::new(outer))], json!({}), 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Json);
    let nothing = json!({
        "say \"hi\"": null, "flag": null, "amount": null, "day": null, "at": null, "small": null,
    });
    let first = json!({
        "say \"hi\"": "a\n\"b\"",
        "flag": true,
        "amount": -1.05,
        "day": "1970-01-01",
        "at": "1970-01-01T00:00:00.000001",
        "small": 0.5,
    });
    assert_eq!(json_of(&got), [json!({"in": first}), json!({"in": nothing}), json!({"in": null})]);
    // Not a double on the way: the digits are those of the file.
    assert!(matches!(&got.rows[0][0], Cell::Text(text) if text.contains(":-1.05,")));
}

#[test]
fn maps_are_json_objects() {
    let mut map = MapBuilder::new(None, Int32Builder::new(), Float32Builder::new());
    for entries in [&[(1, 0.5), (-2, 1.0)][..], &[], &[(3, f32::INFINITY)]] {
        for (key, value) in entries {
            map.keys().append_value(*key);
            map.values().append_value(*value);
        }
        map.append(true).unwrap();
    }
    map.append(false).unwrap();
    let got = read_columns(vec![("m", Arc::new(map.finish()))], json!({}), 1).unwrap();
    assert_eq!(json_of(&got), [json!({"1": 0.5, "-2": 1.0}), json!({}), json!("no value")]);
    assert!(got.rejected.samples[0].contains("row 3, column \"m\""), "{:?}", got.rejected);

    let mut map =
        MapBuilder::new(None, StringBuilder::new(), ListBuilder::new(Int64Builder::new()));
    map.keys().append_value("a\"b");
    map.values().append_value([Some(1), None]);
    map.keys().append_value("none");
    map.values().append_null();
    map.append(true).unwrap();
    let got = read_columns(vec![("m", Arc::new(map.finish()))], json!({}), 0).unwrap();
    assert_eq!(json_of(&got), [json!({"a\"b": [1, null], "none": null})]);
}

/// Times too fine for Elver do not get past the check by being inside a list.
#[test]
fn fine_times_inside_a_list() {
    let read = |how: &str| {
        let times = TimestampNanosecondArray::from(vec![1000, 1]);
        let item = arrow::Field::new("item", times.data_type().clone(), true);
        let offsets = OffsetBuffer::from_lengths([1, 1]);
        let list = ListArray::new(Arc::new(item), offsets, Arc::new(times), None);
        read_columns(vec![("l", Arc::new(list))], json!({"nanoseconds": how}), 1).unwrap()
    };
    let got = read("error");
    assert_eq!(json_of(&got), [json!(["1970-01-01T00:00:00.000001"])]);
    assert!(got.rejected.samples[0].contains("row 2, column \"l\""), "{:?}", got.rejected);
    assert_eq!(json_of(&read("text"))[1], json!(["1970-01-01T00:00:00.000000001"]));
}

/// A file made without Arrow, from the description of its columns.
fn plain_file(message: &str, days: &[u32]) -> Vec<u8> {
    let schema = Arc::new(parse_message_type(message).unwrap());
    let mut out = vec![];
    let mut writer = SerializedFileWriter::new(&mut out, schema, Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    while let Some(mut column) = group.next_column().unwrap() {
        let time = |day: &u32| {
            let mut time = Int96::new();
            time.set_data(1999, 0, *day);
            time
        };
        let times: Vec<_> = days.iter().map(time).collect();
        column.typed::<Int96Type>().write_batch(&times, None, None).unwrap();
        column.close().unwrap();
    }
    group.close().unwrap();
    writer.close().unwrap();
    out
}

/// Old programs write times that a count of nanoseconds cannot hold.
#[test]
fn old_times() {
    // Julian days: the first of the year 1, 1970 and 9999.
    let days = [1_721_426, 2_440_588, 5_373_120];
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    put(&path, &plain_file("message m { required int96 at; }", &days)).unwrap();
    let source = start(Role::Source, json!({"path": path})).unwrap();
    let day = 86_400_000_000i64;
    let micros = days.map(|d| (i64::from(d) - 2_440_588) * day + 1);
    let bounds = open_at(&source, "at").unwrap();
    // Nothing in the file is a reliable statement about them, so they are read.
    let max = CursorValue::TimestampMicros { micros: micros[2], utc: false };
    assert_eq!((bounds.max, bounds.has_nulls), (Some(max), false));
    let got = read(&source, plan(&source, 1, 0).unwrap()).unwrap();
    assert_eq!(got.rows, micros.map(|m| [int(m)]));
}

fn open_at(source: &Client, cursor: &str) -> Result<CursorBounds> {
    let streams = vec![StreamOpen { stream: id("t"), cursor: Some(cursor.into()) }];
    match source.call(Request::OpenRead(OpenSpec { streams, mode: ReadMode::Table }))? {
        Response::ReadOpened(opened) => Ok(opened.cursors[0].clone().unwrap()),
        other => panic!("{other:?}"),
    }
}

#[test]
fn columns_that_cannot_be_told_apart() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let message = "message m { required int96 a; required int96 a; }";
    put(&path, &plain_file(message, &[2_440_588])).unwrap();
    let refused = read_with(json!({"path": path}), "t", 1, 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Schema);
    assert!(refused.message.contains("t.parquet: two columns are named \"a\""), "{refused}");
}

/// Only some files have finer times, but the column has one type.
#[test]
fn times_and_text_of_times_are_text() {
    let dir = tempdir().unwrap();
    let add = |name: &str, array: ArrayRef| {
        let batch = RecordBatch::try_from_iter([("at", array)]).unwrap();
        put(&dir.path().join("t").join(name), &encode(&[batch], 10).unwrap()).unwrap();
    };
    add("1.parquet", Arc::new(TimestampNanosecondArray::from(vec![1])));
    add("2.parquet", Arc::new(TimestampMicrosecondArray::from(vec![1])));
    let config = |how: &str| json!({"path": dir.path(), "nanoseconds": how});
    let mut got = read_with(config("text"), "t", 1, 0).unwrap();
    got.rows.sort();
    assert_eq!(got.schema.fields[0].ty, T::Text);
    let times = ["1970-01-01T00:00:00.000000001", "1970-01-01T00:00:00.000001"];
    assert_eq!(got.rows, times.map(|v| [t(v)]));
    assert_eq!(read_with(config("cut"), "t", 1, 0).unwrap().rows, [[int(0)], [int(1)]]);
}

/// A stream may have more files than a process may have open.
#[test]
fn more_files_than_are_kept_open() {
    let dir = tempdir().unwrap();
    let folder = dir.path().join("t");
    fs::create_dir(&folder).unwrap();
    for i in 0..elver_files::open::HELD as i64 + 20 {
        let file = encode_rows(&pairs(), &[pair(i, "v")], 10).unwrap();
        fs::write(folder.join(format!("{i}.parquet")), file).unwrap();
    }
    let mut got = read_with(json!({"path": dir.path()}), "t", 3, 0).unwrap().rows;
    got.sort();
    let all: Vec<_> = (0..elver_files::open::HELD as i64 + 20).map(|i| pair(i, "v")).collect();
    assert_eq!(got, all);
}

#[test]
fn keys_must_be_columns() {
    let dir = tempdir().unwrap();
    let add = |name: &str, columns: &[(&str, T)], row: Row| {
        let file = encode_rows(&table(columns), &[row], 10).unwrap();
        put(&dir.path().join(name), &file).unwrap();
    };
    let discover = |settings: Value| {
        let mut config = json!({"path": dir.path()});
        config.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
        match start(Role::Source, config)?.call(Request::Discover)? {
            Response::Streams { streams } => Ok(streams),
            other => panic!("{other:?}"),
        }
    };
    let refused = |settings: Value| -> Error { discover(settings).expect_err("refused") };
    fs::create_dir(dir.path().join("empty")).unwrap();
    let nothing = refused(json!({}));
    assert!(nothing.message.starts_with("no Parquet files found at"), "{nothing}");

    add("a/1.parquet", &[("id", T::Int64), ("v", T::Text)], vec![int(1), t("x")]);
    add("b/1.parquet", &[("w", T::Text)], vec![t("y")]);
    let keys: Vec<_> =
        discover(json!({"key": "id"})).unwrap().into_iter().map(|s| s.primary_key).collect();
    assert_eq!(keys, [vec!["id".to_string()], vec![]]);
    for (key, why) in [
        (json!("ID"), "key names \"ID\", which no stream has"),
        (json!({"b": "id"}), "stream \"b\" has no column \"id\"; it has w"),
        (json!({"c": "id"}), "the streams are a, b"),
    ] {
        let refused = refused(json!({"key": key}));
        assert_eq!(refused.class, ErrorClass::Config);
        assert!(refused.message.contains(why), "{refused}");
    }
    // Each file must have the key, or its rows would have none.
    add("a/2.parquet", &[("v", T::Text)], vec![t("z")]);
    let missing = refused(json!({"key": {"a": "id"}}));
    assert_eq!(missing.class, ErrorClass::Schema);
    assert!(missing.message.contains("a/2.parquet: no key column \"id\""), "{missing}");
}

/// Statistics are optional. Without them, the same rows are found by reading.
#[test]
fn windows_without_statistics() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let batch = |at: Vec<Option<i64>>| {
        let ids = Int64Array::from_iter_values(0..at.len() as i64);
        let columns: Vec<(&str, ArrayRef)> =
            vec![("id", Arc::new(ids)), ("at", Arc::new(Int64Array::from(at)))];
        RecordBatch::try_from_iter(columns).unwrap()
    };
    let batch = batch(vec![Some(3), None, Some(9), Some(5), Some(7)]);
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    put(&path, &file).unwrap();
    let source = start(Role::Source, json!({"path": path})).unwrap();
    let bounds = open_at(&source, "at").unwrap();
    assert_eq!((bounds.max, bounds.has_nulls), (Some(CursorValue::Int(9)), true));
    let spec = |cursor: &str, value, include_nulls| ReadSpec {
        // The cursor itself is not asked for.
        columns: Some(vec!["id".into()]),
        window: Some(Window {
            cursor: cursor.into(),
            lower: Some(Bound { value, inclusive: false }),
            upper: Some(Bound { value: CursorValue::Int(8), inclusive: true }),
            include_nulls,
        }),
        target_partitions: 1,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    };
    let rows = |include_nulls| {
        let spec = spec("at", CursorValue::Int(3), include_nulls);
        let response = source.call(Request::PlanRead { stream: 0, spec }).unwrap();
        let Response::ReadPlan(plan) = response else { panic!() };
        let mut rows = read(&source, plan).unwrap().rows;
        rows.sort();
        rows
    };
    assert_eq!(rows(true), [[int(1)], [int(3)], [int(4)]]);
    let source = start(Role::Source, json!({"path": path})).unwrap();
    open_at(&source, "at").unwrap();
    for (spec, why) in [
        (spec("at", CursorValue::Text("3".into()), false), "the saved cursor does not match"),
        (spec("gone", CursorValue::Int(3), false), "there is no column \"gone\""),
    ] {
        let refused = source.call(Request::PlanRead { stream: 0, spec }).unwrap_err();
        assert!(refused.message.contains(why), "{refused}");
    }
}

#[test]
fn columns_that_cannot_be_a_cursor() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let open = |batch: RecordBatch| {
        put(&path, &encode(&[batch], 10).unwrap()).unwrap();
        open_at(&start(Role::Source, json!({"path": path})).unwrap(), "c")
    };
    let column = |array: ArrayRef| open(RecordBatch::try_from_iter([("c", array)]).unwrap());
    let double = column(Arc::new(Float64Array::from(vec![1.0]))).unwrap_err();
    assert!(double.message.contains("column \"c\": a double cannot be a cursor"), "{double}");
    let flag = column(Arc::new(BooleanArray::from(vec![true]))).unwrap_err();
    assert!(flag.message.contains("a cursor must be a whole number"), "{flag}");
    // By its value, not by its text.
    let numbers = open(labelled("c", "elver.numeric", &["9", "10.50", "1"])).unwrap();
    assert_eq!(numbers.max, Some(CursorValue::Decimal("10.5".into())));
    let words = open(labelled("c", "elver.numeric", &["9", "ten"])).unwrap_err();
    assert_eq!(words.class, ErrorClass::BadData);
    assert!(words.message.contains("a value is not a number"), "{words}");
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
        ("gzip", Compression::GZIP(Default::default())),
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

/// Bad rows have a place of their own, wherever the data goes, and can be read from there.
#[test]
fn saved_rows_are_found_again() {
    let dir = tempdir().unwrap();
    for (path, file) in [
        ("out", "out/t_errors/t_errors-000001.parquet"),
        ("{stream}.parquet", "t_errors.parquet"),
        ("one.parquet", "t_errors.parquet"),
    ] {
        let dir = dir.path().join(path.replace(['{', '}'], ""));
        fs::create_dir(&dir).unwrap();
        let config = json!({"path": dir.join(path), "compression": "gzip"});
        let row = keep(&start(Role::Errors, config.clone()).unwrap(), &dir, "t_errors").unwrap();
        assert!(dir.join(file).exists(), "{file}");

        let saved = start(Role::Saved, config).unwrap();
        open(&saved, "t_errors", ReadMode::Table).unwrap();
        let got = read(&saved, plan(&saved, 1, 0).unwrap()).unwrap();
        assert_eq!((got.schema, got.rows), (errors_schema(), vec![row]), "{file}");
    }
}

#[test]
fn settings_are_checked() {
    let dir = tempdir().unwrap();
    for (role, path, settings, part) in [
        (Role::Source, "x", json!({"nanoseconds": "round"}), "nanoseconds"),
        (Role::Source, "x", json!({"types": {"a": "int"}}), "types"),
        (Role::Sink, "x.parquet.gz", json!({}), "inside the file"),
        (Role::Sink, "x-{stream}.dat", json!({}), ".parquet"),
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

/// The day is only in the names of folders, and those outside the window are not read.
#[test]
fn windows_use_folders() {
    let dir = tempdir().unwrap();
    let table = table(&[("id", T::Int64)]);
    for day in 1..=3 {
        let mut file = encode_rows(&table, &[vec![int(day)]], 10).unwrap();
        if day == 1 {
            // Broken, so whoever reads it fails.
            file[4..12].fill(0xff);
        }
        put(&dir.path().join(format!("t/day=2026-01-0{day}/a.parquet")), &file).unwrap();
    }
    let source = start(Role::Source, json!({"path": dir.path().join("t")})).unwrap();
    let max = open_at(&source, "day").unwrap().max.unwrap();
    let CursorValue::Date(last) = max else { panic!("{max:?}") };
    let spec = ReadSpec {
        columns: None,
        window: Some(Window {
            cursor: "day".into(),
            lower: Some(Bound { value: CursorValue::Date(last - 2), inclusive: false }),
            upper: Some(Bound { value: CursorValue::Date(last), inclusive: true }),
            include_nulls: false,
        }),
        target_partitions: 2,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    };
    let request = Request::PlanRead { stream: 0, spec };
    let Response::ReadPlan(plan) = source.call(request).unwrap() else { panic!() };
    let mut got = read(&source, plan).unwrap().rows;
    got.sort_by(|a, b| a[0].order(&b[0]));
    assert_eq!(got, [[int(2), int(i64::from(last) - 1)], [int(3), int(last.into())]]);
}

#[test]
fn rows_go_into_folders_and_come_back() {
    let dir = tempdir().unwrap();
    let table = table(&[("place", T::Text), ("n", T::Int64)]);
    let rows: Vec<Row> =
        (0..50).map(|n| vec![t(["a", "b c", "ü/"][n % 3]), int(n as i64)]).collect();
    let config = json!({"path": dir.path(), "partition_by": "place", "max_file_rows": 10});
    load(&config, "a", WriteMode::Append, &table, &rows).unwrap();
    let source = json!({"path": dir.path().join("t")});
    let got = read_with(source, "t", 4, 0).unwrap();
    let mut back: Vec<Row> = got.rows.iter().map(|r| vec![r[1].clone(), r[0].clone()]).collect();
    back.sort_by(|a, b| a[1].order(&b[1]));
    assert_eq!(back, rows);
    assert_eq!(fs::read_dir(dir.path().join("t/place=a")).unwrap().count(), 2);
}
