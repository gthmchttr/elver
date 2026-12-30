//! What the conformance suite cannot know about Parquet and files.

mod common;

use common::{encode, encode_rows, read_files, Parquet};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::buffer::OffsetBuffer;
use elver_sdk::arrow::datatypes as arrow;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, spec, stream as id, Got, Loader};
use elver_testkit::errors::{kept, Kept};
use elver_testkit::files::{self, put, visible};
use elver_testkit::peer::Capture;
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
use std::sync::Arc;
use tempfile::tempdir;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-parquet");

fn start(role: Role, config: Value) -> Result<Client> {
    driver::start(PROGRAM, role, &config, &[])
}

fn read_with(config: Value, stream: &str, partitions: u32, max_rejected: u64) -> Result<Got> {
    driver::read_table(&start(Role::Source, config)?, stream, partitions, max_rejected)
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
        let streams =
            vec![StreamOpen { stream: id("t"), cursor: Some("at".into()), repeats: false }];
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
        let mut got = driver::read_to_end(&source, plan).unwrap().rows;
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
    let got = driver::read_to_end(&source, driver::plan(&source, 0, spec(1)).unwrap()).unwrap();
    assert_eq!(got.rows, micros.map(|m| [int(m)]));
}

fn open_at(source: &Client, cursor: &str) -> Result<CursorBounds> {
    let streams = vec![StreamOpen { stream: id("t"), cursor: Some(cursor.into()), repeats: false }];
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
        let mut rows = driver::read_to_end(&source, plan).unwrap().rows;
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

fn lock_sink(config: &Value, stream: &str, run: &str) -> Result<(Loader, TargetStatus)> {
    Loader::lock(start(Role::Sink, config.clone())?, stream, run)
}

fn load(config: &Value, run: &str, mode: WriteMode, table: &TableDef, rows: &[Row]) -> Result<()> {
    driver::load(start(Role::Sink, config.clone())?, run, mode, table, rows)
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
            let (l, status) = lock_sink(&config, "t", "run").unwrap();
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
    let cases = [("out", json!({})), ("{stream}.parquet", json!({}))];
    files::a_replace_goes_on_after_a_crash(PROGRAM, &Parquet { group: 100_000 }, &cases);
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
        let errors = start(Role::Errors, config.clone()).unwrap();
        let saved = || start(Role::Saved, config);
        let got = files::saved_rows_are_found_again(&errors, saved, &dir, &dir.join(file));
        assert_eq!(got.schema, errors_schema(), "{file}");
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
    driver::open(&source, &[id("t")], None, ReadMode::Table).unwrap();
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
    let mut got = driver::read_to_end(&source, plan).unwrap().rows;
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

// GeoParquet: the geometry column is binary, and the file says what is in it.

fn wkb_point(x: f64, y: f64) -> Vec<u8> {
    let mut held = vec![1, 1, 0, 0, 0];
    held.extend(x.to_le_bytes());
    held.extend(y.to_le_bytes());
    held
}

fn places() -> TableDef {
    table(&[("id", T::Int64), ("geometry", T::Binary)])
}

fn place(id: i64, x: f64, y: f64) -> Row {
    vec![int(id), Cell::Bytes(wkb_point(x, y))]
}

/// The `geo` metadata of a file, as other programs read it.
fn geo_metadata(path: &std::path::Path) -> Option<Value> {
    let file = fs::File::open(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .find(|held| held.key == "geo")
        .map(|held| serde_json::from_str(held.value.as_deref().unwrap()).unwrap())
}

#[test]
fn geometry_files_say_so() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("places.parquet");
    let axis = |name: &str, short: &str, direction: &str| json!({"name": name, "abbreviation": short, "direction": direction, "unit": "degree"});
    let crs = json!({
        "type": "GeographicCRS",
        "name": "ETRS89",
        "datum": {
            "type": "GeodeticReferenceFrame",
            "name": "European Terrestrial Reference System 1989",
            "ellipsoid": {
                "name": "GRS 1980",
                "semi_major_axis": 6378137,
                "inverse_flattening": 298.257222101
            }
        },
        "coordinate_system": {
            "subtype": "ellipsoidal",
            "axis": [axis("Longitude", "lon", "east"), axis("Latitude", "lat", "north")]
        }
    });
    let config = json!({"path": path, "geometry": "geometry", "crs": crs});
    let rows = vec![place(1, 1.5, 52.0), place(2, -0.12, 51.5), vec![int(3), Cell::Null]];
    load(&config, "run", WriteMode::Replace, &places(), &rows).unwrap();
    assert_eq!(
        geo_metadata(&path),
        Some(json!({
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {"geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": crs,
                "bbox": [-0.12, 51.5, 1.5, 52.0],
            }},
        }))
    );
    // And it loads back as the binary it is.
    let got = read_with(json!({"path": path}), "places", 1, 0).unwrap();
    assert_eq!(got.schema.fields[1].ty, T::Binary);
    assert_eq!(got.rows, rows);

    // Without the setting, nothing is claimed.
    let plain = dir.path().join("plain.parquet");
    load(&json!({"path": plain}), "run", WriteMode::Replace, &places(), &rows).unwrap();
    assert_eq!(geo_metadata(&plain), None);
}

#[test]
fn geometry_chunks_join_into_one_box() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("{stream}.parquet");
    let config = json!({"path": path, "geometry": "geometry"});
    let (l, status) = lock_sink(&config, "t", "run").unwrap();
    l.prepare(&places(), WriteMode::Replace, &status).unwrap();
    l.write(&places(), 0, &[place(1, 0.0, 0.0)]).unwrap();
    l.commit(0, false, 1).unwrap();
    l.write(&places(), 1, &[place(2, 10.0, -5.0)]).unwrap();
    l.commit(1, true, 1).unwrap();
    let held = geo_metadata(&dir.path().join("t.parquet")).unwrap();
    assert_eq!(held["columns"]["geometry"]["bbox"], json!([0.0, -5.0, 10.0, 0.0]));
    assert!(held["columns"]["geometry"].get("crs").is_none());
}

#[test]
fn geometry_mistakes_are_refused() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    // Settings that do not fit together.
    for settings in [
        json!({"crs": {"type": "GeographicCRS"}}),
        json!({"geometry": "geometry", "crs": "EPSG:4326"}),
        json!({"geometry": ""}),
        json!({"geometry": "geometry", "crs": {"id": {"authority": "EPSG", "code": 4326}}}),
        json!({"geometry": "geometry", "crs": {"name": "mine"}}),
        json!({"geometry": "geometry", "crs": {"type": "GeographicCRS", "name": "WGS 84"}}),
        json!({"geometry": "geometry", "crs": {"type": "ProjectedCRS", "name": "OSGB36"}}),
    ] {
        let mut config = json!({"path": path});
        config.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
        assert!(start(Role::Sink, config).is_err(), "{settings}");
    }
    // A column that is not there, or not binary.
    for (geometry, table) in [("where", places()), ("id", places())] {
        let config = json!({"path": path, "geometry": geometry});
        let refused = load(&config, "run", WriteMode::Replace, &table, &[place(1, 0.0, 0.0)]);
        assert_eq!(refused.err().unwrap().class, ErrorClass::Config, "{geometry}");
    }
    // A value that is not a geometry at all.
    let config = json!({"path": path, "geometry": "geometry"});
    let rows = vec![vec![int(1), Cell::Bytes(b"POINT (1 2)".to_vec())]];
    let refused = load(&config, "run", WriteMode::Replace, &places(), &rows).err().unwrap();
    assert_eq!(refused.class, ErrorClass::BadData);
    assert!(refused.message.contains("not a WKB geometry"), "{refused}");
    assert!(!path.exists());
}

/// What a file says about its geometries is for others, so no such claim stops a load.
#[test]
fn any_geo_metadata_loads() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let shape = Arc::new(BinaryArray::from(vec![b"any".as_slice()])) as ArrayRef;
    let batch = RecordBatch::try_from_iter_with_nullable(vec![("shape", shape, true)]).unwrap();
    for geo in [
        r#"{"version":"1.1.0","primary_column":"shape","columns":{"shape":{"encoding":"polygon"}}}"#,
        "?",
    ] {
        let says = parquet::file::metadata::KeyValue::new("geo".into(), geo.to_string());
        let properties =
            WriterProperties::builder().set_key_value_metadata(Some(vec![says])).build();
        let mut out = vec![];
        let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        put(&path, &out).unwrap();
        assert_eq!(read_with(json!({"path": path}), "t", 1, 0).unwrap().rows.len(), 1, "{geo}");
    }
}

/// A GeoParquet file written by pyarrow 27.0.0, with geo metadata as GeoPandas writes it:
/// two points, a polygon and a null, in EPSG:4326. It loads as binary, unchanged.
#[test]
fn geoparquet_from_pyarrow() {
    const HELD: &str = concat!(
        "5041523115041540153c4c1508150012000028b52ffd2020ad0000700100020003000400000000000000035402000301",
        "1506150c150c5c150815001508151015041500121c180804000000000000001808010000000000000016002808040000",
        "000000000018080100000000000000111100000008010203e40015041528153a4c1508150012000028b52ffd2014a100",
        "0001000000610100000062010000006301000000641506150c150c5c150815001508151015041500121c360028016418",
        "0161111100000008010203e400150415860215a4014c1506150012000028b52ffd20834d0200b40215000000010100f8",
        "3f004a40b81e85eb51b8bebfc049404d030000000100000004494000004900804a49400d00a00030100c06b2ac24002d",
        "e518e4ec03160182f32c0cee2080111506150c150c5c150815021508151015041500121c3602284d0103000000010000",
        "000400000000000000000000000000000000004940000000000000004000000000000049400000000000000040000000",
        "0000804a400000000000000000000000000000494018150101000000000000000000f83f0000000000004a4011110000",
        "000307020324001504194c35001806736368656d61150600150425021802696400150c250218046e616d6525004c1c00",
        "0000150c2502180867656f6d65747279001608191c193c26001c150419350006101918026964150c160816f00116ec01",
        "266026081c18080400000000000000180801000000000000001600280804000000000000001808010000000000000011",
        "1100192c15041500150200150015101502003c29061926000800000026001c150c19350006101918046e616d65150c16",
        "0816940116a60126ca0226f4011c3600280164180161111100192c15041500150200150015101502003c160819061926",
        "000800000026001c150c193500061019180867656f6d65747279150c160816b60416d40326de04269a031c3602284d01",
        "030000000100000004000000000000000000000000000000000049400000000000000040000000000000494000000000",
        "000000400000000000804a400000000000000000000000000000494018150101000000000000000000f83f0000000000",
        "004a40111100192c15041500150200150015101502003c16ee0119061926020600000016ba071608260816e60600192c",
        "180367656f18ca027b2276657273696f6e223a2022312e312e30222c20227072696d6172795f636f6c756d6e223a2022",
        "67656f6d65747279222c2022636f6c756d6e73223a207b2267656f6d65747279223a207b22656e636f64696e67223a20",
        "22574b42222c202267656f6d657472795f7479706573223a205b22506f696e74222c2022506f6c79676f6e225d2c2022",
        "637273223a207b2224736368656d61223a202268747470733a2f2f70726f6a2e6f72672f736368656d61732f76302e37",
        "2f70726f6a6a736f6e2e736368656d612e6a736f6e222c202274797065223a202247656f67726170686963435253222c",
        "20226e616d65223a2022574753203834222c20226964223a207b22617574686f72697479223a202245505347222c2022",
        "636f6465223a20343332367d7d2c202262626f78223a205b2d302e31322c2035302e302c20322e302c2035332e305d7d",
        "7d7d00180c4152524f573a736368656d6118ac062f2f2f2f2f31674341414151414141414141414b4141344142674146",
        "41416741436741414141414242414151414141414141414b414177414141414541416741436741414148774241414145",
        "4141414141514141414177414141414941417741424141494141674141414259415141414241414141456f4241414237",
        "496e5a6c636e4e70623234694f6941694d5334784c6a41694c43416963484a70625746796556396a6232783162573469",
        "4f6941695a32567662575630636e6b694c434169593239736457317563794936494873695a32567662575630636e6b69",
        "4f694237496d56755932396b6157356e496a6f67496c644c5169497349434a6e5a5739745a585279655639306558426c",
        "637949364946736955473970626e51694c434169554739736557647662694a644c43416959334a7a496a6f676579496b",
        "63324e6f5a573168496a6f67496d68306448427a4f69387663484a7661693576636d637663324e6f5a57316863793932",
        "4d4334334c33427962327071633239754c6e4e6a61475674595335716332397549697767496e5235634755694f694169",
        "523256765a334a686347687059304e535579497349434a755957316c496a6f67496c6448557941344e43497349434a70",
        "5a43493649487369595856306147397961585235496a6f67496b5651553063694c4341695932396b5a5349364944517a",
        "4d6a5a3966537767496d4a69623367694f6942624c5441754d544973494455774c6a4173494449754d4377674e544d75",
        "4d4631396658304141414d414141426e5a5738414177414141485141414141304141414142414141414b6a2f2f2f3841",
        "414145454541414141427741414141454141414141414141414167414141426e5a5739745a5852796551414141414459",
        "2f2f2f2f31502f2f2f774141415155514141414148414141414151414141414141414141424141414147356862575541",
        "414141414241414541415141414141514142514143414147414163414441414141424141454141414141414141514951",
        "41414141484141414141514141414141414141414167414141476c6b4141414941417741434141484141674141414141",
        "4141414251414141414141414141413d001820706172717565742d6370702d6172726f772076657273696f6e2032372e",
        "302e30193c1c00001c00001c0000006806000050415231"
    );
    let bytes: Vec<u8> = (0..HELD.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&HELD[i..i + 2], 16).unwrap())
        .collect();
    let dir = tempdir().unwrap();
    let path = dir.path().join("places.parquet");
    put(&path, &bytes).unwrap();
    let held = geo_metadata(&path).unwrap();
    assert_eq!(held["primary_column"], "geometry");
    assert_eq!(held["columns"]["geometry"]["bbox"], json!([-0.12, 50.0, 2.0, 53.0]));
    let got = read_with(json!({"path": path}), "places", 1, 0).unwrap();
    assert_eq!(got.schema.fields[2].ty, T::Binary);
    assert_eq!(got.rows.len(), 4);
    assert_eq!(got.rows[0][2], Cell::Bytes(wkb_point(1.5, 52.0)));
    assert_eq!(got.rows[3][2], Cell::Null);
}

/// A file may ask for its values back in a dictionary, whatever their type.
#[test]
fn dictionaries_of_times_respect_nanoseconds() {
    let keys = Int32Array::from(vec![Some(0), Some(1), None]);
    let at = TimestampNanosecondArray::from(vec![1_000, 1_001]);
    let at = || -> ArrayRef { Arc::new(DictionaryArray::new(keys.clone(), Arc::new(at.clone()))) };
    let refused = read_columns(vec![("at", at())], json!({}), 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::BadRows, "{refused}");
    let got = read_columns(vec![("at", at())], json!({"nanoseconds": "cut"}), 0).unwrap();
    assert_eq!(got.rows, [vec![int(1)], vec![int(1)], vec![Cell::Null]]);
}

/// Bytes inside a list are written as `\x` and hex, as JSON writes a backslash.
#[test]
fn bytes_in_nested_columns() {
    let names = BinaryArray::from_vec(vec![b"\x00\xff"]);
    let item = Arc::new(arrow::Field::new("item", arrow::DataType::Binary, true));
    let lists = ListArray::new(item, OffsetBuffer::from_lengths([1]), Arc::new(names), None);
    let got = read_columns(vec![("l", Arc::new(lists))], json!({}), 0).unwrap();
    assert_eq!(got.rows, [vec![t(r#"["\\x00ff"]"#)]]);
}
