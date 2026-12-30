//! What the conformance suite cannot know about Arrow IPC and files.

mod common;

use common::{batches, encode, encode_as, encode_rows, read_files};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::buffer::OffsetBuffer;
use elver_sdk::arrow::datatypes as arrow;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Got};
use elver_testkit::files::{put, visible};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use tempfile::tempdir;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-arrow");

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

fn table(columns: &[(&str, T)]) -> TableDef {
    TableDef::new("t", columns, &[])
}

/// One file with these columns, read with these settings on top of its path.
fn read_columns(columns: Vec<(&str, ArrayRef)>, settings: Value, rejected: u64) -> Result<Got> {
    let dir = tempdir()?;
    let path = dir.path().join("t.arrow");
    let columns = columns.into_iter().map(|(name, array)| (name, array, true));
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    put(&path, &encode(&[batch], 1000)?)?;
    let mut config = json!({"path": path});
    config.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
    read_with(config, "t", 1, rejected)
}

fn read_bytes(bytes: &[u8], name: &str) -> Result<Got> {
    let dir = tempdir()?;
    let path = dir.path().join(name);
    put(&path, bytes)?;
    let stream = name.split('.').next().unwrap();
    read_with(json!({"path": path}), stream, 2, 0)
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
    assert!(refused.message.starts_with("t.arrow, row 2, column \"at\""), "{refused}");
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

/// Files of one stream may differ, as long as one type holds all their values, and the two
/// formats may be mixed in one stream.
#[test]
fn files_with_other_columns() {
    let dir = tempdir().unwrap();
    let add = |name: &str, columns: &[(&str, T)], row: Row, file: bool| {
        let mut table = table(columns);
        table.schema.fields.iter_mut().for_each(|f| f.nullable = false);
        let batch = elver_testkit::data::to_batch(&table.schema, &[row]).unwrap();
        let path = dir.path().join("t").join(name);
        put(&path, &encode_as(&[batch], 10, file, None).unwrap()).unwrap();
    };
    let config = || json!({"path": dir.path()});
    add("1.arrow", &[("a", T::Int32), ("b", T::Text)], vec![int(1), t("x")], true);
    add("2.ipc", &[("c", T::Date), ("a", T::Int64)], vec![int(3), int(2)], false);
    let got = read_with(config(), "t", 1, 0).unwrap();
    let mut rows = got.rows;
    rows.sort();
    assert_eq!(rows, [vec![int(1), t("x"), Cell::Null], vec![int(2), Cell::Null, int(3)]]);
    let fields: Vec<_> =
        got.schema.fields.iter().map(|f| (&f.name[..], f.ty.clone(), f.nullable)).collect();
    assert_eq!(fields, [("a", T::Int64, false), ("b", T::Text, true), ("c", T::Date, true)]);

    add("3.feather", &[("a", T::Text)], vec![t("7")], true);
    let refused = read_with(config(), "t", 1, 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Schema);
    assert!(refused.message.contains("t/3.feather: column \"a\""), "{refused}");
}

/// Both formats, with each compression, are read; what the sink writes in each is read back by
/// the library's own readers.
#[test]
fn formats_and_compressions() {
    let table = table(&[("id", T::Int64), ("name", T::Text)]);
    let rows: Vec<Row> = (0..50).map(|i| vec![int(i), t(&format!("name {i}"))]).collect();
    let batch = elver_testkit::data::to_batch(&table.schema, &rows).unwrap();
    for file in [true, false] {
        for compression in [
            None,
            Some(::arrow::ipc::CompressionType::LZ4_FRAME),
            Some(::arrow::ipc::CompressionType::ZSTD),
        ] {
            let bytes = encode_as(std::slice::from_ref(&batch), 7, file, compression).unwrap();
            let got = read_bytes(&bytes, if file { "t.arrow" } else { "t.ipc" }).unwrap();
            let mut read = got.rows;
            read.sort();
            assert_eq!(read, rows, "file {file}, {compression:?}");
        }
    }
    for (format, compression) in
        [("file", "lz4"), ("file", "zstd"), ("file", "none"), ("stream", "lz4"), ("stream", "none")]
    {
        let dir = tempdir().unwrap();
        let config = json!({
            "path": dir.path().join("out"),
            "format": format,
            "compression": compression,
            "batch_rows": 7,
        });
        driver::load(start(Role::Sink, config).unwrap(), "run", WriteMode::Replace, &table, &rows)
            .unwrap();
        let files = visible(&dir.path().join("out/t")).unwrap();
        assert_eq!(files.len(), 1);
        let bytes = fs::read(&files[0]).unwrap();
        assert_eq!(bytes.starts_with(b"ARROW1"), format == "file", "{format}");
        let mut read = read_files(&table, &files).unwrap();
        read.sort();
        assert_eq!(read, rows, "{format} {compression}");
        // No batch is larger than batch_rows.
        assert!(batches(bytes).unwrap().iter().all(|b| b.num_rows() <= 7));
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
        (Arc::new(Date64Array::from(vec![86_400_000])), T::Date, int(1)),
        (
            Arc::new(FixedSizeBinaryArray::try_from_iter(vec![vec![1u8, 2]].into_iter()).unwrap()),
            T::Binary,
            Cell::Bytes(vec![1, 2]),
        ),
    ];
    for (array, ty, cell) in kinds {
        let what = array.data_type().clone();
        let got = read_columns(vec![("c", array)], json!({}), 0);
        let got = got.unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!((&got.schema.fields[0].ty, &got.rows[0][0]), (&ty, &cell), "{what}");
    }
    // JSON and exact numbers say so in the schema, and are read back as such.
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.arrow");
    put(&path, &encode(&[labelled("c", "arrow.json", &["{\"a\":1}"])], 10).unwrap()).unwrap();
    let got = read_with(json!({"path": path}), "t", 1, 0).unwrap();
    assert_eq!((got.schema.fields[0].ty.clone(), got.rows), (T::Json, vec![vec![t("{\"a\":1}")]]));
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

/// Batches are shared between lanes, and every row comes once.
#[test]
fn many_batches_are_shared() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.arrow");
    let rows: Vec<Row> = (0..20_000).map(|i| vec![int(i), t(&format!("v{i}"))]).collect();
    let table = table(&[("id", T::Int64), ("v", T::Text)]);
    put(&path, &encode_rows(&table, &rows, 100).unwrap()).unwrap();
    for partitions in [1, 3, 4] {
        let mut got = read_with(json!({"path": path}), "t", partitions, 0).unwrap();
        got.rows.sort();
        assert_eq!(got.rows, rows, "{partitions} partitions");
    }
}

/// A cursor's bounds are found by reading its column, and its window is kept.
#[test]
fn cursor_bounds_and_window() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.arrow");
    let mut rows: Vec<Row> = (0..100).map(|v| vec![int(v)]).collect();
    rows.push(vec![Cell::Null]);
    let table = table(&[("at", T::Int64)]);
    put(&path, &encode_rows(&table, &rows, 10).unwrap()).unwrap();
    let source = start(Role::Source, json!({"path": path})).unwrap();
    let streams =
        vec![StreamOpen { stream: driver::stream("t"), cursor: Some("at".into()), repeats: false }];
    let opened =
        source.call(Request::OpenRead(OpenSpec { streams, mode: ReadMode::Table })).unwrap();
    let Response::ReadOpened(opened) = opened else { panic!() };
    let bounds = opened.cursors[0].clone().unwrap();
    assert!(bounds.has_nulls);
    assert_eq!(bounds.max, Some(CursorValue::Int(99)));
    let window = Window {
        cursor: "at".into(),
        lower: Some(Bound { value: CursorValue::Int(9), inclusive: false }),
        upper: Some(Bound { value: CursorValue::Int(35), inclusive: true }),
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
    let plan = source.call(Request::PlanRead { stream: 0, spec }).unwrap();
    let Response::ReadPlan(plan) = plan else { panic!() };
    let mut got = driver::read_to_end(&source, plan).unwrap().rows;
    got.sort();
    assert_eq!(got, rows[10..36]);
}

/// Files that are not Arrow, or are cut short, fail and say why; nothing is skipped quietly.
#[test]
fn broken_files_fail() {
    let table = table(&[("id", T::Int64)]);
    let rows: Vec<Row> = (0..10).map(|i| vec![int(i)]).collect();
    let file = encode_rows(&table, &rows, 3).unwrap();
    let stream =
        encode_as(&[elver_testkit::data::to_batch(&table.schema, &rows).unwrap()], 3, false, None)
            .unwrap();
    let cases: Vec<(Vec<u8>, &str)> = vec![
        (vec![], "empty"),
        (b"hello, this is not arrow at all".to_vec(), ""),
        (file[..file.len() - 20].to_vec(), ""),
        (file[..40].to_vec(), ""),
        (stream[..stream.len() - 30].to_vec(), ""),
        // Compressed as a whole, as a .gz file would be.
        (vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 3], "compressed as a whole"),
        (vec![0x28, 0xb5, 0x2f, 0xfd, 0, 0], "compressed as a whole"),
    ];
    for (bytes, why) in cases {
        let refused = read_bytes(&bytes, "t.arrow").err().unwrap();
        assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
        assert!(refused.message.contains(why), "{refused} should mention {why:?}");
    }
    // A batch whose body is damaged is found when it is read, not passed over.
    let mut damaged = file.clone();
    let middle = damaged.len() / 2;
    damaged[middle..middle + 8].fill(0xff);
    let refused = read_bytes(&damaged, "t.arrow").err().unwrap();
    assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
}

/// An empty file of batches still has its columns, and a load of no rows writes one.
#[test]
fn no_rows() {
    let table = table(&[("id", T::Int64), ("name", T::Text)]);
    for file in [true, false] {
        let batch = elver_testkit::data::to_batch(&table.schema, &[]).unwrap();
        let bytes = encode_as(&[batch], 10, file, None).unwrap();
        let got = read_bytes(&bytes, "t.arrow").unwrap();
        assert_eq!(got.rows.len(), 0);
        assert_eq!(got.schema.fields.len(), 2);
    }
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path().join("out")});
    driver::load(start(Role::Sink, config).unwrap(), "run", WriteMode::Replace, &table, &[])
        .unwrap();
    let files = visible(&dir.path().join("out/t")).unwrap();
    assert_eq!(read_files(&table, &files).unwrap().len(), 0);
}

/// Settings that cannot work are refused when they are given.
#[test]
fn settings_are_checked() {
    let dir = tempdir().unwrap();
    let cases = [
        (Role::Sink, "x.arrow.gz", json!({}), "inside the file"),
        (Role::Sink, "x.arrow.zst", json!({}), "inside the file"),
        (Role::Sink, "x-{stream}.dat", json!({}), ".arrow"),
        (Role::Sink, "x", json!({"compression": "rar"}), "compression"),
        (Role::Sink, "x", json!({"format": "feather"}), "format"),
        (Role::Sink, "x", json!({"batch_rows": 0}), "1 or more"),
        (Role::Source, "x", json!({"nanoseconds": "round"}), "nanoseconds"),
    ];
    for (role, name, extra, why) in cases {
        let mut config = json!({"path": dir.path().join(name)});
        config.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        let refused = start(role, config).err().unwrap();
        assert!(refused.message.contains(why), "{refused} should mention {why:?}");
    }
}

fn hex(text: &str) -> Vec<u8> {
    let text: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    text.chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

/// Files written by pyarrow 27.0.0, an implementation that shares no code with this connector.
/// The first is the file format with a dictionary column, a decimal, a timestamp in a time zone,
/// a list, an unsigned 64-bit integer and a date. The second is the stream format, compressed
/// with zstd, whose dictionary is replaced between its two batches.
#[test]
fn files_from_pyarrow() {
    let got = read_bytes(&hex(PYARROW_FILE), "t.arrow").unwrap();
    let kinds: Vec<_> = got.schema.fields.iter().map(|f| f.ty.clone()).collect();
    assert_eq!(
        kinds,
        [
            T::Int64,
            T::Text,
            T::Decimal { precision: 10, scale: 2 },
            T::Timestamp { utc: true },
            T::Json,
            T::Decimal { precision: 20, scale: 0 },
            T::Date,
        ]
    );
    let mut rows = got.rows;
    rows.sort();
    assert_eq!(rows[0][1], t("ann"));
    assert_eq!(rows[0][4], t("[1,2]"));
    assert_eq!(rows[0][5], Cell::decimal(u64::MAX.into()));
    assert_eq!(rows[1][1], t("bob"));
    assert_eq!(rows[1][2], Cell::Null);
    assert_eq!(rows[2][1], t("ann"));

    let got = read_bytes(&hex(PYARROW_STREAM), "t.ipc").unwrap();
    let mut rows = got.rows;
    rows.sort();
    assert_eq!(
        rows,
        [
            vec![int(1), t("ann")],
            vec![int(2), t("bob")],
            vec![int(3), t("cid")],
            vec![int(4), t("ann")],
        ]
    );
}

const PYARROW_FILE: &str = "
4152524f57310000ffffffff200200001000000000000a000c000600050008000a000000000104000400000064feffff
0400000007000000c40100006401000018010000cc0000006c000000380000000400000068feffff0000010810000000
1c000000040000000000000003000000646179000000060008000600060000000000000098feffff0000010210000000
1c0000000400000000000000030000006269670000000600080004000600000040000000c8feffff0000010c14000000
1c000000040000000100000014000000040000007461677300000000f8fefffff4feffff000001021000000018000000
0400000000000000040000006974656d00000000e8feffff000000012000000024ffffff0000010a100000001c000000
0400000000000000020000006174000008000c00060008000800000000000200040000000d0000004575726f70652f4c
6f6e646f6e0000006cffffff000001071000000020000000040000000000000006000000616d6f756e74000008000c00
04000800080000000a00000002000000100018000800060007000c00100014001000000000000105140000003c000000
200000000400000000000000040000006e616d650000000008000800000004000800000004000000bcffffff00000001
200000000400040004000000100014000800060007000c00000010001000000000000102100000001c00000004000000
00000000020000006964000008000c0008000700080000000000000140000000ffffffffa80000001400000000000000
0c0014000600050008000c000c0000000002040014000000180000000000000008000a00000004000800000010000000
00000a0018000c00040008000a0000004c00000010000000020000000000000000000000030000000000000000000000
000000000000000000000000000000000c00000000000000100000000000000006000000000000000000000001000000
0200000000000000000000000000000000000000030000000600000000000000616e6e626f620000ffffffffd8010000
14000000000000000c0016000600050008000c000c0000000003040018000000d00000000000000000000a0018000c00
040008000a0000001c010000100000000300000000000000000000001000000000000000000000000000000000000000
000000000000000018000000000000001800000000000000000000000000000018000000000000000c00000000000000
280000000000000001000000000000003000000000000000300000000000000060000000000000000100000000000000
680000000000000018000000000000008000000000000000010000000000000088000000000000001000000000000000
9800000000000000000000000000000098000000000000000800000000000000a0000000000000000000000000000000
a0000000000000001800000000000000b8000000000000000100000000000000c0000000000000000c00000000000000
000000000800000003000000000000000000000000000000030000000000000000000000000000000300000000000000
010000000000000003000000000000000100000000000000030000000000000001000000000000000200000000000000
000000000000000003000000000000000000000000000000030000000000000001000000000000000100000000000000
02000000000000000300000000000000000000000100000000000000000000000500000000000000ce04000000000000
0000000000000000000000000000000000000000000000009cffffffffffffffffffffffffffffff0500000000000000
40f34cf65e470600000000000000000000e029e025530600030000000000000000000000020000000200000002000000
0100000002000000ffffffffffffffff00000000000000002a000000000000000500000000000000e74f000000000000
0000000000000000ffffffff00000000100000000c001400060008000c0010000c000000000004004c00000028000000
0400000001000000f802000000000000e001000000000000d00000000000000000000000010000003002000000000000
b00000000000000018000000000000000000000064feffff0400000007000000c40100006401000018010000cc000000
6c000000380000000400000068feffff00000108100000001c0000000400000000000000030000006461790000000600
08000600060000000000000098feffff00000102100000001c0000000400000000000000030000006269670000000600
080004000600000040000000c8feffff0000010c140000001c0000000400000001000000140000000400000074616773
00000000f8fefffff4feffff0000010210000000180000000400000000000000040000006974656d00000000e8feffff
000000012000000024ffffff0000010a100000001c0000000400000000000000020000006174000008000c0006000800
0800000000000200040000000d0000004575726f70652f4c6f6e646f6e0000006cffffff000001071000000020000000
040000000000000006000000616d6f756e74000008000c0004000800080000000a000000020000001000180008000600
07000c00100014001000000000000105140000003c000000200000000400000000000000040000006e616d6500000000
08000800000004000800000004000000bcffffff00000001200000000400040004000000100014000800060007000c00
000010001000000000000102100000001c0000000400000000000000020000006964000008000c000800070008000000
0000000140000000680200004152524f5731
";

const PYARROW_STREAM: &str = "
ffffffffd00000001000000000000a000c000600050008000a0000000001040004000000b4ffffff0400000002000000
7400000014000000100018000800060007000c00100014001000000000000105140000003c0000002000000004000000
00000000040000006e616d650000000008000800000004000800000004000000bcffffff000000012000000004000400
04000000100014000800060007000c00000010001000000000000102100000001c000000040000000000000002000000
6964000008000c0008000700080000000000000140000000ffffffffc000000014000000000000000c00180006000500
08000c000c0000000002040018000000380000000000000000000000080008000000040008000000100000000c001e00
1000040008000c000c000000600000002400000018000000020000000000000000000000000006000800070006000000
00000001030000000000000000000000000000000000000000000000000000001d000000000000002000000000000000
17000000000000000000000001000000020000000000000000000000000000000c0000000000000028b52ffd200c6100
00000000000300000006000000000000060000000000000028b52ffd2006310000616e6e626f6200ffffffffd0000000
14000000000000000c0018000600050008000c000c000000000304001c0000004800000000000000000000000c001e00
1000040008000c000c000000700000002400000018000000020000000000000000000000000006000800070006000000
000000010400000000000000000000000000000000000000000000000000000021000000000000002800000000000000
000000000000000028000000000000001900000000000000000000000200000002000000000000000000000000000000
02000000000000000000000000000000100000000000000028b52ffd2010810000010000000000000002000000000000
0000000000000000080000000000000028b52ffd2008410000000000000100000000000000000000ffffffffc0000000
14000000000000000c0018000600050008000c000c000000000204001800000038000000000000000000000008000800
0000040008000000100000000c001e001000040008000c000c0000006000000024000000180000000200000000000000
000000000000060008000700060000000000000103000000000000000000000000000000000000000000000000000000
1d0000000000000020000000000000001700000000000000000000000100000002000000000000000000000000000000
0c0000000000000028b52ffd200c610000000000000300000006000000000000060000000000000028b52ffd20063100
00636964616e6e00ffffffffd000000014000000000000000c0018000600050008000c000c000000000304001c000000
4800000000000000000000000c001e001000040008000c000c0000007000000024000000180000000200000000000000
000000000000060008000700060000000000000104000000000000000000000000000000000000000000000000000000
210000000000000028000000000000000000000000000000280000000000000019000000000000000000000002000000
0200000000000000000000000000000002000000000000000000000000000000100000000000000028b52ffd20108100
000300000000000000040000000000000000000000000000080000000000000028b52ffd200841000000000000010000
0000000000000000ffffffff00000000
";

/// Structs, maps and lists inside lists are JSON too, with the values as Elver shows them.
#[test]
fn nested_structs_and_maps_are_json() {
    let field = |name: &str, ty: arrow::DataType| Arc::new(arrow::Field::new(name, ty, true));
    let person = StructArray::from(vec![
        (
            field("name", arrow::DataType::Utf8),
            Arc::new(StringArray::from(vec![Some("ann"), None])) as ArrayRef,
        ),
        (
            field("age", arrow::DataType::Int32),
            Arc::new(Int32Array::from(vec![Some(3), Some(4)])) as ArrayRef,
        ),
    ]);
    let got = read_columns(vec![("p", Arc::new(person))], json!({}), 0).unwrap();
    assert_eq!(
        got.rows,
        [vec![t("{\"name\":\"ann\",\"age\":3}")], vec![t("{\"name\":null,\"age\":4}")]]
    );

    // A map with whole-number keys: JSON names are text.
    let entries = StructArray::new(
        vec![
            Arc::new(arrow::Field::new("keys", arrow::DataType::Int32, false)),
            field("values", arrow::DataType::Utf8),
        ]
        .into(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 1])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
        ],
        None,
    );
    let map = MapArray::new(
        Arc::new(arrow::Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths([2, 1]),
        entries,
        None,
        false,
    );
    let got = read_columns(vec![("m", Arc::new(map))], json!({}), 0).unwrap();
    assert_eq!(got.rows, [vec![t("{\"1\":\"a\",\"2\":\"b\"}")], vec![t("{\"1\":\"c\"}")]]);

    // A list of lists, and a null list.
    let inner = ListArray::new(
        field("item", arrow::DataType::Int64),
        OffsetBuffer::from_lengths([2, 1, 0]),
        Arc::new(Int64Array::from(vec![1, 2, 3])),
        None,
    );
    let outer = ListArray::new(
        field("item", inner.data_type().clone()),
        OffsetBuffer::from_lengths([2, 1]),
        Arc::new(inner),
        Some(vec![true, false].into_iter().collect()),
    );
    let got = read_columns(vec![("l", Arc::new(outer))], json!({}), 0).unwrap();
    assert_eq!(got.rows, [vec![t("[[1,2],[3]]")], vec![Cell::Null]]);
}

/// More types other programs write.
#[test]
fn more_types_of_other_programs() {
    let kinds: Vec<(ArrayRef, T)> = vec![
        (
            elver_sdk::arrow::compute::cast(
                &Float32Array::from(vec![1.5f32]),
                &arrow::DataType::Float16,
            )
            .unwrap(),
            T::Float32,
        ),
        (
            Arc::new(Decimal32Array::from(vec![123]).with_precision_and_scale(5, 2).unwrap()),
            T::Decimal { precision: 5, scale: 2 },
        ),
        (
            Arc::new(Decimal64Array::from(vec![123]).with_precision_and_scale(10, 2).unwrap()),
            T::Decimal { precision: 10, scale: 2 },
        ),
        (Arc::new(DurationMillisecondArray::from(vec![1500])), T::Text),
        (
            Arc::new(IntervalMonthDayNanoArray::from(vec![
                arrow::IntervalMonthDayNanoType::make_value(1, 2, 3),
            ])),
            T::Text,
        ),
        (Arc::new(BinaryViewArray::from(vec![&b"view"[..]])), T::Binary),
        (Arc::new(Time64MicrosecondArray::from(vec![61_000_000])), T::Time),
    ];
    for (array, ty) in kinds {
        let what = array.data_type().clone();
        let got = read_columns(vec![("c", array)], json!({}), 0)
            .unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(got.schema.fields[0].ty, ty, "{what}");
    }
}

/// A single file has the batches of all chunks and lanes, joined into one good file.
#[test]
fn one_file_from_many_lanes_and_chunks() {
    use elver_testkit::driver::Loader;
    let pairs = table(&[("id", T::Int64), ("v", T::Text)]);
    let rows =
        |(from, to): (i64, i64)| (from..to).map(|i| vec![int(i), t("v")]).collect::<Vec<_>>();
    let loads: [&[&[(i64, i64)]]; 4] = [
        &[&[(0, 0)]],
        &[&[(0, 0)], &[(0, 1)], &[(1, 1)], &[(1, 9), (9, 9), (9, 20)]],
        &[&[], &[(0, 12), (12, 13)]],
        &[&[], &[]],
    ];
    for (path, format) in [("{stream}.arrow", "file"), ("out", "stream")] {
        for chunks in loads {
            let dir = tempdir().unwrap();
            let config = json!({"path": dir.path().join(path), "format": format, "batch_rows": 3});
            let (loader, status) =
                Loader::lock(start(Role::Sink, config).unwrap(), "t", "run").unwrap();
            loader.prepare(&pairs, WriteMode::Replace, &status).unwrap();
            for (n, lanes) in chunks.iter().enumerate() {
                for lane in *lanes {
                    loader.write(&pairs, n as u32, &rows(*lane)).unwrap();
                }
                let count = lanes.iter().map(|(a, b)| (b - a) as usize).sum();
                loader.commit(n as u32, n + 1 == chunks.len(), count).unwrap();
            }
            let files = match path {
                "out" => visible(&dir.path().join("out/t")).unwrap(),
                _ => vec![dir.path().join("t.arrow")],
            };
            assert!(!files.is_empty());
            let mut got = read_files(&pairs, &files).unwrap();
            got.sort();
            let total = chunks.iter().copied().flatten().map(|(a, b)| b - a).sum();
            assert_eq!(got, rows((0, total)), "{path} {chunks:?}");
        }
    }
}

/// Bad rows have a place of their own, wherever the data goes, and can be read from there.
#[test]
fn saved_rows_are_found_again() {
    let dir = tempdir().unwrap();
    for (path, file) in [
        ("out", "out/t_errors/t_errors-000001.arrow"),
        ("{stream}.arrow", "t_errors.arrow"),
        ("one.arrow", "t_errors.arrow"),
    ] {
        let dir = dir.path().join(path.replace(['{', '}'], ""));
        fs::create_dir(&dir).unwrap();
        let config = json!({"path": dir.join(path), "compression": "zstd"});
        let errors = start(Role::Errors, config.clone()).unwrap();
        let saved = || start(Role::Saved, config.clone());
        let got =
            elver_testkit::files::saved_rows_are_found_again(&errors, saved, &dir, &dir.join(file));
        assert_eq!(got.rows.len(), 1, "{file}");
    }
}

/// Rows go into folders for a column and come back with it.
#[test]
fn rows_go_into_folders_and_come_back() {
    let dir = tempdir().unwrap();
    let table = table(&[("place", T::Text), ("n", T::Int64)]);
    let rows: Vec<Row> =
        (0..50).map(|n| vec![t(["a", "b c", "ü/"][n % 3]), int(n as i64)]).collect();
    let config = json!({"path": dir.path(), "partition_by": "place", "max_file_rows": 10});
    driver::load(start(Role::Sink, config).unwrap(), "a", WriteMode::Append, &table, &rows)
        .unwrap();
    let got = read_with(json!({"path": dir.path().join("t")}), "t", 4, 0).unwrap();
    let mut back: Vec<Row> = got.rows.iter().map(|r| vec![r[1].clone(), r[0].clone()]).collect();
    back.sort_by(|a, b| a[1].order(&b[1]));
    assert_eq!(back, rows);
}

/// More ways a file can be wrong, each refused with a reason.
#[test]
fn more_broken_files_fail() {
    let table = table(&[("id", T::Int64)]);
    let rows: Vec<Row> = (0..10).map(|i| vec![int(i)]).collect();
    let batch = elver_testkit::data::to_batch(&table.schema, &rows).unwrap();
    let file = encode_rows(&table, &rows, 3).unwrap();
    let stream = encode_as(std::slice::from_ref(&batch), 3, false, None).unwrap();

    let mut bad_tail = file.clone();
    let n = bad_tail.len();
    bad_tail[n - 1] = b'X';
    let mut negative_footer = file.clone();
    negative_footer[n - 10..n - 6].copy_from_slice(&(-1i32).to_le_bytes());
    let mut huge_footer = file.clone();
    huge_footer[n - 10..n - 6].copy_from_slice(&i32::MAX.to_le_bytes());
    // More after the end of a stream.
    let mut trailing = stream.clone();
    trailing.extend_from_slice(b"junkjunk");
    // A second stream with other columns after the first: the schema changes part-way.
    let other = TableDef::new("t", &[("name", T::Text)], &[]);
    let other_batch = elver_testkit::data::to_batch(&other.schema, &[vec![t("x")]]).unwrap();
    let mut changed = stream[..stream.len() - 8].to_vec();
    changed.extend_from_slice(&encode_as(&[other_batch], 3, false, None).unwrap());
    // Only a schema, then a batch of another file without its schema is not Arrow at all.
    let cases: Vec<(Vec<u8>, ErrorClass)> = vec![
        (bad_tail, ErrorClass::BadData),
        (negative_footer, ErrorClass::BadData),
        (huge_footer, ErrorClass::BadData),
        (trailing, ErrorClass::BadData),
        (changed, ErrorClass::Schema),
        (stream[..20].to_vec(), ErrorClass::BadData),
        (vec![0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0], ErrorClass::BadData),
    ];
    for (bytes, class) in cases {
        let refused = read_bytes(&bytes, "t.arrow").err().unwrap();
        assert_eq!(refused.class, class, "{refused}");
    }
}

/// A union has no loaded form, so the file is refused and the column named.
#[test]
fn unions_are_refused() {
    let fields = [(0, Arc::new(arrow::Field::new("a", arrow::DataType::Int32, true)))];
    let union = UnionArray::try_new(
        fields.into_iter().collect(),
        vec![0i8].into(),
        None,
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    let refused = read_columns(vec![("c", Arc::new(union))], json!({}), 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Schema, "{refused}");
    assert!(refused.message.contains("\"c\""), "{refused}");
}

/// Two columns of one name, and a key that a file does not have, are refused.
#[test]
fn columns_are_checked() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.arrow");
    let schema = Arc::new(arrow::Schema::new(vec![
        arrow::Field::new("a", arrow::DataType::Int64, true),
        arrow::Field::new("a", arrow::DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Int64Array::from(vec![2]))],
    )
    .unwrap();
    put(&path, &encode(&[batch], 10).unwrap()).unwrap();
    let refused = read_with(json!({"path": path}), "t", 1, 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Schema, "{refused}");
    assert!(refused.message.contains("two columns"), "{refused}");

    let table = table(&[("id", T::Int64)]);
    put(&path, &encode_rows(&table, &[vec![int(1)]], 10).unwrap()).unwrap();
    let config = json!({"path": path, "key": "missing"});
    let refused = read_with(config, "t", 1, 0).err().unwrap();
    assert!(refused.message.contains("missing"), "{refused}");
}

/// Columns that are encoded with a dictionary, however deep, follow the same rules as their
/// values.
#[test]
fn dictionaries_of_times_respect_nanoseconds() {
    let keys = || Int32Array::from(vec![Some(0), Some(1), None, Some(1)]);
    let shared = |values: ArrayRef| -> ArrayRef {
        Arc::new(DictionaryArray::<arrow::Int32Type>::new(keys(), values))
    };
    let at = TimestampNanosecondArray::from(vec![1_000, 1_001]).with_timezone("UTC");
    let time = Time64NanosecondArray::from(vec![2_000, 2_001]);
    let columns =
        || vec![("at", shared(Arc::new(at.clone()))), ("time", shared(Arc::new(time.clone())))];

    let refused = read_columns(columns(), json!({}), 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::BadRows, "{refused}");
    let got = read_columns(columns(), json!({}), 2).unwrap();
    assert_eq!(got.rows, [vec![int(1), int(2)], vec![Cell::Null, Cell::Null]]);
    assert_eq!(got.rejected.count, 2);

    let got = read_columns(columns(), json!({"nanoseconds": "cut"}), 0).unwrap();
    assert_eq!(got.rows[1], [int(1), int(2)]);
    assert_eq!(got.rows[3], [int(1), int(2)]);

    let got = read_columns(columns(), json!({"nanoseconds": "text"}), 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Text);
    assert_eq!(got.rows[1], [t("1970-01-01T00:00:00.000001001Z"), t("00:00:00.000002001")]);
}

/// A dictionary may hold any type, not only text.
#[test]
fn dictionaries_of_nested_values_are_json() {
    let keys = Int8Array::from(vec![Some(1), None, Some(0)]);
    let names = StringArray::from(vec!["ann", "bob"]);
    let field = Arc::new(arrow::Field::new("name", arrow::DataType::Utf8, true));
    let people = StructArray::from(vec![(field, Arc::new(names) as ArrayRef)]);
    let people = DictionaryArray::new(keys.clone(), Arc::new(people));
    let numbers = Int64Array::from(vec![1, 2, 3]);
    let item = Arc::new(arrow::Field::new("item", arrow::DataType::Int64, true));
    let offsets = OffsetBuffer::from_lengths([2, 1]);
    let lists = ListArray::new(item, offsets, Arc::new(numbers), None);
    let lists = DictionaryArray::new(keys, Arc::new(lists));
    let columns: Vec<(&str, ArrayRef)> = vec![("p", Arc::new(people)), ("l", Arc::new(lists))];
    let got = read_columns(columns, json!({}), 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Json);
    assert_eq!(
        got.rows,
        [
            vec![t("{\"name\":\"bob\"}"), t("[3]")],
            vec![Cell::Null, Cell::Null],
            vec![t("{\"name\":\"ann\"}"), t("[1,2]")],
        ]
    );
}

/// Before Arrow 0.15 a message began with its length alone, and four zeros ended a stream.
#[test]
fn streams_of_old_programs() {
    let table = table(&[("id", T::Int64)]);
    let rows: Vec<Row> = (0..10).map(|i| vec![int(i)]).collect();
    let batch = elver_testkit::data::to_batch(&table.schema, &rows).unwrap();
    let options =
        ::arrow::ipc::writer::IpcWriteOptions::try_new(8, true, ::arrow::ipc::MetadataVersion::V4)
            .unwrap();
    let mut bytes = vec![];
    let mut writer = ::arrow::ipc::writer::StreamWriter::try_new_with_options(
        &mut bytes,
        &batch.schema(),
        options,
    )
    .unwrap();
    writer.write(&batch.slice(0, 4)).unwrap();
    writer.write(&batch.slice(4, 6)).unwrap();
    writer.finish().unwrap();
    drop(writer);
    assert_eq!(bytes[bytes.len() - 4..], [0; 4]);
    for end in [bytes.len(), bytes.len() - 4] {
        let got = read_bytes(&bytes[..end], "t.ipc").unwrap();
        let mut read = got.rows;
        read.sort();
        assert_eq!(read, rows);
    }
}

/// A date of milliseconds has whole days only; one with a time of day, or out of range, is not
/// turned into another date.
#[test]
fn dates_of_milliseconds_that_are_not_dates() {
    let days = Date64Array::from(vec![86_400_000, 86_400_001, -1, i64::MAX / 2]);
    let got = read_columns(vec![("d", Arc::new(days))], json!({}), 3).unwrap();
    assert_eq!((got.rows, got.rejected.count), (vec![vec![int(1)]], 3));
}

/// Runs of one value are a way to encode them, like a dictionary.
#[test]
fn run_end_encoded_columns_are_their_values() {
    let run_ends = Int32Array::from(vec![2, 3]);
    let values = StringArray::from(vec![Some("a"), None]);
    let encoded = RunArray::<arrow::Int32Type>::try_new(&run_ends, &values).unwrap();
    let got = read_columns(vec![("c", Arc::new(encoded))], json!({}), 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Text);
    assert_eq!(got.rows, [vec![t("a")], vec![t("a")], vec![Cell::Null]]);
}

#[test]
fn files_of_a_largest_size() {
    let dir = tempdir().unwrap();
    let table = table(&[("n", T::Int64)]);
    let rows: Vec<Row> = (0..5000).map(|n| vec![int(n)]).collect();
    let config = json!({"path": dir.path(), "max_file_size": "8KB", "batch_rows": 100});
    driver::load(start(Role::Sink, config).unwrap(), "a", WriteMode::Append, &table, &rows)
        .unwrap();
    assert!(visible(&dir.path().join("t")).unwrap().len() > 2);
    let mut got =
        read_with(json!({"path": dir.path().join("t"), "stream": "t"}), "t", 2, 0).unwrap().rows;
    got.sort_by(|a, b| a[0].order(&b[0]));
    assert_eq!(got, rows);
}

/// Asked for the old format, pyarrow marks the messages of a file as version 4 and its footer
/// as version 5.
#[test]
fn a_footer_of_another_version_than_its_messages() {
    use ::arrow::ipc::writer::{FileWriter, IpcWriteOptions};
    use ::arrow::ipc::MetadataVersion;
    let table = table(&[("id", T::Int64)]);
    let rows: Vec<Row> = (0..10).map(|i| vec![int(i)]).collect();
    let batch = elver_testkit::data::to_batch(&table.schema, &rows).unwrap();
    let options = IpcWriteOptions::try_new(8, true, MetadataVersion::V4).unwrap();
    let mut bytes = vec![];
    let mut writer =
        FileWriter::try_new_with_options(&mut bytes, &batch.schema(), options).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);

    // The footer is a table of a flatbuffer, and its first field is the version.
    let end = bytes.len() - 10;
    let length = i32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let footer = end - length;
    let number = |at: usize, n: usize| {
        bytes[at..at + n].iter().rev().fold(0usize, |v, b| v << 8 | usize::from(*b))
    };
    let root = footer + number(footer, 4);
    let fields = root - number(root, 4);
    let version = root + number(fields + 4, 2);
    assert_eq!(bytes[version], MetadataVersion::V4.0 as u8);
    bytes[version] = MetadataVersion::V5.0 as u8;

    let mut got = read_bytes(&bytes, "t.arrow").unwrap().rows;
    got.sort_by(|a, b| a[0].order(&b[0]));
    assert_eq!(got, rows);
}
