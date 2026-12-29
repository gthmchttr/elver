//! What the conformance suite cannot know about Avro and files. The hex fixtures were made
//! with fastavro 1.14, an independent implementation, so that reading is not only checked
//! against the library the connector uses.

mod common;

use common::{encode_rows, read_files};
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Got, Loader};
use elver_testkit::files::{put, visible};
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use tempfile::tempdir;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-avro");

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

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len()).step_by(2).map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap()).collect()
}

/// One file with this content, read with these settings on top of its path.
fn read_bytes(content: &[u8], settings: Value, rejected: u64) -> Result<Got> {
    let dir = tempdir()?;
    let path = dir.path().join("t.avro");
    put(&path, content)?;
    let mut config = json!({"path": path});
    config.as_object_mut().unwrap().extend(settings.as_object().unwrap().clone());
    read_with(config, "t", 1, rejected)
}

/// A file written by the library, from a schema and values as JSON-ish Avro values.
fn written(schema: &str, rows: &[apache_avro::types::Value]) -> Vec<u8> {
    let schema = apache_avro::Schema::parse_str(schema).unwrap();
    let mut writer = apache_avro::Writer::new(&schema, vec![]).unwrap();
    for row in rows {
        writer.append_value_ref(row).unwrap();
    }
    writer.flush().unwrap();
    writer.into_inner().unwrap()
}

fn record(fields: Vec<(&str, apache_avro::types::Value)>) -> apache_avro::types::Value {
    apache_avro::types::Value::Record(
        fields.into_iter().map(|(name, value)| (name.to_string(), value)).collect(),
    )
}

use apache_avro::types::Value as V;

#[test]
fn files_from_another_implementation() {
    // The same two orders in every codec fastavro writes.
    let uid = Cell::Bytes(vec![
        0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40,
        0x00,
    ]);
    let rows = vec![
        vec![
            int(1),
            t("first"),
            Cell::decimal(1234),
            int(20815),
            int(1_798_453_815_123_456),
            int(1_798_453_815_123_000),
            uid,
            t("PAID"),
            Cell::Bytes(vec![0, 1, 255]),
            t("[\"a\",\"b\"]"),
            t("{\"k\":7}"),
            t("{\"x\":3}"),
            t("42"),
        ],
        vec![
            int(2),
            Cell::Null,
            Cell::decimal(-1),
            int(0),
            int(0),
            int(0),
            Cell::Bytes(vec![0; 16]),
            t("NEW"),
            Cell::Bytes(vec![]),
            t("[]"),
            t("{}"),
            t("{\"x\":-1}"),
            t("\"hi\""),
        ],
    ];
    for fixture in [ORDERS_NULL, ORDERS_DEFLATE, ORDERS_SNAPPY, ORDERS_ZSTANDARD, ORDERS_XZ] {
        let got = read_bytes(&unhex(fixture), json!({}), 0).unwrap();
        let fields: Vec<_> =
            got.schema.fields.iter().map(|f| (&f.name[..], f.ty.clone(), f.nullable)).collect();
        assert_eq!(
            fields,
            [
                ("id", T::Int64, false),
                ("label", T::Text, true),
                ("price", T::Decimal { precision: 10, scale: 2 }, false),
                ("day", T::Date, false),
                ("at", T::Timestamp { utc: true }, false),
                ("local_at", T::Timestamp { utc: false }, false),
                ("uid", T::Uuid, false),
                ("state", T::Text, false),
                ("blob", T::Binary, false),
                ("tags", T::Json, false),
                ("attrs", T::Json, false),
                ("nested", T::Json, false),
                ("anything", T::Json, true),
            ]
        );
        assert_eq!(got.rows, rows);
    }
}

#[test]
fn recursive_records_are_json() {
    let got = read_bytes(&unhex(RECURSIVE), json!({}), 0).unwrap();
    assert_eq!(got.schema.fields[1].ty, T::Json);
    assert_eq!(got.rows, [vec![int(1), t("{\"value\":2,\"next\":{\"value\":3,\"next\":null}}")]]);
}

#[test]
fn durations_and_times() {
    let got = read_bytes(&unhex(DURATION), json!({}), 0).unwrap();
    let fields: Vec<_> = got.schema.fields.iter().map(|f| f.ty.clone()).collect();
    assert_eq!(fields, [T::Text, T::Time, T::Time, T::Decimal { precision: 12, scale: 3 }]);
    assert_eq!(
        got.rows,
        [vec![
            t("P14M3DT3723.004S"),
            int(3_723_004_000),
            int(3_723_004_005),
            Cell::decimal(1_234_567)
        ]]
    );
}

#[test]
fn times_finer_than_microseconds() {
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"id","type":"long"},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-nanos"}}]}"#;
    let rows = [
        record(vec![("id", V::Long(1)), ("at", V::TimestampNanos(2000))]),
        record(vec![("id", V::Long(2)), ("at", V::TimestampNanos(-1))]),
    ];
    let content = written(schema, &rows);
    let refused = read_bytes(&content, json!({"nanoseconds": "error"}), 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::BadRows);
    assert!(refused.message.starts_with("t.avro, row 2, column \"at\""), "{refused}");
    let some = read_bytes(&content, json!({"nanoseconds": "error"}), 1).unwrap();
    assert_eq!(some.rows, [vec![int(1), int(2)]]);
    assert_eq!(some.rejected.count, 1);
    // Earlier, not nearer to 1970.
    assert_eq!(read_bytes(&content, json!({"nanoseconds": "cut"}), 0).unwrap().rows[1][1], int(-1));
    let text = read_bytes(&content, json!({"nanoseconds": "text"}), 0).unwrap();
    assert_eq!(text.schema.fields[1].ty, T::Text);
    assert_eq!(text.rows[1][1], t("1969-12-31T23:59:59.999999999Z"));
    assert_eq!(text.rows[0][1], t("1970-01-01T00:00:00.000002Z"));
}

#[test]
fn decimals_too_wide_for_a_column_are_numeric_text() {
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"big","type":{"type":"bytes","logicalType":"decimal","precision":50,"scale":10}},
        {"name":"scaled","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":12}}]}"#;
    let decimal = |bytes: &[u8]| V::Decimal(apache_avro::Decimal::new(bytes).unwrap());
    let content = written(
        schema,
        &[record(vec![
            (
                "big",
                decimal(&[
                    3, 160, 201, 32, 117, 192, 219, 243, 184, 172, 188, 95, 150, 206, 63, 10, 210,
                ]),
            ),
            ("scaled", V::Bytes(vec![5])),
        ])],
    );
    let got = read_bytes(&content, json!({}), 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::NumericText);
    // A scale above the precision is not a decimal Avro allows, so the logical type is
    // ignored and the field is the bytes it is written as.
    assert_eq!(got.schema.fields[1].ty, T::Binary);
    assert_eq!(
        got.rows,
        [vec![t("123456789012345678901234567890.1234567890"), Cell::Bytes(vec![5]),]]
    );
}

#[test]
fn nested_values_are_json() {
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"l","type":{"type":"array","items":["null","double"]}},
        {"name":"b","type":{"type":"array","items":"bytes"}},
        {"name":"when","type":{"type":"array","items":{"type":"int","logicalType":"date"}}}]}"#;
    let content = written(
        schema,
        &[
            record(vec![
                (
                    "l",
                    V::Array(vec![
                        V::Union(1, Box::new(V::Double(1.5))),
                        V::Union(0, Box::new(V::Null)),
                    ]),
                ),
                ("b", V::Array(vec![V::Bytes(vec![0, 1, 2])])),
                ("when", V::Array(vec![V::Date(0)])),
            ]),
            record(vec![
                ("l", V::Array(vec![V::Union(1, Box::new(V::Double(f64::NAN)))])),
                ("b", V::Array(vec![])),
                ("when", V::Array(vec![])),
            ]),
        ],
    );
    let got = read_bytes(&content, json!({}), 1).unwrap();
    assert_eq!(got.rows, [vec![t("[1.5,null]"), t(r#"["\\x000102"]"#), t("[\"1970-01-01\"]")]]);
    assert_eq!(got.rejected.count, 1);
    assert!(got.rejected.samples[0].contains("NaN"), "{:?}", got.rejected);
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
    add("1.avro", &[("a", T::Int32), ("b", T::Text)], vec![int(1), t("x")]);
    add("2.avro", &[("c", T::Date), ("a", T::Int64)], vec![int(3), int(2)]);
    let got = read_with(config(), "t", 1, 0).unwrap();
    let mut rows = got.rows;
    rows.sort();
    assert_eq!(rows, [vec![int(1), t("x"), Cell::Null], vec![int(2), Cell::Null, int(3)]]);
    let fields: Vec<_> =
        got.schema.fields.iter().map(|f| (&f.name[..], f.ty.clone(), f.nullable)).collect();
    assert_eq!(fields, [("a", T::Int64, false), ("b", T::Text, true), ("c", T::Date, true)]);

    add("3.avro", &[("a", T::Text)], vec![t("7")]);
    let refused = read_with(config(), "t", 1, 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Schema);
    assert!(refused.message.contains("t/3.avro: column \"a\""), "{refused}");
}

#[test]
fn corrupt_files_fail_clearly() {
    let good = unhex(ORDERS_NULL);
    let mut bad_magic = good.clone();
    bad_magic[0] = b'X';
    let truncated = good[..good.len() - 20].to_vec();
    let mut bad_sync = good.clone();
    let last = bad_sync.len() - 1;
    bad_sync[last] ^= 0xff;
    // An unknown codec, by rewriting the header value of the same length.
    let unknown = {
        let text = String::from_utf8_lossy(&good).into_owned();
        assert!(text.contains("null"));
        let mut bytes = good.clone();
        let at = bytes.windows(4).position(|w| w == b"null").unwrap();
        bytes[at..at + 4].copy_from_slice(b"lz4x");
        bytes
    };
    for content in [vec![], b"id,v\n1,one\n".to_vec(), bad_magic, truncated, bad_sync, unknown] {
        let refused = read_bytes(&content, json!({}), 1000).err().unwrap();
        assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
        assert!(refused.message.contains("t.avro"), "{refused}");
    }
    // A schema that is not a record, and one that cannot be parsed.
    let not_record = written(r#""long""#, &[V::Long(1)]);
    let refused = read_bytes(&not_record, json!({}), 0).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Schema, "{refused}");
}

#[test]
fn whole_files_compressed_with_gzip_or_zstd() {
    // Made by hand: the connector reads them by content, whatever the name says.
    let plain = unhex(ORDERS_NULL);
    for (name, content) in
        [("t.avro.gz", gzip(&plain)), ("t.avro.zst", zstd(&plain)), ("t.avro", gzip(&plain))]
    {
        let dir = tempdir().unwrap();
        let path = dir.path().join(name);
        put(&path, &content).unwrap();
        let got = read_with(json!({"path": path}), "t", 1, 0).unwrap();
        assert_eq!(got.rows.len(), 2, "{name}");
        assert_eq!(got.rows[0][0], int(1));
    }
}

fn gzip(data: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut out = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
    out.write_all(data).unwrap();
    out.finish().unwrap()
}

fn zstd(data: &[u8]) -> Vec<u8> {
    zstd::encode_all(data, 3).unwrap()
}

// The sink.

fn table(columns: &[(&str, T)]) -> TableDef {
    TableDef::new("t", columns, &[])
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

/// What the file says: its codec and the rows of each block, counted from the framing.
fn layout(path: &std::path::Path) -> (Option<String>, Vec<u64>) {
    let data = fs::read(path).unwrap();
    let mut codec = None;
    // Walk the framing: header, then count/size/data/sync per block.
    let mut pos = 4;
    let long = |data: &[u8], pos: &mut usize| -> i64 {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = data[*pos];
            *pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                return ((value >> 1) as i64) ^ -((value & 1) as i64);
            }
        }
    };
    loop {
        let count = long(&data, &mut pos);
        if count == 0 {
            break;
        }
        if count < 0 {
            long(&data, &mut pos);
        }
        for _ in 0..count.unsigned_abs() {
            let size = long(&data, &mut pos) as usize;
            let key = String::from_utf8(data[pos..pos + size].to_vec()).unwrap();
            pos += size;
            let size = long(&data, &mut pos) as usize;
            if key == "avro.codec" {
                codec = Some(String::from_utf8(data[pos..pos + size].to_vec()).unwrap());
            }
            pos += size;
        }
    }
    pos += 16;
    let mut blocks = vec![];
    while pos < data.len() {
        let count = long(&data, &mut pos) as u64;
        let size = long(&data, &mut pos) as usize;
        pos += size + 16;
        blocks.push(count);
    }
    (codec, blocks)
}

#[test]
fn blocks_and_compression() {
    for (name, codec) in [
        ("zstd", Some("zstandard")),
        ("snappy", Some("snappy")),
        ("deflate", Some("deflate")),
        ("xz", Some("xz")),
        ("none", None),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t.avro");
        let config = json!({"path": path, "compression": name, "block_rows": 40});
        let rows: Vec<_> = (0..100).map(|i| pair(i, "v")).collect();
        load(&config, "run", WriteMode::Replace, &pairs(), &rows).unwrap();
        assert_eq!(layout(&path), (codec.map(str::to_string), vec![40, 40, 20]), "{name}");
        assert_eq!(read_files(&pairs(), &[path]).unwrap(), rows);
    }
    // The default is snappy, which most programs read.
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    load(&json!({"path": path}), "run", WriteMode::Replace, &pairs(), &[pair(1, "v")]).unwrap();
    assert_eq!(layout(&path).0.as_deref(), Some("snappy"));
}

/// Nobody could read them again.
#[test]
fn rows_too_large_for_a_block_are_refused() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    let rows = [pair(1, "small"), pair(2, &"x".repeat(257 << 20))];
    let config = json!({"path": path});
    let refused = load(&config, "run", WriteMode::Replace, &pairs(), &rows).unwrap_err();
    assert_eq!(refused.class, ErrorClass::BadData);
    assert!(refused.message.contains("larger than 256 MB"), "{refused}");
    assert!(!path.exists());
}

/// bzip2 is not read, and says so.
#[test]
fn bzip2_is_refused() {
    let refused = read_bytes(&unhex(ORDERS_BZIP2), json!({}), 0).err().unwrap();
    assert!(refused.message.contains("bzip2, which this connector does not read"), "{refused}");
    let config = json!({"path": "t.avro", "compression": "bzip2"});
    let refused = start(Role::Sink, config).err().unwrap();
    assert!(refused.message.contains("compression"), "{refused}");
}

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
    for path in ["{stream}.avro", "out"] {
        for chunks in loads {
            let dir = tempdir().unwrap();
            let config = json!({"path": dir.path().join(path)});
            let (l, status) = Loader::lock(start(Role::Sink, config).unwrap(), "t", "run").unwrap();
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
                _ => vec![dir.path().join("t.avro")],
            };
            assert!(!files.is_empty());
            let mut got = read_files(&pairs(), &files).unwrap();
            got.sort();
            let want: Vec<_> =
                chunks.iter().flat_map(|lanes| lanes.iter().flat_map(|lane| rows(*lane))).collect();
            let mut want = want;
            want.sort();
            assert_eq!(got, want);
        }
    }
}

#[test]
fn names_avro_forbids_round_trip() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    let table = table(&[("order id", T::Int64), ("9lives", T::Text), ("café", T::Text)]);
    let rows = vec![vec![int(1), t("x"), t("y")]];
    load(&json!({"path": path}), "run", WriteMode::Replace, &table, &rows).unwrap();
    // The file itself is plain Avro with escaped names and the originals beside them.
    let data = fs::read(&path).unwrap();
    let reader = apache_avro::Reader::new(&data[..]).unwrap();
    let apache_avro::Schema::Record(record) = reader.writer_schema() else { panic!() };
    let names: Vec<_> = record.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["order_x20_id", "_9lives", "caf_xe9_"]);
    drop(reader);
    let got = read_with(json!({"path": path}), "t", 1, 0).unwrap();
    let names: Vec<_> = got.schema.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["order id", "9lives", "café"]);
    assert_eq!(got.rows, rows);
}

#[test]
fn json_and_numeric_columns_round_trip() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    let table = table(&[("j", T::Json), ("n", T::NumericText)]);
    let rows = vec![vec![t("{\"a\":[1,2]}"), t("123456789012345678901234567890.5")]];
    load(&json!({"path": path}), "run", WriteMode::Replace, &table, &rows).unwrap();
    let got = read_with(json!({"path": path}), "t", 1, 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Json);
    assert_eq!(got.schema.fields[1].ty, T::NumericText);
    assert_eq!(got.rows, rows);
    // Other readers see plain strings.
    let data = fs::read(&path).unwrap();
    let mut reader = apache_avro::Reader::new(&data[..]).unwrap();
    let value = reader.next().unwrap().unwrap();
    let V::Record(fields) = value else { panic!() };
    assert!(matches!(&fields[0].1, V::Union(1, inner) if matches!(&**inner, V::String(_))));
}

#[test]
fn a_whole_file_compression_path_is_refused() {
    let dir = tempdir().unwrap();
    for name in ["t.avro.gz", "t.avro.zst"] {
        let config = json!({"path": dir.path().join(name)});
        let refused =
            load(&config, "run", WriteMode::Replace, &pairs(), &[pair(1, "v")]).err().unwrap();
        assert_eq!(refused.class, ErrorClass::Config, "{refused}");
        assert!(refused.message.contains("compression"), "{refused}");
    }
}
const ORDERS_NULL: &str = concat!(
    "4f626a0104146176726f2e636f646563086e756c6c166176726f2e736368656d61bc0f7b2274797065223a2022726563",
    "6f7264222c20226e616d65223a202273686f702e6f72646572222c20226669656c6473223a205b7b226e616d65223a20",
    "226964222c202274797065223a20226c6f6e67227d2c207b2264656661756c74223a206e756c6c2c20226e616d65223a",
    "20226c6162656c222c202274797065223a205b226e756c6c222c2022737472696e67225d7d2c207b226e616d65223a20",
    "227072696365222c202274797065223a207b226c6f676963616c54797065223a2022646563696d616c222c2022707265",
    "636973696f6e223a2031302c20227363616c65223a20322c202274797065223a20226279746573227d7d2c207b226e61",
    "6d65223a2022646179222c202274797065223a207b226c6f676963616c54797065223a202264617465222c2022747970",
    "65223a2022696e74227d7d2c207b226e616d65223a20226174222c202274797065223a207b226c6f676963616c547970",
    "65223a202274696d657374616d702d6d6963726f73222c202274797065223a20226c6f6e67227d7d2c207b226e616d65",
    "223a20226c6f63616c5f6174222c202274797065223a207b226c6f676963616c54797065223a20226c6f63616c2d7469",
    "6d657374616d702d6d696c6c6973222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a2022756964",
    "222c202274797065223a207b226c6f676963616c54797065223a202275756964222c202274797065223a202273747269",
    "6e67227d7d2c207b226e616d65223a20227374617465222c202274797065223a207b2274797065223a2022656e756d22",
    "2c20226e616d65223a202273686f702e7374617465222c202273796d626f6c73223a205b224e4557222c202250414944",
    "225d7d7d2c207b226e616d65223a2022626c6f62222c202274797065223a20226279746573227d2c207b226e616d6522",
    "3a202274616773222c202274797065223a207b2274797065223a20226172726179222c20226974656d73223a20227374",
    "72696e67227d7d2c207b226e616d65223a20226174747273222c202274797065223a207b2274797065223a20226d6170",
    "222c202276616c756573223a20226c6f6e67227d7d2c207b226e616d65223a20226e6573746564222c20227479706522",
    "3a207b2274797065223a20227265636f7264222c20226e616d65223a202273686f702e696e6e6572222c20226669656c",
    "6473223a205b7b226e616d65223a202278222c202274797065223a2022696e74227d5d7d7d2c207b2264656661756c74",
    "223a206e756c6c2c20226e616d65223a2022616e797468696e67222c202274797065223a205b226e756c6c222c202269",
    "6e74222c2022737472696e67225d7d5d7d00aaa444f8269cadf5921d3171826c360d04920202020a66697273740404d2",
    "9ec50280f8dc8ce5ebb106a69d9bc3d7684831323365343536372d653839622d313264332d613435362d343236363134",
    "31373430303002060001ff04026102620002026b0e00060254040002ff0000004830303030303030302d303030302d30",
    "3030302d303030302d303030303030303030303030000000000104046869aaa444f8269cadf5921d3171826c360d",
);
const ORDERS_DEFLATE: &str = concat!(
    "4f626a0104146176726f2e636f6465630e6465666c617465166176726f2e736368656d61bc0f7b2274797065223a2022",
    "7265636f7264222c20226e616d65223a202273686f702e6f72646572222c20226669656c6473223a205b7b226e616d65",
    "223a20226964222c202274797065223a20226c6f6e67227d2c207b2264656661756c74223a206e756c6c2c20226e616d",
    "65223a20226c6162656c222c202274797065223a205b226e756c6c222c2022737472696e67225d7d2c207b226e616d65",
    "223a20227072696365222c202274797065223a207b226c6f676963616c54797065223a2022646563696d616c222c2022",
    "707265636973696f6e223a2031302c20227363616c65223a20322c202274797065223a20226279746573227d7d2c207b",
    "226e616d65223a2022646179222c202274797065223a207b226c6f676963616c54797065223a202264617465222c2022",
    "74797065223a2022696e74227d7d2c207b226e616d65223a20226174222c202274797065223a207b226c6f676963616c",
    "54797065223a202274696d657374616d702d6d6963726f73222c202274797065223a20226c6f6e67227d7d2c207b226e",
    "616d65223a20226c6f63616c5f6174222c202274797065223a207b226c6f676963616c54797065223a20226c6f63616c",
    "2d74696d657374616d702d6d696c6c6973222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a2022",
    "756964222c202274797065223a207b226c6f676963616c54797065223a202275756964222c202274797065223a202273",
    "7472696e67227d7d2c207b226e616d65223a20227374617465222c202274797065223a207b2274797065223a2022656e",
    "756d222c20226e616d65223a202273686f702e7374617465222c202273796d626f6c73223a205b224e4557222c202250",
    "414944225d7d7d2c207b226e616d65223a2022626c6f62222c202274797065223a20226279746573227d2c207b226e61",
    "6d65223a202274616773222c202274797065223a207b2274797065223a20226172726179222c20226974656d73223a20",
    "22737472696e67227d7d2c207b226e616d65223a20226174747273222c202274797065223a207b2274797065223a2022",
    "6d6170222c202276616c756573223a20226c6f6e67227d7d2c207b226e616d65223a20226e6573746564222c20227479",
    "7065223a207b2274797065223a20227265636f7264222c20226e616d65223a202273686f702e696e6e6572222c202266",
    "69656c6473223a205b7b226e616d65223a202278222c202274797065223a2022696e74227d5d7d7d2c207b2264656661",
    "756c74223a206e756c6c2c20226e616d65223a2022616e797468696e67222c202274797065223a205b226e756c6c222c",
    "2022696e74222c2022737472696e67225d7d5d7d002157ee4ffd4c545da75e19d6bddef5e804da016362e24acb2c2a2e",
    "6161b934ef2853c38f3b3d4f5f6f645b3677f6e1eb191e8646c6a926a666e6baa9169649ba864629c6ba8940beae8991",
    "9999a189a1b989818101131b03e37f16a644a6240626a66c3e0636a6101606a6ff0c0c0c1e0650a08b858001a03a0646",
    "16968c4c002157ee4ffd4c545da75e19d6bddef5e8",
);
const ORDERS_SNAPPY: &str = concat!(
    "4f626a0104146176726f2e636f6465630c736e61707079166176726f2e736368656d61bc0f7b2274797065223a202272",
    "65636f7264222c20226e616d65223a202273686f702e6f72646572222c20226669656c6473223a205b7b226e616d6522",
    "3a20226964222c202274797065223a20226c6f6e67227d2c207b2264656661756c74223a206e756c6c2c20226e616d65",
    "223a20226c6162656c222c202274797065223a205b226e756c6c222c2022737472696e67225d7d2c207b226e616d6522",
    "3a20227072696365222c202274797065223a207b226c6f676963616c54797065223a2022646563696d616c222c202270",
    "7265636973696f6e223a2031302c20227363616c65223a20322c202274797065223a20226279746573227d7d2c207b22",
    "6e616d65223a2022646179222c202274797065223a207b226c6f676963616c54797065223a202264617465222c202274",
    "797065223a2022696e74227d7d2c207b226e616d65223a20226174222c202274797065223a207b226c6f676963616c54",
    "797065223a202274696d657374616d702d6d6963726f73222c202274797065223a20226c6f6e67227d7d2c207b226e61",
    "6d65223a20226c6f63616c5f6174222c202274797065223a207b226c6f676963616c54797065223a20226c6f63616c2d",
    "74696d657374616d702d6d696c6c6973222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a202275",
    "6964222c202274797065223a207b226c6f676963616c54797065223a202275756964222c202274797065223a20227374",
    "72696e67227d7d2c207b226e616d65223a20227374617465222c202274797065223a207b2274797065223a2022656e75",
    "6d222c20226e616d65223a202273686f702e7374617465222c202273796d626f6c73223a205b224e4557222c20225041",
    "4944225d7d7d2c207b226e616d65223a2022626c6f62222c202274797065223a20226279746573227d2c207b226e616d",
    "65223a202274616773222c202274797065223a207b2274797065223a20226172726179222c20226974656d73223a2022",
    "737472696e67227d7d2c207b226e616d65223a20226174747273222c202274797065223a207b2274797065223a20226d",
    "6170222c202276616c756573223a20226c6f6e67227d7d2c207b226e616d65223a20226e6573746564222c2022747970",
    "65223a207b2274797065223a20227265636f7264222c20226e616d65223a202273686f702e696e6e6572222c20226669",
    "656c6473223a205b7b226e616d65223a202278222c202274797065223a2022696e74227d5d7d7d2c207b226465666175",
    "6c74223a206e756c6c2c20226e616d65223a2022616e797468696e67222c202274797065223a205b226e756c6c222c20",
    "22696e74222c2022737472696e67225d7d5d7d00891af35dc9b2170dc1ceb6927751ff0e04f8018901f05e02020a6669",
    "7273740404d29ec50280f8dc8ce5ebb106a69d9bc3d7684831323365343536372d653839622d313264332d613435362d",
    "34323636313431373430303002060001ff04026102620002026b0e00060254040002ff000000483030300503002d0106",
    "3a0500110120000000000104046869c8a32fe8891af35dc9b2170dc1ceb6927751ff0e",
);
const ORDERS_ZSTANDARD: &str = concat!(
    "4f626a0104146176726f2e636f646563127a7374616e64617264166176726f2e736368656d61bc0f7b2274797065223a",
    "20227265636f7264222c20226e616d65223a202273686f702e6f72646572222c20226669656c6473223a205b7b226e61",
    "6d65223a20226964222c202274797065223a20226c6f6e67227d2c207b2264656661756c74223a206e756c6c2c20226e",
    "616d65223a20226c6162656c222c202274797065223a205b226e756c6c222c2022737472696e67225d7d2c207b226e61",
    "6d65223a20227072696365222c202274797065223a207b226c6f676963616c54797065223a2022646563696d616c222c",
    "2022707265636973696f6e223a2031302c20227363616c65223a20322c202274797065223a20226279746573227d7d2c",
    "207b226e616d65223a2022646179222c202274797065223a207b226c6f676963616c54797065223a202264617465222c",
    "202274797065223a2022696e74227d7d2c207b226e616d65223a20226174222c202274797065223a207b226c6f676963",
    "616c54797065223a202274696d657374616d702d6d6963726f73222c202274797065223a20226c6f6e67227d7d2c207b",
    "226e616d65223a20226c6f63616c5f6174222c202274797065223a207b226c6f676963616c54797065223a20226c6f63",
    "616c2d74696d657374616d702d6d696c6c6973222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a",
    "2022756964222c202274797065223a207b226c6f676963616c54797065223a202275756964222c202274797065223a20",
    "22737472696e67227d7d2c207b226e616d65223a20227374617465222c202274797065223a207b2274797065223a2022",
    "656e756d222c20226e616d65223a202273686f702e7374617465222c202273796d626f6c73223a205b224e4557222c20",
    "2250414944225d7d7d2c207b226e616d65223a2022626c6f62222c202274797065223a20226279746573227d2c207b22",
    "6e616d65223a202274616773222c202274797065223a207b2274797065223a20226172726179222c20226974656d7322",
    "3a2022737472696e67227d7d2c207b226e616d65223a20226174747273222c202274797065223a207b2274797065223a",
    "20226d6170222c202276616c756573223a20226c6f6e67227d7d2c207b226e616d65223a20226e6573746564222c2022",
    "74797065223a207b2274797065223a20227265636f7264222c20226e616d65223a202273686f702e696e6e6572222c20",
    "226669656c6473223a205b7b226e616d65223a202278222c202274797065223a2022696e74227d5d7d7d2c207b226465",
    "6661756c74223a206e756c6c2c20226e616d65223a2022616e797468696e67222c202274797065223a205b226e756c6c",
    "222c2022696e74222c2022737472696e67225d7d5d7d0073004510cc5dacfedb0d687f2f2c9c5c04fc0128b52ffd2089",
    "ad0300840602020a66697273740404d29ec50280f8dc8ce5ebb106a69d9bc3d7684831323365343536372d653839622d",
    "313264332d613435362d34323636313431373430303002060001ff04026102620002026b0e00060254040002ff000000",
    "48302d30000000000104046869040020139406157b5d06ce73004510cc5dacfedb0d687f2f2c9c5c",
);
const ORDERS_BZIP2: &str = concat!(
    "4f626a0104146176726f2e636f6465630a627a697032166176726f2e736368656d61bc0f7b2274797065223a20227265",
    "636f7264222c20226e616d65223a202273686f702e6f72646572222c20226669656c6473223a205b7b226e616d65223a",
    "20226964222c202274797065223a20226c6f6e67227d2c207b2264656661756c74223a206e756c6c2c20226e616d6522",
    "3a20226c6162656c222c202274797065223a205b226e756c6c222c2022737472696e67225d7d2c207b226e616d65223a",
    "20227072696365222c202274797065223a207b226c6f676963616c54797065223a2022646563696d616c222c20227072",
    "65636973696f6e223a2031302c20227363616c65223a20322c202274797065223a20226279746573227d7d2c207b226e",
    "616d65223a2022646179222c202274797065223a207b226c6f676963616c54797065223a202264617465222c20227479",
    "7065223a2022696e74227d7d2c207b226e616d65223a20226174222c202274797065223a207b226c6f676963616c5479",
    "7065223a202274696d657374616d702d6d6963726f73222c202274797065223a20226c6f6e67227d7d2c207b226e616d",
    "65223a20226c6f63616c5f6174222c202274797065223a207b226c6f676963616c54797065223a20226c6f63616c2d74",
    "696d657374616d702d6d696c6c6973222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a20227569",
    "64222c202274797065223a207b226c6f676963616c54797065223a202275756964222c202274797065223a2022737472",
    "696e67227d7d2c207b226e616d65223a20227374617465222c202274797065223a207b2274797065223a2022656e756d",
    "222c20226e616d65223a202273686f702e7374617465222c202273796d626f6c73223a205b224e4557222c2022504149",
    "44225d7d7d2c207b226e616d65223a2022626c6f62222c202274797065223a20226279746573227d2c207b226e616d65",
    "223a202274616773222c202274797065223a207b2274797065223a20226172726179222c20226974656d73223a202273",
    "7472696e67227d7d2c207b226e616d65223a20226174747273222c202274797065223a207b2274797065223a20226d61",
    "70222c202276616c756573223a20226c6f6e67227d7d2c207b226e616d65223a20226e6573746564222c202274797065",
    "223a207b2274797065223a20227265636f7264222c20226e616d65223a202273686f702e696e6e6572222c2022666965",
    "6c6473223a205b7b226e616d65223a202278222c202274797065223a2022696e74227d5d7d7d2c207b2264656661756c",
    "74223a206e756c6c2c20226e616d65223a2022616e797468696e67222c202274797065223a205b226e756c6c222c2022",
    "696e74222c2022737472696e67225d7d5d7d001fdd22abce18d4cfdd9f6a09886c90c804c202425a6839314159265359",
    "20fdbfc2000008dffff55100027fe00040040037681c004004000b010020000a00108402080040a0007230d0d1a19068",
    "320000d34da856434c850d0327a4da4f44001908559883b81be2041315c0dd267a75b1d38c1ea43f2d66044154acb500",
    "0242ab026222e6c846fe28c757c8d537a2d6657d586e544690d8da7cad317d39f467ded4be19eacdf03000cafc5dc914",
    "e1424083f6ff081fdd22abce18d4cfdd9f6a09886c90c8",
);
const ORDERS_XZ: &str = concat!(
    "4f626a0104146176726f2e636f64656304787a166176726f2e736368656d61bc0f7b2274797065223a20227265636f72",
    "64222c20226e616d65223a202273686f702e6f72646572222c20226669656c6473223a205b7b226e616d65223a202269",
    "64222c202274797065223a20226c6f6e67227d2c207b2264656661756c74223a206e756c6c2c20226e616d65223a2022",
    "6c6162656c222c202274797065223a205b226e756c6c222c2022737472696e67225d7d2c207b226e616d65223a202270",
    "72696365222c202274797065223a207b226c6f676963616c54797065223a2022646563696d616c222c20227072656369",
    "73696f6e223a2031302c20227363616c65223a20322c202274797065223a20226279746573227d7d2c207b226e616d65",
    "223a2022646179222c202274797065223a207b226c6f676963616c54797065223a202264617465222c20227479706522",
    "3a2022696e74227d7d2c207b226e616d65223a20226174222c202274797065223a207b226c6f676963616c5479706522",
    "3a202274696d657374616d702d6d6963726f73222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a",
    "20226c6f63616c5f6174222c202274797065223a207b226c6f676963616c54797065223a20226c6f63616c2d74696d65",
    "7374616d702d6d696c6c6973222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a2022756964222c",
    "202274797065223a207b226c6f676963616c54797065223a202275756964222c202274797065223a2022737472696e67",
    "227d7d2c207b226e616d65223a20227374617465222c202274797065223a207b2274797065223a2022656e756d222c20",
    "226e616d65223a202273686f702e7374617465222c202273796d626f6c73223a205b224e4557222c202250414944225d",
    "7d7d2c207b226e616d65223a2022626c6f62222c202274797065223a20226279746573227d2c207b226e616d65223a20",
    "2274616773222c202274797065223a207b2274797065223a20226172726179222c20226974656d73223a202273747269",
    "6e67227d7d2c207b226e616d65223a20226174747273222c202274797065223a207b2274797065223a20226d6170222c",
    "202276616c756573223a20226c6f6e67227d7d2c207b226e616d65223a20226e6573746564222c202274797065223a20",
    "7b2274797065223a20227265636f7264222c20226e616d65223a202273686f702e696e6e6572222c20226669656c6473",
    "223a205b7b226e616d65223a202278222c202274797065223a2022696e74227d5d7d7d2c207b2264656661756c74223a",
    "206e756c6c2c20226e616d65223a2022616e797468696e67222c202274797065223a205b226e756c6c222c2022696e74",
    "222c2022737472696e67225d7d5d7d00d6c7986900e147b00d9b245d8207daaf04d802fd377a585a000004e6d6b44602",
    "00210116000000742fe5a3e00088006c5d00016024d4761e8c7854a9ea0aec2a348d5fbb27364485cd98f61ed69320d0",
    "a78353006b682b9aa4950187197415de2c096e7f52410385e6466a3abb543358ec1d59ab809a66bfc2393a83103dfb1d",
    "15c01272918b78c6fe1ec3832c33efae33a8c69291d577fa9ce43bcf810000795cb79bfdb9d46900018801890100005e",
    "f8459db1c467fb020000000004595ad6c7986900e147b00d9b245d8207daaf",
);
const RECURSIVE: &str = concat!(
    "4f626a0104146176726f2e636f646563086e756c6c166176726f2e736368656d619a027b2274797065223a2022726563",
    "6f7264222c20226e616d65223a20226e6f6465222c20226669656c6473223a205b7b226e616d65223a202276616c7565",
    "222c202274797065223a2022696e74227d2c207b2264656661756c74223a206e756c6c2c20226e616d65223a20226e65",
    "7874222c202274797065223a205b226e756c6c222c20226e6f6465225d7d5d7d00d1fe53a1a3d041e66f6e4a69726d32",
    "8f020c020204020600d1fe53a1a3d041e66f6e4a69726d328f",
);
const DURATION: &str = concat!(
    "4f626a0104146176726f2e636f646563086e756c6c166176726f2e736368656d61c0067b2274797065223a2022726563",
    "6f7264222c20226e616d65223a202264222c20226669656c6473223a205b7b226e616d65223a20227370616e222c2022",
    "74797065223a207b226c6f676963616c54797065223a20226475726174696f6e222c202274797065223a202266697865",
    "64222c20226e616d65223a20227370616e222c202273697a65223a2031327d7d2c207b226e616d65223a202274222c20",
    "2274797065223a207b226c6f676963616c54797065223a202274696d652d6d696c6c6973222c202274797065223a2022",
    "696e74227d7d2c207b226e616d65223a2022746d222c202274797065223a207b226c6f676963616c54797065223a2022",
    "74696d652d6d6963726f73222c202274797065223a20226c6f6e67227d7d2c207b226e616d65223a2022616d6f756e74",
    "222c202274797065223a207b226c6f676963616c54797065223a2022646563696d616c222c2022707265636973696f6e",
    "223a2031322c20227363616c65223a20332c202274797065223a20226669786564222c20226e616d65223a2022616d6f",
    "756e74222c202273697a65223a20387d7d5d7d00f8e171e8b28319ddcffdaeaf004c26b3023a0e00000003000000fcce",
    "3800f8bbc603caa1c4de1b000000000012d687f8e171e8b28319ddcffdaeaf004c26b3",
);

#[test]
fn chunks_join_into_one_file() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    let config = json!({"path": path, "block_rows": 3});
    let (l, status) = Loader::lock(start(Role::Sink, config).unwrap(), "t", "run").unwrap();
    l.prepare(&pairs(), WriteMode::Replace, &status).unwrap();
    let first: Vec<_> = (0..10).map(|i| pair(i, "v")).collect();
    let second: Vec<_> = (10..25).map(|i| pair(i, "v")).collect();
    l.write(&pairs(), 0, &first).unwrap();
    l.commit(0, false, first.len()).unwrap();
    l.write(&pairs(), 1, &second).unwrap();
    l.commit(1, true, second.len()).unwrap();
    let rows: Vec<_> = (0..25).map(|i| pair(i, "v")).collect();
    assert_eq!(read_files(&pairs(), &[path]).unwrap(), rows);
}

#[test]
fn errors_and_saved_roles_start() {
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path().join("t.avro")});
    start(Role::Errors, config.clone()).unwrap();
    start(Role::Saved, config).unwrap();
}

#[test]
fn widening_between_files() {
    let dir = tempdir().unwrap();
    let add = |name: &str, schema: &str, row: V| {
        put(&dir.path().join("t").join(name), &written(schema, &[row])).unwrap();
    };
    let one = |ty: &str| {
        format!(r#"{{"type":"record","name":"r","fields":[{{"name":"a","type":{ty}}}]}}"#)
    };
    add("1.avro", &one(r#""float""#), record(vec![("a", V::Float(1.5))]));
    add("2.avro", &one(r#""double""#), record(vec![("a", V::Double(2.5))]));
    let got = read_with(json!({"path": dir.path()}), "t", 1, 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Float64);
    assert_eq!(got.rows.len(), 2);

    let dir = tempdir().unwrap();
    let add = |name: &str, schema: &str, row: V| {
        put(&dir.path().join("t").join(name), &written(schema, &[row])).unwrap();
    };
    add("1.avro", &one(r#""int""#), record(vec![("a", V::Int(7))]));
    add(
        "2.avro",
        &one(r#"{"type":"bytes","logicalType":"decimal","precision":50,"scale":2}"#),
        record(vec![("a", V::Decimal(apache_avro::Decimal::new([1, 0]).unwrap()))]),
    );
    let got = read_with(json!({"path": dir.path()}), "t", 1, 0).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::NumericText);
    let mut rows = got.rows;
    rows.sort();
    assert_eq!(rows, [vec![t("2.56")], vec![t("7")]]);
}

#[test]
fn values_that_do_not_fit_are_refused() {
    // A decimal with more digits than its schema allows.
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":3,"scale":1}}]}"#;
    let content = written(
        schema,
        &[record(vec![("d", V::Decimal(apache_avro::Decimal::new([0x30, 0x39]).unwrap()))])],
    );
    let got = read_bytes(&content, json!({}), 1).unwrap();
    assert_eq!(got.rejected.count, 1);
    assert!(got.rejected.samples[0].contains("more digits"), "{:?}", got.rejected);

    // A time of day outside the day.
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"t","type":{"type":"int","logicalType":"time-millis"}}]}"#;
    let content = written(schema, &[record(vec![("t", V::TimeMillis(86_400_000))])]);
    let got = read_bytes(&content, json!({}), 1).unwrap();
    assert_eq!(got.rejected.count, 1);

    // A smallint mark on a value too large for it.
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"n","type":"int","elver.type":"smallint"}]}"#;
    let content = written(schema, &[record(vec![("n", V::Int(40_000))])]);
    let got = read_bytes(&content, json!({}), 1).unwrap();
    assert_eq!(got.schema.fields[0].ty, T::Int16);
    assert_eq!(got.rejected.count, 1);
}

#[test]
fn a_header_only_file_has_no_rows() {
    let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;
    let content = written(schema, &[]);
    let got = read_bytes(&content, json!({}), 0).unwrap();
    assert_eq!(got.rows.len(), 0);
    assert_eq!(got.schema.fields[0].name, "id");
}

#[test]
fn sink_values_that_do_not_fit_fail_the_load() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    let table = table(&[("j", T::Json)]);
    let refused =
        load(&json!({"path": path}), "run", WriteMode::Replace, &table, &[vec![t("nope")]])
            .err()
            .unwrap();
    assert!(refused.message.contains("not JSON"), "{refused}");
}

/// Bytes past what 128 bits hold are not just dropped: the sign would change with them.
#[test]
fn large_decimals_keep_their_sign() {
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"n","type":{"type":"bytes","logicalType":"decimal","precision":40}},
        {"name":"l","type":{"type":"array","items":
            {"type":"bytes","logicalType":"decimal","precision":40}}}]}"#;
    let row = |first: u8, filler: u8| {
        let mut bytes = vec![first, filler];
        bytes.resize(17, 0);
        let decimal = V::Decimal(apache_avro::Decimal::new(&bytes).unwrap());
        record(vec![("n", decimal.clone()), ("l", V::Array(vec![decimal]))])
    };
    let got = read_bytes(&written(schema, &[row(0, 0x80), row(0xff, 0x7f)]), json!({}), 0).unwrap();
    let positive = "170141183460469231731687303715884105728";
    // -(2^128) + 0x7f * 2^120, which is -(2^127) - 2^120.
    let negative = "-171470411456254147604591110776164450304";
    assert_eq!(
        got.rows,
        [
            vec![t(positive), t(&format!("[{positive}]"))],
            vec![t(negative), t(&format!("[{negative}]"))],
        ]
    );
}

/// With `nanoseconds: text`, a column that is nanoseconds in one file is text, and what other
/// files hold in microseconds or milliseconds is written as text too.
#[test]
fn text_of_times_that_are_not_nanoseconds() {
    let dir = tempdir().unwrap();
    let add = |name: &str, unit: &str, value: V| {
        let schema = format!(
            r#"{{"type":"record","name":"r","fields":[
                {{"name":"at","type":{{"type":"long","logicalType":"{unit}"}}}}]}}"#
        );
        let content = written(&schema, &[record(vec![("at", value)])]);
        put(&dir.path().join("t").join(name), &content).unwrap();
    };
    add("1.avro", "timestamp-nanos", V::TimestampNanos(1));
    add("2.avro", "timestamp-micros", V::TimestampMicros(1));
    add("3.avro", "timestamp-millis", V::TimestampMillis(1));
    let config = json!({"path": dir.path(), "nanoseconds": "text"});
    let mut got = read_with(config, "t", 1, 0).unwrap().rows;
    got.sort();
    assert_eq!(
        got,
        [
            vec![t("1970-01-01T00:00:00.000000001Z")],
            vec![t("1970-01-01T00:00:00.000001Z")],
            vec![t("1970-01-01T00:00:00.001Z")],
        ]
    );
}

/// The program, allowed this much memory for its data.
fn limited(dir: &std::path::Path, kilobytes: u64) -> String {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join("limited.sh");
    let script = format!("#!/bin/sh\nulimit -d {kilobytes}\nexec {PROGRAM} \"$@\"\n");
    fs::write(&path, script).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path.to_str().unwrap().to_string()
}

/// A file compressed as a whole is read as it is decompressed, however large it is.
#[test]
fn packed_files_need_little_memory() {
    let schema = r#"{"type":"record","name":"r","fields":[{"name":"s","type":"string"}]}"#;
    // One block of one row, a megabyte of the same letter.
    let value = "a".repeat(1 << 20);
    let file = written(schema, &[record(vec![("s", V::String(value.clone()))])]);
    let sync = &file[file.len() - 16..];
    let start = file.windows(16).position(|w| w == sync).unwrap() + 16;
    let dir = tempdir().unwrap();
    for name in ["1.avro.gz", "2.avro.gz"] {
        let path = dir.path().join("t").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let out = fs::File::create(&path).unwrap();
        let mut out = flate2::write::GzEncoder::new(out, flate2::Compression::fast());
        out.write_all(&file[..start]).unwrap();
        for _ in 0..100 {
            out.write_all(&file[start..]).unwrap();
        }
        out.finish().unwrap();
    }
    let program = limited(dir.path(), 150_000);
    let config = json!({"path": dir.path().join("t"), "stream": "t"});
    let source = driver::start(&program, Role::Source, &config, &[]).unwrap();
    driver::open(&source, &[driver::stream("t")], None, ReadMode::Table).unwrap();
    let plan = driver::plan(&source, 0, driver::spec(2)).unwrap();
    let got = driver::read_to_end(&source, plan).unwrap();
    assert_eq!(got.rows.len(), 200);
    assert_eq!(got.rows[199], vec![t(&value)]);
}

/// A row with a cursor that cannot be loaded is refused, also if the cursor is not loaded.
#[test]
fn bad_cursors_of_columns_that_are_not_loaded() {
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"id","type":"long"},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-nanos"}}]}"#;
    let row = |id, at| record(vec![("id", V::Long(id)), ("at", V::TimestampNanos(at))]);
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    put(&path, &written(schema, &[row(1, 5000), row(2, 5001)])).unwrap();
    let source = start(Role::Source, json!({"path": path})).unwrap();
    driver::open(&source, &[driver::stream("t")], Some("at"), ReadMode::Table).unwrap();
    let value = CursorValue::TimestampMicros { micros: 0, utc: true };
    let window = Window {
        cursor: "at".into(),
        lower: Some(Bound { value, inclusive: true }),
        upper: None,
        include_nulls: false,
    };
    let columns = Some(vec!["id".to_string()]);
    let spec = ReadSpec { columns, window: Some(window), max_rejected: 1, ..driver::spec(1) };
    let plan = driver::plan(&source, 0, spec).unwrap();
    let got = driver::read_to_end(&source, plan).unwrap();
    assert_eq!((got.rows, got.rejected.count), (vec![vec![int(1)]], 1));
}

/// Names Avro forbids are escaped, and must not then be a name that is taken.
#[test]
fn escaped_names_that_collide() {
    let names = ["a b", "a_x20_b", "_1a", "1a", "a_x20_b_2"];
    let columns: Vec<_> = names.iter().map(|n| (*n, T::Int64)).collect();
    let table = TableDef::new("t", &columns, &[]);
    let rows = vec![(0..5).map(int).collect::<Row>()];
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    load(&json!({"path": path}), "run", WriteMode::Replace, &table, &rows).unwrap();
    let got = read_with(json!({"path": path}), "t", 1, 0).unwrap();
    let read: Vec<_> = got.schema.fields.iter().map(|f| &f.name[..]).collect();
    assert_eq!(read, names);
    assert_eq!(got.rows, rows);
}

/// Text in a JSON column is checked without limits JSON does not have.
#[test]
fn json_that_is_deep_or_has_large_numbers() {
    let table = TableDef::new("t", &[("j", T::Json)], &[]);
    let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
    let rows = vec![vec![t(&deep)], vec![t("{\"n\":1e400}")]];
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    load(&json!({"path": path}), "run", WriteMode::Replace, &table, &rows).unwrap();
    assert_eq!(read_with(json!({"path": path}), "t", 1, 0).unwrap().rows, rows);
}

#[test]
fn keys_folders_and_file_sizes() {
    let dir = tempdir().unwrap();
    let table = table(&[("place", T::Text), ("n", T::Int64)]);
    let rows: Vec<Row> = (0..3000).map(|n| vec![t(["a", "b c"][n % 2]), int(n as i64)]).collect();
    let config = json!({
        "path": dir.path(), "partition_by": "place", "max_file_size": "1KB", "block_rows": 100,
        "compression": "none",
    });
    load(&config, "a", WriteMode::Append, &table, &rows).unwrap();
    let path = dir.path().join("t");
    assert!(visible(&path.join("place=a")).unwrap().len() > 2);

    let got = read_with(json!({"path": path, "stream": "t"}), "t", 4, 0).unwrap();
    let mut back: Vec<Row> = got.rows.iter().map(|r| vec![r[1].clone(), r[0].clone()]).collect();
    back.sort_by(|a, b| a[1].order(&b[1]));
    assert_eq!(back, rows);
    // Without partitions, folders are only folders.
    let config = json!({"path": path, "stream": "t", "partitions": false});
    let got = read_with(config, "t", 2, 0).unwrap();
    assert_eq!(got.schema.fields.len(), 1);

    let discover = |key: Value| -> Result<Vec<StreamInfo>> {
        let config = json!({"path": path, "stream": "t", "key": key});
        match start(Role::Source, config)?.call(Request::Discover)? {
            Response::Streams { streams } => Ok(streams),
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(discover(json!("n")).unwrap()[0].primary_key, ["n"]);
    let refused = discover(json!("missing")).err().unwrap();
    assert_eq!(refused.class, ErrorClass::Config, "{refused}");
}

/// A file of one block with these bytes, which may be anything.
fn raw_file(schema: &str, rows: u8, data: &[u8]) -> Vec<u8> {
    let mut file = written(schema, &[]);
    let sync = file[file.len() - 16..].to_vec();
    let zigzag = |n: usize, out: &mut Vec<u8>| {
        let mut n = n << 1;
        while n >= 0x80 {
            out.push(n as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    };
    zigzag(usize::from(rows), &mut file);
    zigzag(data.len(), &mut file);
    file.extend_from_slice(data);
    file.extend(sync);
    file
}

/// Columns that are not asked for are stepped over, whatever their type.
#[test]
fn every_type_read_and_stepped_over() {
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"nothing","type":"null"},
        {"name":"yes","type":"boolean"},
        {"name":"small","type":"float"},
        {"name":"fixed","type":{"type":"fixed","name":"f","size":2}},
        {"name":"pick","type":{"type":"enum","name":"e","symbols":["A","B"]}},
        {"name":"uid","type":{"type":"fixed","name":"u","size":16,"logicalType":"uuid"}},
        {"name":"raw_uid","type":{"type":"bytes","logicalType":"uuid"}},
        {"name":"money","type":{"type":"fixed","name":"m","size":4,"logicalType":"decimal",
            "precision":8,"scale":2}},
        {"name":"any","type":{"type":"bytes","logicalType":"big-decimal"}},
        {"name":"span","type":{"type":"fixed","name":"d","size":12,"logicalType":"duration"}},
        {"name":"map","type":{"type":"map","values":"long"}},
        {"name":"list","type":{"type":"array","items":"u"}},
        {"name":"inner","type":{"type":"record","name":"i","fields":[
            {"name":"a","type":["null","f"]},{"name":"b","type":"d"}]}},
        {"name":"end","type":"long"}]}"#;
    let big: apache_avro::BigDecimal = "-12.50".parse().unwrap();
    let span = apache_avro::Duration::new(
        apache_avro::Months::new(0),
        apache_avro::Days::new(0),
        apache_avro::Millis::new(0),
    );
    let uid = apache_avro::Uuid::from_bytes([7; 16]);
    let row = record(vec![
        ("nothing", V::Null),
        ("yes", V::Boolean(true)),
        ("small", V::Float(0.5)),
        ("fixed", V::Fixed(2, vec![1, 2])),
        ("pick", V::Enum(1, "B".into())),
        ("uid", V::Uuid(uid)),
        ("raw_uid", V::Uuid(uid)),
        ("money", V::Decimal(apache_avro::Decimal::new([0, 0, 0x30, 0x39]).unwrap())),
        ("any", V::BigDecimal(big)),
        ("span", V::Duration(span)),
        ("map", V::Map([("k".to_string(), V::Long(1))].into())),
        ("list", V::Array(vec![V::Uuid(uid), V::Uuid(uid)])),
        (
            "inner",
            record(vec![
                ("a", V::Union(1, Box::new(V::Fixed(2, vec![3, 4])))),
                ("b", V::Duration(span)),
            ]),
        ),
        ("end", V::Long(9)),
    ]);
    let content = written(schema, &[row]);
    let got = read_bytes(&content, json!({}), 0).unwrap();
    let uid = Cell::Bytes(vec![7; 16]);
    let text = "07070707-0707-0707-0707-070707070707";
    assert_eq!(
        got.rows[0][..12],
        [
            Cell::Null,
            Cell::Bool(true),
            Cell::float(0.5),
            Cell::Bytes(vec![1, 2]),
            t("B"),
            uid.clone(),
            uid,
            Cell::decimal(12345),
            t("-12.50"),
            t("PT0S"),
            t("{\"k\":1}"),
            t(&format!("[\"{text}\",\"{text}\"]")),
        ]
    );
    assert_eq!(got.rows[0][12], t(r#"{"a":"\\x0304","b":"PT0S"}"#));

    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    put(&path, &content).unwrap();
    let source = start(Role::Source, json!({"path": path})).unwrap();
    driver::open(&source, &[driver::stream("t")], None, ReadMode::Table).unwrap();
    let spec = ReadSpec { columns: Some(vec!["end".into()]), ..driver::spec(1) };
    let plan = driver::plan(&source, 0, spec).unwrap();
    assert_eq!(driver::read_to_end(&source, plan).unwrap().rows, [vec![int(9)]]);
}

/// Data that is not what the schema says.
#[test]
fn corrupt_values_fail_the_load() {
    let fails = |ty: &str, data: &[u8], why: &str| {
        let schema =
            format!(r#"{{"type":"record","name":"r","fields":[{{"name":"v","type":{ty}}}]}}"#);
        let refused = read_bytes(&raw_file(&schema, 1, data), json!({}), 10).err().unwrap();
        assert_eq!(refused.class, ErrorClass::BadData, "{ty}: {refused}");
        assert!(refused.message.contains(why), "{ty}: {refused}");
    };
    fails(r#""boolean""#, &[2], "neither true nor false");
    fails(r#""long""#, &[0x80], "cut off");
    fails(r#""long""#, &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f], "too long");
    fails(r#""long""#, &[2, 2], "bytes left over");
    fails(r#""int""#, &[0x80, 0x80, 0x80, 0x80, 0x80, 0x01], "too large");
    fails(r#""double""#, &[0; 7], "ends before");
    fails(r#""string""#, &[2, 0xff], "not valid UTF-8");
    fails(r#""string""#, &[1], "negative length");
    fails(r#""string""#, &[20, b'a'], "ends before");
    fails(r#"["null","long"]"#, &[4], "a choice its schema lacks");
    fails(r#"{"type":"string","logicalType":"uuid"}"#, &[2, b'x'], "uuid is not one");
    // Four milliard nulls in a few bytes.
    let nulls = r#"{"type":"array","items":"null"}"#;
    fails(nulls, &[0x80, 0x80, 0x80, 0x80, 0x20, 0], "more items than it holds");
    // A list in a list, however deep, is refused and not a crash.
    let list = r#"{"type":"record","name":"n","fields":[{"name":"n","type":["null","n"]}]}"#;
    let mut deep = vec![2; 10_000];
    deep.push(0);
    fails(list, &deep, "nested too deeply");
    // One that can still be stepped over refuses only its row.
    let schema =
        format!(r#"{{"type":"record","name":"r","fields":[{{"name":"v","type":{list}}}]}}"#);
    let mut deep = vec![2; 1_000];
    deep.push(0);
    let got = read_bytes(&raw_file(&schema, 1, &deep), json!({}), 1).unwrap();
    assert_eq!(got.rejected.count, 1);
    assert!(got.rejected.samples[0].contains("512"), "{:?}", got.rejected);
}

/// A rejected row is kept as JSON, also what a folder gives it.
#[test]
fn rejected_rows_keep_their_content() {
    let dir = tempdir().unwrap();
    let schema = r#"{"type":"record","name":"r","fields":[
        {"name":"id","type":"long"},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-nanos"}},
        {"name":"x","type":"double"}]}"#;
    let row =
        record(vec![("id", V::Long(7)), ("at", V::TimestampNanos(1)), ("x", V::Double(f64::NAN))]);
    put(&dir.path().join("t/day=2026-01-31/1.avro"), &written(schema, &[row])).unwrap();
    let source = start(Role::Source, json!({"path": dir.path()})).unwrap();
    let (good, bad) = driver::bad_rows(&source, "t", None, &[]).unwrap();
    assert_eq!(good, 0);
    let content = &bad[0].3;
    for part in [
        "\"id\":7",
        "1970-01-01T00:00:00.000000001Z",
        "a value JSON cannot hold",
        "\"day\":\"2026-01-31\"",
    ] {
        assert!(content.contains(part), "{content}");
    }
}

/// A few bytes that would be gigabytes are refused, with little memory.
#[test]
fn blocks_that_would_be_huge() {
    let schema = r#"{"type":"record","name":"r","fields":[{"name":"b","type":"bytes"}]}"#;
    let parsed = apache_avro::Schema::parse_str(schema).unwrap();
    let codec = apache_avro::Codec::Deflate(Default::default());
    let mut writer = apache_avro::Writer::with_codec(&parsed, vec![], codec).unwrap();
    writer.append_value_ref(&record(vec![("b", V::Bytes(vec![0; 300 << 20]))])).unwrap();
    let file = writer.into_inner().unwrap();
    assert!(file.len() < 1 << 20);
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.avro");
    put(&path, &file).unwrap();
    let program = limited(dir.path(), 900_000);
    let config = json!({"path": path});
    let source = driver::start(&program, Role::Source, &config, &[]).unwrap();
    driver::open(&source, &[driver::stream("t")], None, ReadMode::Table).unwrap();
    let plan = driver::plan(&source, 0, driver::spec(1)).unwrap();
    let refused = driver::read_to_end(&source, plan).unwrap_err();
    assert_eq!(refused.class, ErrorClass::BadData, "{refused}");
    assert!(refused.message.contains("larger than 256 MB"), "{refused}");
}
