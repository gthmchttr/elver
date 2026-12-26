//! What the conformance suite cannot know about JSON and files.

mod common;

use common::{content, put, read_files, visible};
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::errors::keep;
use elver_testkit::lock;
use elver_testkit::lookup;
use elver_testkit::peer::{Capture, Feed};
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::process::Command;
use std::time::Duration;
use tempfile::{tempdir, TempDir};
use ColumnType as T;

fn start(role: Role, config: Value) -> Result<Client> {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-json"));
    let client = Client::spawn(command, Duration::from_secs(20))?;
    client.call(Request::Configure { role, config, streams: vec![] })?;
    Ok(client)
}

struct Got {
    schema: Schema,
    rows: Vec<Row>,
    rejected: Rejected,
    end: ReadEnd,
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
    let Response::ReadFinished(end) = source.call(Request::FinishRead)? else { panic!() };
    Ok(Got { schema: plan.schema, rows, rejected, end, partitions })
}

fn read_with(config: Value, stream: &str, partitions: u32, max_rejected: u64) -> Result<Got> {
    let source = start(Role::Source, config)?;
    open(&source, stream, ReadMode::Table)?;
    read(&source, plan(&source, partitions, max_rejected)?)
}

/// One file `t.json`, read with these settings on top of its path.
fn parse(text: impl AsRef<[u8]>, settings: Value) -> Result<Got> {
    let dir = tempdir()?;
    fs::write(dir.path().join("t.json"), text)?;
    read_with(with(json!({"path": dir.path().join("t.json")}), settings), "t", 1, 0)
}

fn with(mut config: Value, more: Value) -> Value {
    config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    config
}

fn names(schema: &Schema) -> Vec<&str> {
    schema.fields.iter().map(|f| f.name.as_str()).collect()
}

fn int(v: i64) -> Cell {
    Cell::Int(v)
}
use Cell::Null;
fn t(v: &str) -> Cell {
    Cell::text(v)
}

/// Each case is one value of the key `v` in rows after each other.
fn typed(values: &[&str]) -> Result<Got> {
    let lines = values.iter().map(|v| format!("{{\"v\": {v}}}\n")).collect::<String>();
    parse(lines, json!({}))
}

#[test]
fn inferred_types_say_what_the_values_say() {
    use ColumnType::*;
    let cases: &[(&[&str], T)] = &[
        (&["1", "null", "-20", "0"], Int64),
        (&["9223372036854775807", "-9223372036854775808"], Int64),
        // One more than fits, which a double would hold by chance.
        (&["9223372036854775808"], NumericText),
        (&["1", "12345678901234567890123"], NumericText),
        (&["1", "1.0"], Float64),
        (&["1", "2.5", "1E5", "-0", "-0.0"], Float64),
        (&["9007199254740993", "0.5"], NumericText),
        (&["0.1234567890123456789"], NumericText),
        (&["1e400"], NumericText),
        (&["1e-400"], NumericText),
        (&["1.5", "\"NaN\"", "\"-Infinity\""], Float64),
        (&["1", "\"NaN\""], Float64),
        (&["\"NaN\""], Text),
        (&["true", "false", "null"], Bool),
        (&["true", "1"], Json),
        (&["1", "\"1\""], Json),
        (&["\"a\"", "[]"], Json),
        (&["{\"a\": 1}", "[1]"], Json),
        (&["null"], Json),
        // Text stays text, whatever it looks like. Only dates are always written as text.
        (&["\"12\""], Text),
        (&["\"true\""], Text),
        (&["\"2024-02-29\"", "null"], Date),
        (&["\"2024-02-30\""], Text),
        (&["\"2024-01-01T10:00:00.5\"", "\"2024-01-01 10:00:00\""], Timestamp { utc: false }),
        (&["\"2024-01-01T10:00:00Z\"", "\"2024-01-01T10:00:00+05:30\""], Timestamp { utc: true }),
        (&["\"2024-01-01T10:00:00Z\"", "\"2024-01-01T10:00:00\""], Text),
        (&["\"2024-01-01T10:00:00.1234567Z\""], Text),
        (&["\"10:30\""], Text),
        (&["\"\""], Text),
    ];
    for (values, ty) in cases {
        let got = typed(values).unwrap_or_else(|e| panic!("{values:?}: {e}"));
        assert_eq!(got.schema.fields[0].ty, *ty, "{values:?}");
        if matches!(ty, NumericText | Json) {
            // Exactly as written.
            let raw = |v: &&str| if *v == "null" { Null } else { t(v) };
            let expected: Vec<Row> = values.iter().map(|v| vec![raw(v)]).collect();
            assert_eq!(got.rows, expected);
        }
    }
}

/// The sample says one thing, a later row another. Nothing may be rounded, cut or nulled.
#[test]
fn a_value_that_breaks_the_inferred_type_is_a_bad_row() {
    for (usual, odd) in [
        ("12", "1.5"),
        ("12", "12.0"),
        ("12", "99999999999999999999"),
        ("12", "\"13\""),
        ("12", "true"),
        ("12", "[7]"),
        ("1.25", "0.1234567890123456789"),
        ("1.25", "9223372036854775808"),
        ("1.25", "1e400"),
        ("1.25", "\"2.5\""),
        ("\"a\"", "77"),
        ("\"a\"", "false"),
        ("\"a\"", "{\"b\": 1}"),
        ("\"a\"", "\"\\ud800\""),
        ("true", "5"),
        ("true", "\"true\""),
        ("\"2024-01-01\"", "\"2024-01-01 10:00:00\""),
        ("\"2024-01-01\"", "20240101"),
        ("\"2024-01-01T10:00:00Z\"", "\"2024-01-01T10:00:00\""),
        ("12345678901234567890", "\"12345678901234567891\""),
    ] {
        let mut text = String::new();
        let mut line = |v: &str| text += &format!("{{\"id\": 1, \"odd one\": {v}}}\n");
        (0..200).for_each(|_| line(usual));
        line(odd);
        line(usual);
        let e = parse(&text, json!({"sample_rows": 50})).err().expect(odd);
        assert_eq!(e.class, ErrorClass::BadRows, "{odd}: {e}");
        assert!(e.message.starts_with("t.json, line 201, column \"odd one\": "), "{e}");
        assert!(!e.message.contains(odd), "the value is in the message: {e}");
        assert!(e.message.contains("use types"), "{e}");
        if !odd.contains("ud800") {
            // Looking at every row finds a type that fits all.
            assert_eq!(parse(&text, json!({"sample_rows": 0})).unwrap().rows.len(), 202);
            let set = json!({"sample_rows": 50, "types": {"odd one": "json"}});
            assert_eq!(parse(&text, set).unwrap().rows[200], [int(1), t(odd)]);
        }
    }
}

#[test]
fn types_that_are_set_take_what_fits() {
    let read = |ty: &str, value: &str| -> Result<Cell> {
        let settings = json!({"types": {"v": ty}});
        Ok(parse(format!("{{\"v\": {value}}}\n"), settings)?.rows.remove(0).remove(0))
    };
    let good = [
        ("bigint", "7", int(7)),
        ("bigint", "7.0", int(7)),
        ("bigint", "7e2", int(700)),
        ("bigint", "9223372036854775807.0", int(i64::MAX)),
        ("smallint", "\"7\"", int(7)),
        ("text", "7.10", t("7.10")),
        ("text", "true", t("true")),
        ("text", "[1, 2]", t("[1, 2]")),
        ("text", "\"\\u00e9\\ud83c\\udf89\"", t("é🎉")),
        ("json", "\"a\\n\"", t("\"a\\n\"")),
        ("json", "null", t("null")),
        ("text", "null", Null),
        (
            "decimal(38,3)",
            "12345678901234567890123456789012345.67",
            Cell::decimal(12345678901234567890123456789012345670),
        ),
        ("decimal(38,3)", "\"-1.5\"", Cell::decimal(-1500)),
        ("numeric", "1.50", t("1.50")),
        ("double", "\"Infinity\"", Cell::float(f64::INFINITY)),
        ("double", "0.1234567890123456789", Cell::float(0.123_456_789_012_345_68)),
        ("binary", "\"\\\\x00Ff\"", Cell::Bytes(vec![0, 255])),
        ("binary", "\"\\u005cx00ff\"", Cell::Bytes(vec![0, 255])),
        ("date", "\"2024\\u002d01-01\"", int(19_723)),
    ];
    for (ty, value, expected) in good {
        assert_eq!(read(ty, value).unwrap_or_else(|e| panic!("{ty} {value}: {e}")), expected);
    }
    for (ty, value) in [
        ("bigint", "7.5"),
        ("bigint", "9223372036854775808.0"),
        ("smallint", "40000"),
        ("smallint", "4e4"),
        ("bigint", "[7]"),
        ("double", "1e400"),
        ("decimal(4,2)", "1.234"),
        ("decimal(4,2)", "123.4"),
        ("bool", "\"maybe\""),
        ("uuid", "12345678901234567890123456789012"),
        ("timestamp", "1700000000"),
        ("binary", "\"\\\\x0\""),
        ("binary", "\"\\\\\\\\x00\""),
        ("numeric", "1e9999999"),
    ] {
        let e = read(ty, value).err().unwrap_or_else(|| panic!("{ty} {value}"));
        assert!(e.message.contains("line 1, column \"v\""), "{e}");
    }
}

/// Missing keys are null. Keys that come after the sample are never dropped in silence.
#[test]
fn keys_that_come_and_go() {
    let got = parse("{\"a\":1}\n{\"b\":\"x\",\"a\":2}\n{\"b\":null}\n{}\n", json!({})).unwrap();
    assert_eq!(names(&got.schema), ["a", "b"]);
    let expected = [[int(1), Null], [int(2), t("x")], [Null, Null], [Null, Null]];
    assert_eq!(got.rows, expected);

    let mut text = "{\"a\": 1}\n".repeat(200);
    text += "{\"a\": 2, \"late one\": {\"x\":  1}}\n{\"a\": 3}\n";
    let sample = json!({"sample_rows": 50});
    let e = parse(&text, sample.clone()).err().unwrap();
    assert_eq!(e.class, ErrorClass::BadRows);
    assert!(e.message.contains("line 201: the key \"late one\" was not in the first"), "{e}");
    let set = with(sample.clone(), json!({"types": {"late one": "json"}}));
    let got = parse(&text, set).unwrap();
    assert_eq!(names(&got.schema), ["a", "late one"]);
    assert_eq!(got.rows[199..], [[int(1), Null], [int(2), t("{\"x\":  1}")], [int(3), Null]]);
    assert_eq!(parse(&text, json!({"sample_rows": 0})).unwrap().rows.len(), 202);

    // Whoever names the columns does not want the others.
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("t.json"), &text).unwrap();
    let source = start(Role::Source, with(sample, json!({"path": dir.path()}))).unwrap();
    open(&source, "t", ReadMode::Table).unwrap();
    let spec = ReadSpec {
        columns: Some(vec!["a".into()]),
        window: None,
        target_partitions: 1,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    };
    let planned = source.call(Request::PlanRead { stream: 0, spec }).unwrap();
    let Response::ReadPlan(plan) = planned else { panic!() };
    assert_eq!(read(&source, plan).unwrap().rows.len(), 202);
}

#[test]
fn records_that_are_no_rows() {
    let good = "{\"a\": 1}\n";
    for (line, why) in [
        ("{\"a\": 1, \"a\": 1}", "the key \"a\" is there twice"),
        ("{\"a\": 1, \"\\u0061\": 1}", "the key \"a\" is there twice"),
        ("[1]", "not an object"),
        ("{\"a\": 1", "the line ends in the middle"),
        ("{\"a\": 1}, ", "something follows"),
        ("{\"a\": NaN}", "a value is expected"),
        ("{\"a\": +1}", "a value is expected"),
        ("{\"a\": 01}", "leading zeros"),
        ("{'a': 1}", "a key in quotes"),
        ("{\"a\": \"\t\"}", "control character"),
        ("{\"a\": [1,]}", "a value is expected"),
    ] {
        let e = parse(format!("{good}\n{line}\n{good}"), json!({})).err().expect(line);
        assert_eq!(e.class, ErrorClass::BadRows, "{e}");
        assert!(e.message.starts_with("t.json, line 3: ") && e.message.contains(why), "{e}");
    }
    let bytes = b"{\"a\": \"x\"}\n{\"a\": \"\xff\"}\n";
    let e = parse(bytes, json!({})).err().unwrap();
    assert!(e.message.contains("line 2, column \"a\": not valid UTF-8"), "{e}");
    for blank in [2, 700_000] {
        let e = parse("\n".repeat(blank) + good + "oops\n", json!({})).err().unwrap();
        assert!(e.message.starts_with(&format!("t.json, line {}: ", blank + 2)), "{e}");
    }
    // In a list, records have numbers.
    let e = parse("[{\"a\": 1},\n\n 5]", json!({})).err().unwrap();
    assert!(e.message.starts_with("t.json, record 2: not an object"), "{e}");

    for (text, part) in [
        ("{\n  \"items\": [{\"a\": 1}]\n}", "set records"),
        ("", "no columns"),
        ("[]", "no columns"),
        ("{}\n", "no columns"),
    ] {
        let e = parse(text, json!({})).err().expect(text);
        assert!(e.message.contains(part), "{e}");
    }
}

#[test]
fn a_list_wherever_it_is() {
    let expected = [[int(1)], [int(2)]];
    let inside =
        "\u{feff}{\"data\": {\"n\": 2, \"items\": [{\"a\": 1},\n{\"a\": 2}]}, \"next\": null}";
    let at = json!({"records": "data.items"});
    assert_eq!(parse(inside, at.clone()).unwrap().rows, expected);
    // One answer of an API on each line.
    let page = |i: i64| format!("{{\"data\": {{\"items\": [{{\"a\": {i}}}]}}}}\n");
    assert_eq!(parse(page(1) + &page(2), at.clone()).unwrap().rows, expected);
    assert_eq!(parse(" \n[ {\"a\": 1}, {\"a\": 2} ]\n", json!({})).unwrap().rows, expected);
    assert_eq!(parse("\u{feff}{\"a\": 1}\r\n{\"a\": 2}", json!({})).unwrap().rows, expected);
    let e = parse("{\"data\": []}", at).err().unwrap();
    assert!(e.message.contains("\"items\" is not in an object"), "{e}");
    // What is left over after a break is never skipped, however many bad rows are allowed.
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.json");
    fs::write(&path, "[{\"a\": 1}, {\"a\": 2}, {\"a\": ").unwrap();
    assert!(read_with(json!({"path": path}), "t", 1, 100).is_err());
}

/// Several megabytes, with a bad row in each quarter.
#[test]
fn partitions_give_the_same_rows_and_the_right_lines() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("big.ndjson");
    let (mut text, mut expected, mut bad) = (String::new(), vec![], vec![]);
    let pad = "z}\\n{".repeat(20);
    for i in 0..60_000 {
        if i % 15_000 == 10_000 {
            text += "{\"n\": \"oops\"}\n";
            bad.push(i + 1);
        } else {
            text += &format!("{{\"n\": {i}, \"s\": \"{pad}\"}}\n");
            expected.push(vec![int(i as i64), t(&pad.replace("\\n", "\n"))]);
        }
    }
    fs::write(&path, &text).unwrap();
    let config = json!({"path": path});
    assert_eq!(read_with(config.clone(), "big", 1, 10).unwrap().rows, expected);
    let mut many = read_with(config, "big", 4, 10).unwrap();
    assert_eq!(many.partitions, 4);
    many.rows.sort();
    expected.sort();
    assert_eq!(many.rows, expected);
    let line = |s: &String| {
        s.split("line ").nth(1).unwrap().split(',').next().unwrap().parse::<usize>().unwrap()
    };
    let mut found: Vec<_> = many.rejected.samples.iter().map(line).collect();
    found.sort();
    assert_eq!(found, bad);
}

#[test]
fn compressed_files_and_folders() {
    let mut gzip = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    let rows: String = (0..50_000).map(|i| format!("{{\"a\": {i}}}\n")).collect();
    gzip.write_all(rows.as_bytes()).unwrap();
    let gzip = gzip.finish().unwrap();
    let list = format!("[{}]", rows.trim_end().replace('\n', ",\n"));
    let zst = zstd::bulk::compress(list.as_bytes(), 1).unwrap();
    let dir = tempdir().unwrap();
    put(&dir.path().join("t/1.ndjson.gz"), &gzip).unwrap();
    put(&dir.path().join("t/2.json.zst"), &zst).unwrap();
    put(&dir.path().join("t/deep/3.jsonl"), rows.as_bytes()).unwrap();
    put(&dir.path().join("t/readme.txt"), b"not data").unwrap();
    let config = json!({"path": dir.path()});
    let got = read_with(config.clone(), "t", 4, 0).unwrap();
    assert_eq!((got.partitions, got.rows.len()), (3, 150_000));
    for (file, bytes) in [("t/1.ndjson.gz", &gzip), ("t/2.json.zst", &zst)] {
        put(&dir.path().join(file), &bytes[..bytes.len() - 30]).unwrap();
        let e = read_with(config.clone(), "t", 1, 1000).err().unwrap();
        assert!(e.class == ErrorClass::BadData && e.message.contains("cut short"), "{e}");
        put(&dir.path().join(file), bytes).unwrap();
    }
}

/// New keys in new files become new columns, and old ones keep their types.
#[test]
fn a_position_keeps_the_columns() {
    let dir = tempdir().unwrap();
    let write = |name: &str, text: &str| put(&dir.path().join(name), text.as_bytes()).unwrap();
    let config = json!({"path": dir.path(), "stream": "s"});
    let resume = |position: Option<Value>| -> Result<Got> {
        let source = start(Role::Source, config.clone())?;
        open(&source, "s", ReadMode::Resume { position, max_rows: None })?;
        read(&source, plan(&source, 2, 0)?)
    };
    write("1.json", "{\"id\": 1, \"v\": 1.5}\n");
    let first = resume(None).unwrap();
    write("2.json", "{\"v\": 2, \"new\": true, \"id\": 2}\n");
    let second = resume(first.end.position).unwrap();
    assert_eq!(names(&second.schema), ["id", "v", "new"]);
    assert_eq!(second.schema.fields[1].ty, T::Float64);
    assert_eq!(second.rows, [[int(2), Cell::float(2.0), Cell::Bool(true)]]);
    write("3.json", "{\"id\": 3, \"v\": \"none\"}\n");
    assert_eq!(resume(second.end.position).err().unwrap().class, ErrorClass::BadRows);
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

/// Out of JSON, into JSON and out again, in every form files can have.
#[test]
fn files_read_back_to_the_same_values() {
    let texts =
        ["", "NULL", " x ", "\"", "\\", "\r\n\t", "\0\u{1f}\u{7f}", "\u{feff}z", "é🎉", "7", "/"];
    let jsons = ["null", "{\"a\": [1.50, \"\\n\"]}", "[]", "\"x\"", "-0", "[\n1,\r\n 2 ]"];
    let numerics =
        ["1", "0.50", "1e400", "NaN", "-Infinity", "123456789012345678901234567890.1", "+5", ".5"];
    let columns = [
        ("i", T::Int64),
        ("a \"key\"\n", T::Text),
        ("f", T::Float64),
        ("r", T::Float32),
        ("d", T::Decimal { precision: 38, scale: 3 }),
        ("ts", T::Timestamp { utc: true }),
        ("day", T::Date),
        ("b", T::Binary),
        ("n", T::NumericText),
        ("j", T::Json),
        ("z", T::Bool),
    ];
    let table = table(&columns);
    let mut rows: Vec<Row> = vec![vec![Null; columns.len()]];
    let mut seed = 5u64;
    let mut random = || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (seed ^ (seed >> 29)) as i64
    };
    for i in 0..4000 {
        let r = random();
        let float = match i % 50 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => f64::NEG_INFINITY,
            3 => -0.0,
            _ => f64::from_bits(random() as u64),
        };
        rows.push(vec![
            int(r),
            t(texts[i % texts.len()]),
            Cell::float(float),
            Cell::float(f32::from_bits(random() as u32).into()),
            Cell::decimal(i128::from(r) * i128::from(random() >> 8)),
            int(random() >> 1),
            int(random() >> 34),
            Cell::Bytes(r.to_be_bytes()[..i % 9].to_vec()),
            t(numerics[i % numerics.len()]),
            t(jsons[i % jsons.len()]),
            Cell::Bool(i % 3 == 0),
        ]);
    }
    let types = json!({"i": "bigint", "a \"key\"\n": "text", "f": "double", "r": "real",
        "d": "decimal(38,3)", "ts": "timestamptz", "day": "date", "b": "binary", "n": "numeric",
        "j": "json", "z": "bool"});
    // Line breaks between values become spaces, as each row has one line.
    let expected: Vec<Row> = rows
        .iter()
        .map(|r| {
            let mut r = r.clone();
            if r[9] == t("[\n1,\r\n 2 ]") {
                r[9] = t("[ 1,   2 ]");
            }
            r
        })
        .collect();
    for (path, settings) in [
        ("out", json!({})),
        ("out", json!({"format": "array", "compression": "zstd"})),
        ("out/{stream}.ndjson.gz", json!({})),
        ("out/{stream}.json", json!({"format": "array"})),
        ("out/{stream}.json.gz", json!({"format": "array"})),
    ] {
        let dir = tempdir().unwrap();
        let sink = with(json!({"path": dir.path().join(path)}), settings.clone());
        load(&sink, "a", WriteMode::Replace, &table, &rows).unwrap();
        let source = json!({"path": dir.path().join("out"), "types": types});
        let got = read_with(source, "t", 1, 0).unwrap_or_else(|e| panic!("{path} {settings}: {e}"));
        let at = |n: &str| got.schema.fields.iter().position(|f| f.name == n).unwrap();
        assert_eq!(got.rows.len(), rows.len());
        for (a, b) in got.rows.iter().zip(&expected) {
            for ((name, _), b) in columns.iter().zip(b) {
                assert_eq!(a[at(name)], *b, "{path} {settings} {name}");
            }
        }
    }
}

#[test]
fn what_a_written_file_looks_like() {
    let dir = tempdir().unwrap();
    let table = table(&[("id", T::Int64), ("v", T::Text), ("j", T::Json)]);
    let rows = [vec![int(1), Null, Null], vec![int(2), t("a"), t("null")]];
    let config = json!({"path": dir.path()});
    load(&config, "a", WriteMode::Append, &table, &rows).unwrap();
    load(&with(config, json!({"format": "array"})), "b", WriteMode::Append, &table, &rows).unwrap();
    let files = visible(&dir.path().join("t")).unwrap();
    let names: Vec<_> = files.iter().map(|f| f.file_name().unwrap().to_str().unwrap()).collect();
    assert_eq!(names, ["t-000001.ndjson", "t-000002.json"]);
    let first = "{\"id\":1,\"v\":null}";
    let second = "{\"id\":2,\"v\":\"a\",\"j\":null}";
    assert_eq!(content(&files[0]).unwrap(), format!("{first}\n{second}\n"));
    assert_eq!(content(&files[1]).unwrap(), format!("[\n{first},\n{second}\n]\n"));

    let bad = [vec![int(1), Null, t("{\"a\": 1} {")]];
    let one = json!({"path": dir.path().join("one.json")});
    assert!(load(&one, "c", WriteMode::Replace, &table, &bad).is_err());
    assert!(!dir.path().join("one.json").exists());
}

/// The runner may repeat a commit that failed. The list must not end twice.
#[test]
fn a_list_is_closed_once_when_a_commit_is_repeated() {
    let table = pairs();
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path().join("out"), "format": "array"});
    let (l, status) = Loader::lock(&config, "t", "run").unwrap();
    l.prepare(&table, WriteMode::Append, &status).unwrap();
    l.write(&table, 0, &[pair(1, "a")]).unwrap();
    let folder = dir.path().join("out/t");
    let _ = fs::remove_dir(&folder);
    fs::write(&folder, "in the way").unwrap();
    l.commit(0, true, 1).unwrap_err();
    fs::remove_file(&folder).unwrap();
    l.commit(0, true, 1).unwrap();
    assert_eq!(read_files(&table, &visible(&folder).unwrap()).unwrap(), [pair(1, "a")]);
}

/// The commas between rows must be right however the rows are spread, and with none at all.
#[test]
fn lists_from_many_lanes_and_chunks() {
    let table = pairs();
    let big = "x".repeat(300_000);
    let rows = |(from, to): (i64, i64)| (from..to).map(|i| pair(i, &big)).collect::<Vec<_>>();
    // The first row of each lane and the one after its last, for each chunk.
    let loads: [&[&[(i64, i64)]]; 5] = [
        &[&[(0, 0)]],
        &[&[(0, 0)], &[(0, 1)], &[(1, 1)], &[(1, 9), (9, 9), (9, 20)]],
        &[&[(0, 3), (3, 3)], &[(3, 3)]],
        &[&[], &[(0, 12), (12, 13)]],
        &[&[], &[]],
    ];
    for path in ["{stream}.json", "{stream}.json.gz", "{stream}.json.zst", "out"] {
        for chunks in loads {
            let dir = tempdir().unwrap();
            let config = json!({"path": dir.path().join(path), "format": "array"});
            let (l, status) = Loader::lock(&config, "t", "run").unwrap();
            l.prepare(&table, WriteMode::Replace, &status).unwrap();
            for (n, lanes) in chunks.iter().enumerate() {
                for lane in *lanes {
                    l.write(&table, n as u32, &rows(*lane)).unwrap();
                }
                let count = lanes.iter().map(|(a, b)| (b - a) as usize).sum();
                l.commit(n as u32, n + 1 == chunks.len(), count).unwrap();
            }
            let files = if path == "out" {
                visible(&dir.path().join("out/t")).unwrap()
            } else {
                vec![dir.path().join(path.replace("{stream}", "t"))]
            };
            let mut got = read_files(&table, &files).unwrap();
            got.sort();
            let total = chunks.iter().copied().flatten().map(|(a, b)| b - a).sum();
            assert_eq!(got, rows((0, total)), "{path} {chunks:?}");
        }
    }
}

/// Chunks of a replace survive the process, but only for the run they belong to.
#[test]
fn a_replace_in_chunks_goes_on_after_a_crash() {
    for (path, format) in
        [("out", "lines"), ("{stream}.json", "array"), ("{stream}.json.gz", "array")]
    {
        let one_file = path != "out";
        let dir = tempdir().unwrap();
        let config = json!({"path": dir.path().join(path), "format": format});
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
        ("out", "out/t_errors/t_errors-000001.ndjson"),
        ("{stream}.json", "t_errors.json"),
        ("one.jsonl.gz", "t_errors.jsonl.gz"),
    ] {
        let dir = dir.path().join(path.replace(['{', '}'], ""));
        fs::create_dir(&dir).unwrap();
        let config = json!({"path": dir.join(path)});
        let row = keep(&start(Role::Errors, config.clone()).unwrap(), &dir, "t_errors").unwrap();
        assert!(dir.join(file).exists(), "{file}");

        let saved = start(Role::Saved, config).unwrap();
        open(&saved, "t_errors", ReadMode::Table).unwrap();
        let got = read(&saved, plan(&saved, 1, 0).unwrap()).unwrap();
        assert_eq!((names(&got.schema), got.rows), (names(&errors_schema()), vec![row]), "{file}");
    }
}

#[test]
fn settings_are_checked() {
    let refused = |role, settings: Value| {
        start(role, with(json!({"path": "x"}), settings)).err().expect("refused").message
    };
    for (role, settings, part) in [
        (Role::Source, json!({"records": "a..b"}), "data.items"),
        (Role::Source, json!({"types": {"a": "strng"}}), "type of \"a\""),
        (Role::Source, json!({"sample_rows": -1}), "0 or more"),
        (Role::Sink, json!({"path": "x-{stream}.dat"}), "must end in .ndjson, .jsonl or .json"),
        (Role::Sink, json!({"path": "x.json", "compression": "gzip"}), "file name"),
    ] {
        let message = refused(role, settings);
        assert!(message.contains(part), "{message}");
    }
}

/// Reads everything with bad rows kept: how many were good, and the source, line, column, content
/// and header of each bad one.
type Kept = (String, Option<i64>, String, String, String);
fn kept(config: Value, columns: Option<&[&str]>, required: &[&str]) -> (usize, Vec<Kept>) {
    let source = start(Role::Source, config).unwrap();
    open(&source, "t", ReadMode::Table).unwrap();
    let list = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
    let spec = ReadSpec {
        columns: columns.map(list),
        window: None,
        target_partitions: 2,
        max_rejected: u64::MAX,
        required: list(required),
        keep_rejected: true,
    };
    let Response::ReadPlan(plan) = source.call(Request::PlanRead { stream: 0, spec }).unwrap()
    else {
        panic!()
    };
    let good = read(&source, plan).unwrap().rows.len();
    let dir = tempdir().unwrap();
    let lane = LaneSpec::new(dir.path(), "bad").unwrap();
    let capture = Capture::bind(&lane).unwrap();
    let request = Request::ReadRejected { stream: 0, lane, run_id: "r".into() };
    let waiting = source.send(request).unwrap();
    let sent = capture.accept(|| None).unwrap();
    let rows = capture.read(sent, &errors_schema()).unwrap();
    waiting.wait().unwrap();
    let text = |c: &Cell| match c {
        Null => String::new(),
        Cell::Text(text) => text.clone(),
        other => panic!("{other:?}"),
    };
    let line = |c: &Cell| match c {
        Cell::Int(n) => Some(*n),
        _ => None,
    };
    let row = |r: &Row| (text(&r[3]), line(&r[4]), text(&r[5]), text(&r[7]), text(&r[9]));
    let mut rows: Vec<_> = rows.iter().map(row).collect();
    rows.sort();
    (good, rows)
}

#[test]
fn bad_rows_are_kept_as_they_were() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.json");
    let row = |line, column: &str, raw: &str| {
        ("t.json".into(), Some(line), column.into(), raw.into(), String::new())
    };
    let types = json!({"id": "bigint", "a \"b\"": "text"});
    let lines =
        "{\"id\": 1}\n  {\"id\": \"x\", \"a \\\"b\\\"\":\"\\u00e9\", \"c\":[1]} \r\n{\"id\":\n";
    fs::write(&path, lines).unwrap();
    let config = json!({"path": path, "types": types});
    let whole = "{\"id\": \"x\", \"a \\\"b\\\"\":\"\\u00e9\", \"c\":[1]}";
    let all = vec![row(2, "id", whole), row(3, "", "{\"id\":")];
    assert_eq!(kept(config.clone(), None, &[]), (1, all));
    let some = vec![row(2, "id", "{\"id\":\"x\",\"a \\\"b\\\"\":\"\\u00e9\"}"), row(3, "", "")];
    assert_eq!(kept(config, Some(&["id", "a \"b\""]), &[]), (1, some));

    // Records of a list are counted, and may take several lines.
    fs::write(&path, "[{\"id\": 1},\n {\"id\":\n null} , {\"id\": 3}]").unwrap();
    let bad = vec![row(2, "id", "{\"id\":\n null}")];
    assert_eq!(kept(json!({"path": path}), None, &["id"]), (2, bad));
}
