//! What the conformance suite cannot know about files.

mod common;

use common::{content, from_text, put, read_files, visible};
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::peer::{Capture, Feed};
use elver_testkit::{lock, lookup, Load};
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::Command;
use std::time::Duration;
use tempfile::{tempdir, TempDir};
use ColumnType as T;

fn start(role: Role, config: Value) -> Result<Client> {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-csv"));
    let client = Client::spawn(command, Duration::from_secs(20))?;
    client.call(Request::Configure { role, config, streams: vec![] })?;
    Ok(client)
}

fn start_with(role: Role, config: &Value, own: &[(&str, Value)]) -> Result<Client> {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-csv"));
    let client = Client::spawn(command, Duration::from_secs(20))?;
    let own = own.iter().map(|(s, v)| StreamSettings { stream: id(s), settings: v.clone() });
    client.call(Request::Configure { role, config: config.clone(), streams: own.collect() })?;
    Ok(client)
}

fn discover(config: Value) -> Result<Vec<StreamInfo>> {
    match start(Role::Source, config)?.call(Request::Discover)? {
        Response::Streams { streams } => Ok(streams),
        other => panic!("{other:?}"),
    }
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

/// One file `t.csv`, read with these settings on top of its path.
fn parse(text: impl AsRef<[u8]>, settings: Value) -> Result<Got> {
    let dir = tempdir()?;
    fs::write(dir.path().join("t.csv"), text)?;
    read_with(with(json!({"path": dir.path().join("t.csv")}), settings), "t", 1, 0)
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

fn types_of(columns: &[&[&str]]) -> Vec<T> {
    let mut text: String = (0..columns.len()).map(|i| format!("c{i},")).collect();
    text += "end\n";
    for row in 0..columns.iter().map(|c| c.len()).max().unwrap() {
        columns.iter().for_each(|c| text += &format!("{},", c.get(row).unwrap_or(&"")));
        text += "x\n";
    }
    let got = parse(text, json!({})).unwrap();
    got.schema.fields.into_iter().map(|f| f.ty).take(columns.len()).collect()
}

#[test]
fn inference_never_changes_what_a_value_says() {
    let text: &[&[&str]] = &[
        &["007", "12"],                                   // leading zeros
        &["02134"],                                       // postcode
        &["9223372036854775808"],                         // one more than fits
        &["12345678901234567890123"],                     // a huge number
        &["1", "2", "x"],                                 // mixed
        &["1.9", "1.10", "1.11"],                         // versions
        &["1E5", "2E10"],                                 // codes
        &["1.", "2."],                                    // labels
        &["+4915112345", "+44123"],                       // phone numbers
        &["-0", "00"],                                    //
        &["0.1234567890123456789"],                       // more digits than a double has
        &["9007199254740993.5"],                          //
        &["1,5".trim_end_matches(",5"), " 2"],            // spaces
        &["01/02/2024"],                                  // day or month first?
        &["2024-02-30"],                                  // no such day
        &["2024-01-01", "2024-01-01 10:00:00"],           // mixed
        &["2024-01-01 10:00:00.1234567"],                 // finer than microseconds
        &["2024-01-01 10:00:00", "2024-01-01T10:00:00Z"], // with and without zone
        &["10:30", "11:45:00"],                           // times or durations
        &["yes", "no"],                                   //
        &["true", "1"],                                   //
        &["NaN"],                                         // maybe a name
        &["0x10"],                                        //
        &["1_000"],                                       //
        &["550e8400-e29b-41d4-a716-446655440000"],        //
        &[""],                                            // nothing to go by
    ];
    for (column, ty) in text.iter().zip(types_of(text)) {
        assert_eq!(ty, T::Text, "{column:?}");
    }
    let typed: &[(&[&str], T)] = &[
        (&["1", "", "-20"], T::Int64),
        (&["9223372036854775807", "-9223372036854775808"], T::Int64),
        (&["0.10", "1.50", "20.00"], T::Float64),
        (&["1", "2.5", "1e-05"], T::Float64),
        (&["0.30000000000000004", "0.10000000000000001"], T::Float64),
        (&["1.5", "NaN", "-inf"], T::Float64),
        (&["2024-02-29"], T::Date),
        (&["2024-01-01 10:00:00", "2024-01-01T10:00:00.5"], T::Timestamp { utc: false }),
        (&["2024-01-01T10:00:00Z", "2024-01-01 10:00:00+05:30"], T::Timestamp { utc: true }),
        (&["true", "False"], T::Bool),
    ];
    let columns: Vec<&[&str]> = typed.iter().map(|(c, _)| *c).collect();
    for ((column, expected), ty) in typed.iter().zip(types_of(&columns)) {
        assert_eq!(ty, *expected, "{column:?}");
    }
}

/// The sample says number, a later row does not. Nothing may be rounded, cut or nulled.
#[test]
fn a_value_that_breaks_the_inferred_type_is_a_bad_row() {
    for (usual, odd) in [
        ("12", "0123"),
        ("12", "1.5"),
        ("12", "99999999999999999999"),
        ("12", "secret"),
        ("1.25", "0.1234567890123456789"),
        ("1.25", "01.5"),
        ("2024-01-01", "2024-01-01 10:00:00"),
        ("2024-01-01 10:00:00", "2024-01-01 10:00:00Z"),
        ("true", "1"),
    ] {
        let mut text = "id,odd one\n".to_string();
        (0..200).for_each(|i| text += &format!("{i},{usual}\n"));
        text += &format!("200,{odd}\n201,{usual}\n");
        let e = parse(&text, json!({"sample_rows": 50})).err().expect(odd);
        assert_eq!(e.class, ErrorClass::BadRows, "{odd}: {e}");
        assert!(e.message.starts_with("t.csv, line 202, column \"odd one\": "), "{e}");
        assert!(!e.message.contains(odd), "the value is in the message: {e}");
        assert!(e.message.contains("use types"), "{e}");
        // Looking at every row finds a type that fits all.
        let all = parse(&text, json!({"sample_rows": 0})).unwrap();
        assert_eq!(all.rows.len(), 202);
        // With a type set by the user it is a matter of what the type can hold.
        let set = parse(&text, json!({"sample_rows": 50, "types": {"odd one": "text"}})).unwrap();
        assert_eq!(set.rows[200], [int(200), t(odd)]);
    }
}

#[test]
fn null_and_empty_text_differ() {
    let got = parse("a,b\n,\"\"\n\"x\"\"y\",\"1,\r\n2\"\r\n\n3,", json!({})).unwrap();
    assert_eq!(got.rows, [[Null, t("")], [t("x\"y"), t("1,\r\n2")], [t("3"), Null]]);
    let nulls = json!({"null": ["", "NULL"]});
    let got = parse("a,b\nNULL,\"NULL\"\n,\"\"\n", nulls.clone()).unwrap();
    assert_eq!(got.rows, [[Null, t("NULL")], [Null, t("")]]);
    let quoted = with(nulls, json!({"quoted_null": true}));
    let got = parse("a,b\n\"1\",\"NULL\"\n\"\",\"\"\n", quoted).unwrap();
    assert_eq!(got.rows, [[int(1), Null], [Null, Null]]);
    let got = parse("a,b\n,NA\n", json!({"null": "NA"})).unwrap();
    assert_eq!(got.rows, [[t(""), Null]]);
    // With one column an empty line is the only way to write null.
    let got = parse("a\n1\n\n3", json!({})).unwrap();
    assert_eq!(got.rows, [[int(1)], [Null], [int(3)]]);
}

#[test]
fn dialects_headers_and_marks() {
    let expected = [vec![int(1), t("x;y")], vec![int(2), Null]];
    let got = parse("\u{feff}a;b\r\n1;'x;y'\r\n2;", json!({"delimiter": ";", "quote": "'"}));
    let got = got.unwrap();
    assert_eq!((names(&got.schema), &got.rows[..]), (vec!["a", "b"], &expected[..]));
    let none = json!({"header": false, "delimiter": "\\t", "quote": ""});
    let got = parse("\u{feff}\"1\t5\" x\n", none).unwrap();
    assert_eq!(
        (names(&got.schema), &got.rows[0]),
        (vec!["column1", "column2"], &vec![t("\"1"), t("5\" x")])
    );
    let named = json!({"header": false, "columns": ["n", "m"], "skip_rows": 2});
    let got = parse("report,\n\"made today\n3,4\n", named).unwrap();
    assert_eq!((names(&got.schema), &got.rows[0]), (vec!["n", "m"], &vec![int(3), int(4)]));
    // A quote right after the mark still starts a field.
    let got = parse("\u{feff}\"a,b\",c\n\"1\",2\n", json!({})).unwrap();
    assert_eq!(names(&got.schema), ["a,b", "c"]);

    for (text, settings, part) in [
        ("a;b\n1;2\n", json!({}), "delimiter: ';'"),
        ("a,b,a\n", json!({}), "columns 1 and 3"),
        ("a\rb\r1\r2", json!({}), "CR only"),
        ("", json!({}), "no columns"),
        ("a,b\n1,2\n", json!({"types": {"c": "int"}}), "no column \"c\""),
        ("a,b\n1,2\n", json!({"key": ["c"]}), "no column \"c\""),
    ] {
        let e = parse(text, settings).err().expect(text);
        assert!(e.message.contains(part), "{e}");
    }
    let utf16: Vec<u8> = "\u{feff}a,b\n".encode_utf16().flat_map(u16::to_le_bytes).collect();
    assert!(parse(utf16, json!({})).err().unwrap().message.contains("UTF-16"));
}

#[test]
fn broken_rows_say_where_they_are() {
    let bad = |text: &[u8], line: u32, why: &str| {
        let e = parse(text, json!({})).err().unwrap();
        assert_eq!(e.class, ErrorClass::BadRows, "{e}");
        assert!(e.message.starts_with(&format!("t.csv, line {line}")), "{e}");
        assert!(e.message.contains(why), "{e}");
    };
    bad(b"a,b\n1,\"x\ny\"\n2\n", 4, "1 field, but the other rows have 2");
    bad(b"a,b\n1,\"x\"y\n", 2, "text after a closing quote");
    bad(b"a,b\n1,x\n2,\xff\n", 3, "column \"b\": not valid UTF-8");
    let e = parse("a,b\n1,x\n2,\"y\n3,z\n", json!({})).err().unwrap();
    assert!(e.message.contains("never closed, in the row starting at line 3"), "{e}");
}

/// Everything after it is lost, so it is not one bad row that may be tolerated.
#[test]
fn an_open_quote_fails_whatever_is_allowed() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.csv");
    fs::write(&path, "a,b\n1,x\n2,\"y\n3,z\n").unwrap();
    assert!(read_with(json!({"path": path}), "t", 1, 100).is_err());
}

/// Larger than one piece, with quotes everywhere, and a bad row in each quarter.
#[test]
fn partitions_give_the_same_rows_and_the_right_lines() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("big.csv");
    let (mut text, mut expected, mut lines, mut bad) = ("n,s\n".to_string(), vec![], 1, vec![]);
    for i in 0..120_000 {
        if i % 30_000 == 20_000 {
            text += "oops,\"\n\"\n";
            bad.push(lines + 1);
            lines += 2;
            continue;
        }
        let s = ["a,\"b\"\n9,\"x\"", "plain", "\",\"\n", "5\" x"][i % 4];
        text += &format!("{i},\"{}\"\n", s.replace('"', "\"\""));
        lines += 1 + s.matches('\n').count();
        expected.push(vec![int(i as i64), t(s)]);
    }
    let filler = "z".repeat(100);
    // Padding makes it several megabytes.
    let text = text.replace("plain", &filler);
    expected.iter_mut().filter(|r| r[1] == t("plain")).for_each(|r| r[1] = t(&filler));
    assert!(text.len() > 3 << 20, "{}", text.len());
    fs::write(&path, &text).unwrap();
    let config = json!({"path": path, "types": {"n": "bigint"}});
    let one = read_with(config.clone(), "big", 1, 10).unwrap();
    assert_eq!(one.rows, expected);
    let mut many = read_with(config, "big", 4, 10).unwrap();
    assert!(many.partitions > 2, "{} partitions", many.partitions);
    many.rows.sort();
    let mut sorted = expected;
    sorted.sort();
    assert_eq!(many.rows, sorted);
    assert_eq!(many.rejected.count, 4);
    let line = |s: &String| {
        let (_, at) = s.split_once("line").unwrap();
        let digits = at.trim_start_matches(['s', ' ']);
        digits.split([',', ' ', ':']).next().unwrap().parse::<usize>().unwrap()
    };
    let mut found: Vec<_> = many.rejected.samples.iter().map(line).collect();
    found.sort();
    assert_eq!(found, bad);
}

fn gzip(text: &str) -> Vec<u8> {
    let mut out = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    out.write_all(text.as_bytes()).unwrap();
    out.finish().unwrap()
}

#[test]
fn compressed_files_of_several_pieces() {
    let rows: String = (0..100_000).map(|i| format!("{i},\"x\n{i}\"\n")).collect();
    let (first, second) = rows.split_at(rows.len() / 2);
    let first = format!("a,b\n{first}");
    let zst = |t: &str| zstd::bulk::compress(t.as_bytes(), 1).unwrap();
    let dir = tempdir().unwrap();
    let whole = [("gz", [gzip(&first), gzip(second)]), ("zst", [zst(&first), zst(second)])];
    for (end, parts) in whole {
        let path = dir.path().join(format!("t.csv.{end}"));
        fs::write(&path, parts.concat()).unwrap();
        let got = read_with(json!({"path": path}), "t", 4, 0).unwrap();
        assert_eq!((got.partitions, got.rows.len()), (1, 100_000));
        assert_eq!(got.rows[99_999], [int(99_999), t("x\n99999")]);
        // Cut short is an error, not the end.
        let half = parts.concat();
        fs::write(&path, &half[..half.len() - 20]).unwrap();
        let e = read_with(json!({"path": path}), "t", 1, 1000).err().unwrap();
        assert!(e.class == ErrorClass::BadData && e.message.contains("cut short"), "{e}");
        fs::remove_file(path).unwrap();
    }
}

#[test]
fn files_folders_and_patterns_become_streams() {
    let dir = tempdir().unwrap();
    let write = |name: &str, text: &str| put(&dir.path().join(name), text.as_bytes()).unwrap();
    write("customers.csv", "id\n1\n");
    write("orders/2024/a.csv", "id,v\n1,x\n");
    write("orders/b.csv", "v,id,w\ny,2,5\n");
    write("orders/.hidden.csv", "broken");
    write("orders/readme.md", "not data");
    write("notes.md", "not data");
    write("odd[1].csv", "id\n9\n");
    write(".elver/orders/stage/staged.csv", "id\n0\n");
    let list = |config: Value| -> Vec<String> {
        discover(config).unwrap().into_iter().map(|s| s.id.name).collect()
    };
    let at = |p: &str| json!({"path": dir.path().join(p)});
    assert_eq!(list(at("")), ["customers", "odd[1]", "orders"]);
    assert_eq!(list(at("c*.csv")), ["customers"]);
    assert_eq!(list(at("odd[1].csv")), ["odd[1]"]);
    assert_eq!(list(at("orders")), ["2024", "b"]);
    assert_eq!(list(at("orders/**/*.csv")), ["a", "b"]);
    assert_eq!(list(at("**/*.csv")), ["a", "b", "customers", "odd[1]"]);
    assert_eq!(list(with(at("orders"), json!({"stream": "all"}))), ["all"]);

    // Columns go by name, and one that a file lacks is null.
    let got = read_with(at(""), "orders", 1, 0).unwrap();
    assert_eq!(names(&got.schema), ["id", "v", "w"]);
    let mut rows = got.rows;
    rows.sort();
    assert_eq!(rows, [[int(1), t("x"), Null], [int(2), t("y"), int(5)]]);

    write("orders.csv", "id\n1\n");
    assert!(discover(at("")).err().unwrap().message.contains("two streams"));
    assert!(discover(at("*.parquet")).err().unwrap().message.contains("no CSV files"));
}

#[test]
fn a_file_changed_in_place_fails_the_read() {
    for change in ["append", "rewrite"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t.csv");
        fs::write(&path, "a\n1\n2\n").unwrap();
        let source = start(Role::Source, json!({"path": path})).unwrap();
        open(&source, "t", ReadMode::Table).unwrap();
        let plan = plan(&source, 1, 0).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let mut file =
            fs::OpenOptions::new().write(true).append(change == "append").open(&path).unwrap();
        file.write_all(if change == "append" { b"3\n" } else { b"a\n1\n9\n" }).unwrap();
        let e = read(&source, plan).err().expect(change);
        assert!(e.class == ErrorClass::Transient && e.message.contains("changed"), "{e}");
    }
}

#[test]
fn a_position_keeps_types_and_outlives_the_files() {
    let dir = tempdir().unwrap();
    let write = |name: &str, text: &str| put(&dir.path().join(name), text.as_bytes()).unwrap();
    write("1.csv", "id,code\n1,A1\n");
    let config = json!({"path": dir.path(), "stream": "s"});
    let resume = |position: Option<Value>| -> Result<Got> {
        let source = start(Role::Source, config.clone())?;
        open(&source, "s", ReadMode::Resume { position, max_rows: None })?;
        read(&source, plan(&source, 2, 0)?)
    };
    let first = resume(None).unwrap();
    // On its own this file would have a numeric column.
    write("2.csv", "id,code\n2,22\n");
    fs::remove_file(dir.path().join("1.csv")).unwrap();
    let second = resume(first.end.position).unwrap();
    assert_eq!(second.schema, first.schema);
    assert_eq!(second.rows, [[int(2), t("22")]]);
    // All files were moved away: nothing new, and no error.
    fs::remove_file(dir.path().join("2.csv")).unwrap();
    let third = resume(second.end.position.clone()).unwrap();
    assert_eq!((third.rows.len(), &third.schema), (0, &first.schema));
    // One comes back: it was loaded before.
    write("1.csv", "id,code\n1,A1 and more\n");
    assert_eq!(resume(third.end.position).err().unwrap().class, ErrorClass::PositionLost);
    assert_eq!(resume(Some(json!(17))).err().unwrap().class, ErrorClass::PositionLost);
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
        Self::with(start(Role::Sink, config.clone())?, stream, run)
    }
    fn with(client: Client, stream: &str, run: &str) -> Result<(Self, TargetStatus)> {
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

/// Out of CSV, into CSV and out again, in every form files can have.
#[test]
fn files_read_back_to_the_same_values() {
    let texts =
        ["", "NULL", " x ", "a;b", "a,b", "'", "\"", "\r", "\n", "\u{feff}z", "é", "7", "-"];
    let columns = [
        ("i", T::Int64),
        ("t", T::Text),
        ("f", T::Float64),
        ("r", T::Float32),
        ("d", T::Decimal { precision: 38, scale: 3 }),
        ("ts", T::Timestamp { utc: true }),
        ("day", T::Date),
        ("b", T::Binary),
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
        rows.push(vec![
            int(r),
            t(texts[i % texts.len()]),
            Cell::float(f64::from_bits(random() as u64)),
            Cell::float(f32::from_bits(random() as u32).into()),
            Cell::decimal(i128::from(r) * i128::from(random() >> 8)),
            int(random() >> 1),
            int(random() >> 34),
            Cell::Bytes(r.to_be_bytes()[..i % 9].to_vec()),
        ]);
    }
    let types = json!({"types": {"i": "bigint", "t": "text", "f": "double", "r": "real",
        "d": "decimal(38,3)", "ts": "timestamptz", "day": "date", "b": "binary"}});
    for (path, settings) in [
        ("out", json!({})),
        ("out", json!({"compression": "zstd", "null": "NULL"})),
        ("out/{stream}.csv", json!({"delimiter": ";", "quote": "'"})),
        ("out/{stream}.csv.gz", json!({"null": "-"})),
        ("out/{stream}.tsv.zst", json!({})),
        // Characters that numbers and dates are made of.
        ("out/{stream}.csv", json!({"delimiter": "-", "quote": "."})),
        ("out/{stream}.csv", json!({"delimiter": "1", "quote": "x", "null": "0"})),
    ] {
        let dir = tempdir().unwrap();
        let sink = with(json!({"path": dir.path().join(path)}), settings.clone());
        load(&sink, "a", WriteMode::Replace, &table, &rows).unwrap();
        let mut source = with(json!({"path": dir.path().join("out")}), types.clone());
        for name in ["delimiter", "quote", "null"] {
            if let Some(v) = settings.get(name) {
                source[name] = v.clone();
            }
        }
        let got = read_with(source, "t", 1, 0).unwrap_or_else(|e| panic!("{path} {settings}: {e}"));
        assert_eq!(got.rows.len(), rows.len());
        for (a, b) in got.rows.iter().zip(&rows) {
            assert_eq!(a, b, "{path} {settings}");
        }
    }
}

/// At the start of a file a mark says how it is encoded, unless it is in quotes.
#[test]
fn text_that_looks_like_a_mark_survives_at_the_start() {
    let dir = tempdir().unwrap();
    let sink = json!({"path": dir.path().join("t.csv"), "header": false});
    let rows = [vec![t("\u{feff}x"), t("y")]];
    let table = table(&[("a", T::Text), ("b", T::Text)]);
    load(&sink, "a", WriteMode::Replace, &table, &rows).unwrap();
    assert_eq!(read_with(sink, "t", 1, 0).unwrap().rows, rows);
}

/// Whoever looks at any moment finds all rows of one load.
#[test]
fn a_replaced_folder_is_never_missing_or_mixed() {
    let dir = tempdir().unwrap();
    let (config, folder) = (json!({"path": dir.path()}), dir.path().join("t"));
    let table = pairs();
    let replace = |i: i64| {
        load(&config, &format!("r{i}"), WriteMode::Replace, &table, &[pair(i, "")]).unwrap()
    };
    replace(0);
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        let looks = s.spawn(|| {
            let mut looks = 0;
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                let inode = || fs::metadata(&folder).expect("the folder is gone").ino();
                let (before, files) = (inode(), visible(&folder).unwrap().len());
                // Or this looked into the old folder while that was being deleted.
                if inode() == before {
                    assert_eq!(files, 1);
                    looks += 1;
                }
            }
            looks
        });
        (1..60).for_each(replace);
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(looks.join().unwrap() > 20);
    });
}

#[test]
fn a_whole_load_from_folder_to_folder_and_on() {
    let dir = tempdir().unwrap();
    let write = |name: &str, text: &str| put(&dir.path().join(name), text.as_bytes()).unwrap();
    write("in/orders/1.csv", "id,v\n1,a\n2,\"\"\n");
    let source = start(Role::Source, json!({"path": dir.path().join("in")})).unwrap();
    let out = json!({"path": dir.path().join("out")});
    let run = |run_id: &str, resume| {
        let sink = start(Role::Sink, out.clone()).unwrap();
        let streams = [id("orders")];
        let lanes = tempdir().unwrap();
        let load = Load {
            source: &source,
            sink: &sink,
            streams: &streams,
            run_id,
            mode: WriteMode::Append,
            resume,
            partitions: 2,
            max_rejected: 0,
            lanes: lanes.path(),
        };
        load.run().unwrap().receipts[0].rows
    };
    assert_eq!(run("a", Some(None)), 2);
    assert_eq!(run("b", Some(None)), 0);
    write("in/orders/2.csv", "id,v\n3,\n");
    assert_eq!(run("c", Some(None)), 1);
    let files = visible(&dir.path().join("out/orders")).unwrap();
    let names: Vec<_> = files.iter().map(|f| f.file_name().unwrap().to_str().unwrap()).collect();
    assert_eq!(names, ["orders-000001.csv", "orders-000002.csv"], "a load without rows adds none");
    assert_eq!(content(&files[0]).unwrap(), "id,v\n1,a\n2,\"\"\n");
    assert_eq!(content(&files[1]).unwrap(), "id,v\n3,\n");
}

#[test]
fn a_single_file_is_only_replaced_and_belongs_to_one_stream() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("deep/out.csv");
    let config = json!({"path": path});
    let table = pairs();
    let e = load(&config, "a", WriteMode::Append, &table, &[]).err().unwrap();
    assert!(e.class == ErrorClass::Config && e.message.contains("folder"), "{e}");
    assert!(!path.exists());
    load(&config, "b", WriteMode::Replace, &table, &[pair(1, "x")]).unwrap();
    load(&config, "c", WriteMode::Replace, &table, &[pair(2, "y")]).unwrap();
    assert_eq!(read_files(&table, std::slice::from_ref(&path)).unwrap(), [pair(2, "y")]);
    let other = TableDef { name: "other".into(), ..table.clone() };
    let e = load(&config, "d", WriteMode::Replace, &other, &[]).err().unwrap();
    assert!(e.message.contains("{stream}"), "{e}");
    // Without the file its state is worth nothing.
    fs::remove_file(&path).unwrap();
    let (_l, status) = Loader::lock(&config, "t", "e").unwrap();
    assert!(status.last_commit.is_none() && status.schema.is_none());
}

/// Chunks of a replace survive the process, but only for the run they belong to.
#[test]
fn a_replace_in_chunks_goes_on_after_a_crash() {
    for (path, one_file) in [("out", false), ("{stream}.csv", true), ("{stream}.csv.gz", true)] {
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
fn replacing_a_folder_spares_files_of_others() {
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path()});
    let table = pairs();
    load(&config, "a", WriteMode::Append, &table, &[pair(1, "a")]).unwrap();
    load(&config, "b", WriteMode::Append, &table, &[pair(2, "b")]).unwrap();
    let mine = dir.path().join("t/mine.txt");
    fs::write(&mine, "keep").unwrap();
    let e = load(&config, "c", WriteMode::Replace, &table, &[]).err().unwrap();
    assert!(e.message.contains("mine.txt"), "{e}");
    assert!(mine.exists());
    fs::remove_file(mine).unwrap();
    load(&config, "d", WriteMode::Replace, &table, &[pair(3, "d")]).unwrap();
    let files = visible(&dir.path().join("t")).unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].file_name().unwrap(), "t-000003.csv", "names are never used again");
    assert_eq!(visible(&dir.path().join(".elver/t/stage")).unwrap().len(), 0);
}

/// The process died right after the commit, before the receipt had its final name, and someone
/// took the new file away. The next run must still see that it was committed.
#[test]
fn the_receipt_counts_from_the_rename_on() {
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path()});
    let table = pairs();
    load(&config, "a", WriteMode::Append, &table, &[pair(1, "a")]).unwrap();
    let old = fs::read(dir.path().join(".elver/t/state.json")).unwrap();
    load(&config, "b", WriteMode::Append, &table, &[pair(2, "b")]).unwrap();
    let home = dir.path().join(".elver/t");
    let rewind = || {
        fs::rename(home.join("state.json"), home.join("next.json")).unwrap();
        fs::write(home.join("state.json"), &old).unwrap();
    };
    rewind();
    fs::remove_file(dir.path().join("t/t-000002.csv")).unwrap();
    let (l, status) = Loader::lock(&config, "t", "c").unwrap();
    assert_eq!(status.last_commit.unwrap().run_id, "b");
    assert!(lookup(&l.client, "b", 0).unwrap().is_some());
    drop(l);
    // With the staged file still there it was not committed.
    let next: Value = serde_json::from_slice(&fs::read(home.join("state.json")).unwrap()).unwrap();
    rewind();
    fs::write(home.join("stage").join(next["staged"].as_str().unwrap()), "id,v\n").unwrap();
    let (l, status) = Loader::lock(&config, "t", "d").unwrap();
    assert_eq!(status.last_commit.unwrap().run_id, "a");
    assert!(lookup(&l.client, "b", 0).unwrap().is_none());
}

/// The suite's crash test covers folders. This one is for a path that names a file.
#[test]
fn a_single_file_and_its_receipt_agree_after_every_crash() {
    let rounds = std::env::var("ELVER_CONFORMANCE_ROUNDS").map_or(40, |n| n.parse().unwrap());
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.csv");
    let config = json!({"path": path});
    let table = pairs();
    let (mut holds, mut committed, mut died) = ("none".to_string(), 0, 0);
    for round in 0..rounds {
        let run = format!("run{round}");
        let rows: Vec<Row> = (0..50).map(|i| pair(i, &run)).collect();
        let (l, status) = Loader::lock(&config, "t", &run).unwrap();
        l.prepare(&table, WriteMode::Replace, &status).unwrap();
        l.write(&table, 0, &rows).unwrap();
        let waiting = l.send_commit(0, true, 50).unwrap();
        std::thread::sleep(Duration::from_micros((round * 137) % 4000));
        l.client.kill();
        let reported = waiting.wait().is_ok();
        drop(l);
        let (l, status) = Loader::lock(&config, "t", "look").unwrap();
        let found = lookup(&l.client, &run, 0).unwrap().is_some();
        assert!(found || !reported);
        if found {
            holds = run;
            committed += 1;
        } else {
            died += 1;
        }
        let last = status.last_commit.map_or("none".into(), |r| r.run_id);
        assert_eq!(last, holds);
        if path.exists() {
            let rows = from_text(&fs::read_to_string(&path).unwrap());
            assert_eq!(rows.len(), 51);
            assert!(rows[1..].iter().all(|r| r[1].as_deref() == Some(&holds)));
        } else {
            assert_eq!(holds, "none");
        }
    }
    println!("{committed} commits happened, {died} did not");
}

#[test]
fn links_are_followed_and_settings_checked() {
    let dir = tempdir().unwrap();
    let real = dir.path().join("real/data.csv");
    put(&real, b"id,v\n").unwrap();
    let link = dir.path().join("link.csv");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    load(&json!({"path": link}), "a", WriteMode::Replace, &pairs(), &[pair(1, "x")]).unwrap();
    assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(fs::read_to_string(&real).unwrap(), "id,v\n1,x\n");

    let refused = |role, settings: Value| {
        let config = with(json!({"path": dir.path()}), settings);
        start(role, config).err().expect("refused").message
    };
    use Role::*;
    for (role, settings, part) in [
        (Source, json!({"delimiter": "ab"}), "one character"),
        (Source, json!({"delimiter": "\""}), "must differ"),
        (Source, json!({"types": {"a": "strng"}}), "type of \"a\""),
        (Source, json!({"types": {"a": "decimal(50,2)"}}), "38 digits"),
        (Source, json!({"columns": ["a"]}), "header: false"),
        (Source, json!({"sample_rows": -1}), "negative"),
        (Sink, json!({"path": "x.csv", "compression": "gzip"}), "file name"),
        (Sink, json!({"path": "x-{stream}.dat"}), "must end in"),
        (Sink, json!({"null": "a,b"}), "null cannot contain"),
        (Sink, json!({"quote": ""}), "quote cannot be empty"),
    ] {
        let message = refused(role, settings);
        assert!(message.contains(part), "{message}");
    }
}

#[test]
fn stream_names_cannot_leave_the_folder() {
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path().join("out")});
    for name in ["../escape", "a/b", ".elver", ".."] {
        let table = TableDef { name: name.into(), ..pairs() };
        load(&config, "a", WriteMode::Append, &table, &[pair(1, "x")]).unwrap();
    }
    let outside: Vec<_> = visible(dir.path()).unwrap();
    assert_eq!(outside, [dir.path().join("out")]);
    assert_eq!(visible(Path::new(&dir.path().join("out"))).unwrap().len(), 4);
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
    let path = dir.path().join("t.csv");
    let text =
        "\u{feff}made by hand\nid;\"a;b\";n\r\n1;x;5\r\n2;\"y;\nz\";odd\r\n3\r\n4;\"q\"w;1\r\n;v;7";
    fs::write(&path, text).unwrap();
    let config = json!({
        "path": path, "delimiter": ";", "skip_rows": 1, "types": {"id": "bigint", "n": "bigint"},
    });
    let row = |line, column: &str, raw: &str, header: &str| {
        ("t.csv".into(), Some(line), column.into(), raw.into(), header.into())
    };
    // With what they need to be a file again that these settings can read.
    let head = "made by hand\nid;\"a;b\";n\r\n";
    let all = [
        row(4, "n", "2;\"y;\nz\";odd", head),
        row(6, "", "3", head),
        row(7, "", "4;\"q\"w;1", head),
        row(8, "id", ";v;7", head),
    ];
    assert_eq!(kept(config.clone(), None, &["id"]), (1, all.to_vec()));

    // What was not chosen is not kept either.
    let head = "n;\"a;b\"\n";
    let some = [row(4, "n", "odd;\"y;\nz\"", head), row(6, "", "", ""), row(7, "", "", "")];
    assert_eq!(kept(config, Some(&["n", "a;b"]), &[]), (2, some.to_vec()));
}

#[test]
fn rows_that_end_early_are_bad_or_filled_up() {
    let text = "id,a,b\n1\n2,x\n\n3,y,z\n4,y,z,\n";
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.csv");
    fs::write(&path, text).unwrap();
    let got = read_with(json!({"path": path}), "t", 1, 9).unwrap();
    assert_eq!((got.rows.len(), got.rejected.count), (1, 3));
    let got = read_with(json!({"path": path, "short_rows": "null"}), "t", 1, 9).unwrap();
    let rows = [vec![int(1), Null, Null], vec![int(2), t("x"), Null], vec![int(3), t("y"), t("z")]];
    assert_eq!((&got.rows[..], got.rejected.count), (&rows[..], 1));
    // Part of the key cannot be missing.
    let config = json!({"path": path, "short_rows": "null", "key": "b"});
    assert_eq!(read_with(config, "t", 1, 9).unwrap().rejected.count, 3);
}

/// Bad rows have a place of their own, wherever the data goes, and can be read from there.
#[test]
fn saved_rows_are_found_again() {
    let dir = tempdir().unwrap();
    let d = dir.path();
    for (path, file, header, own) in [
        (d.join("out"), "out/t_errors/t_errors-000001.csv", true, false),
        (d.join("{stream}.tsv"), "t_errors.tsv", true, false),
        (d.join("one.csv.gz"), "t_errors.csv.gz", false, false),
        // The same as settings of the stream.
        (d.join("own"), "own/t_errors/t_errors-000001.csv", false, true),
        (d.join("tab/{stream}.tsv"), "tab/t_errors.tsv", true, true),
        (d.join("own/one.csv"), "own/t_errors.csv", true, true),
        // The name of the file is not that of the stream.
        (d.join("x/own-{stream}.csv"), "x/own-t_errors.csv", true, false),
        (d.join("y/{table}-x.csv"), "y/t_errors-x.csv", true, true),
    ] {
        let config = json!({"path": path, "header": header, "null": "-"});
        let sink = if own {
            let own = [("t_errors", config.clone())];
            start_with(Role::Errors, &json!({"path": d.join("data")}), &own).unwrap()
        } else {
            start(Role::Errors, config.clone()).unwrap()
        };
        let (pipeline, run_id) = ("p".into(), "r".into());
        let streams = vec![id("t_errors")];
        sink.call(Request::LockTarget { pipeline, streams, run_id }).unwrap();
        let load = StreamLoad {
            schema: errors_schema(),
            mode: WriteMode::Replace,
            key: vec![],
            changes: false,
            dedup_cursor: None,
            alter: vec![],
            errors: true,
        };
        sink.call(Request::Prepare { streams: vec![load] }).unwrap();
        let time = Cell::Int(1_700_000_000_000_000);
        // Contents that look like something else.
        let row = vec![
            t("0123"),
            t("r"),
            time,
            t("a.csv"),
            int(3),
            Null,
            t("bad"),
            t("007"),
            t("csv"),
            t("2024-01-01\n"),
        ];
        let lane = LaneSpec::new(d, "lane").unwrap();
        sink.call(Request::BindLane { lane: lane.clone() }).unwrap();
        let slot = Slot { chunk: 0, stream: 0, partition: 0 };
        let waiting = sink.send(Request::WriteLane { lane: lane.clone(), slot }).unwrap();
        let mut feed = Feed::connect(&lane, &errors_schema()).unwrap();
        feed.send(std::slice::from_ref(&row)).unwrap();
        feed.finish().unwrap();
        waiting.wait().unwrap();
        let _ = fs::remove_file(&lane.path);
        let streams = vec![StreamCommit { staged_rows: 1, state: json!({}) }];
        sink.call(Request::Commit(CommitSpec { chunk: 0, last: true, streams })).unwrap();
        assert!(d.join(file).exists(), "{file}");

        let config = json!({"path": path, "header": header, "null": "-"});
        let saved = start_with(Role::Saved, &config, &[("t_errors", Value::Null)]).unwrap();
        open(&saved, "t_errors", ReadMode::Table).unwrap();
        let got = read(&saved, plan(&saved, 1, 0).unwrap()).unwrap();
        assert_eq!(names(&got.schema), names(&errors_schema()));
        assert_eq!(got.rows, [row], "{file}");
    }
}

fn below(folder: &Path) -> Vec<String> {
    let mut out = vec![];
    for entry in fs::read_dir(folder).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if name.starts_with('.') {
            continue;
        }
        if entry.path().is_dir() {
            out.extend(below(&entry.path()).into_iter().map(|inner| format!("{name}/{inner}")));
        } else {
            out.push(name);
        }
    }
    out.sort();
    out
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

#[test]
fn rows_go_into_folders_and_come_back() {
    let dir = tempdir().unwrap();
    let day = |text: &str| {
        let date = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap();
        int((date - chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days())
    };
    let table = table(&[("place", T::Text), ("day", T::Date), ("n", T::Int64)]);
    let config = json!({"path": dir.path(), "partition_by": ["place", "month(day)"]});
    let first = vec![
        vec![t("IN"), day("2026-01-31"), int(1)],
        vec![t("a/b=c%"), day("2026-02-01"), int(2)],
        vec![Null, Null, int(3)],
        vec![t(""), day("2026-01-01"), int(4)],
        vec![t("IN"), day("2026-01-02"), int(5)],
    ];
    load(&config, "a", WriteMode::Append, &table, &first).unwrap();
    let folder = dir.path().join("t");
    let folders = |files: Vec<String>| -> Vec<String> {
        files.iter().map(|f| f.rsplit_once('/').unwrap().0.to_string()).collect()
    };
    let null = "__HIVE_DEFAULT_PARTITION__";
    let mut expected = vec![
        "place=/day_month=2026-01".to_string(),
        "place=IN/day_month=2026-01".to_string(),
        format!("place={null}/day_month={null}"),
        "place=a%2Fb%3Dc%25/day_month=2026-02".to_string(),
    ];
    expected.sort();
    assert_eq!(folders(below(&folder)), expected);

    // More files join them in one step, and a file of someone else stays.
    fs::write(folder.join("place=IN/note.md"), "mine").unwrap();
    let second =
        vec![vec![t("IN"), day("2026-01-05"), int(6)], vec![t("US"), day("2026-01-05"), int(7)]];
    load(&config, "b", WriteMode::Append, &table, &second).unwrap();
    assert_eq!(fs::read_to_string(folder.join("place=IN/note.md")).unwrap(), "mine");
    assert_eq!(below(&folder).iter().filter(|f| f.ends_with(".csv")).count(), 6);

    let types = json!({"path": folder, "types": {"day": "date", "n": "bigint", "place": "text"}});
    let got = read_with(types, "t", 3, 0).unwrap();
    assert_eq!(names(&got.schema), ["day", "n", "place", "day_month"]);
    let rows = got.rows.into_iter().map(|r| vec![r[2].clone(), r[0].clone(), r[1].clone()]);
    let all = [first, second].concat();
    assert_eq!(sorted(rows.collect()), sorted(all.clone()));

    let other = with(config.clone(), json!({"partition_by": "place"}));
    let e = load(&other, "c", WriteMode::Append, &table, &all).unwrap_err();
    assert!(e.message.contains("another partition_by"), "{e}");
    let e = load(&other, "c", WriteMode::Replace, &table, &all).unwrap_err();
    assert!(e.message.contains("note.md"), "{e}");
    fs::remove_file(folder.join("place=IN/note.md")).unwrap();
    load(&other, "c", WriteMode::Replace, &table, &all).unwrap();
    assert_eq!(below(&folder).len(), 5);
    assert_eq!(visible(&dir.path().join(".elver/t/stage")).unwrap().len(), 0);

    // Without rows there is still a file that says which columns there are.
    load(&other, "d", WriteMode::Replace, &table, &[]).unwrap();
    let files = below(&folder);
    assert_eq!(files.len(), 1);
    assert_eq!(fs::read_to_string(folder.join(&files[0])).unwrap(), "place,day,n\n");
}

/// More than are kept open, in a lane and in all.
#[test]
fn many_folders_and_full_files() {
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path(), "partition_by": "v", "max_file_rows": 2});
    let rows: Vec<_> = (0..1500).map(|i| pair(i, &(i % 300).to_string())).collect();
    let table = pairs();
    let (l, status) = Loader::lock(&config, "t", "a").unwrap();
    l.prepare(&table, WriteMode::Replace, &status).unwrap();
    rows.chunks(400).for_each(|rows| l.write(&table, 0, rows).unwrap());
    l.commit(0, true, rows.len()).unwrap();
    let files = below(&dir.path().join("t"));
    assert!(files.len() >= 900, "{}", files.len());
    for file in &files {
        let lines = fs::read_to_string(dir.path().join("t").join(file)).unwrap().lines().count();
        assert!((2..=3).contains(&lines), "{file} has {lines} lines");
    }
    let types = json!({"path": dir.path().join("t"), "types": {"v": "text"}});
    assert_eq!(sorted(read_with(types, "t", 4, 0).unwrap().rows), sorted(rows));
}

#[test]
fn folders_that_cannot_be_made_are_refused() {
    let dir = tempdir().unwrap();
    let table = table(&[("id", T::Int64), ("v", T::Text), ("x", T::Float64)]);
    let refused = |more: Value, rows: &[Row]| {
        let config = with(json!({"path": dir.path()}), more);
        load(&config, "a", WriteMode::Append, &table, rows).unwrap_err()
    };
    for (settings, why) in [
        (json!({"path": "one.csv", "partition_by": "v"}), "path is a single one"),
        (json!({"partition_by": "w"}), "\"w\", which is no column"),
        (json!({"partition_by": "x"}), "cannot use column \"x\""),
        (json!({"partition_by": "month(v)"}), "cannot use column \"v\""),
        (json!({"partition_by": ["v", "v"]}), "twice"),
        (json!({"partition_by": 1}), "a column or a list"),
        (json!({"max_file_rows": 0}), "more than 0"),
        (json!({"max_file_size": "4 bananas"}), "a size like 256MB"),
        (json!({"path": "s3://bucket/x"}), "only files on this machine"),
        (json!({"path": "x/{date}"}), "not one of"),
    ] {
        let e = refused(settings, &[]);
        assert!(e.class == ErrorClass::Config && e.message.contains(why), "{e}");
    }
    let long = [vec![int(1), t(&"secret".repeat(50)), Null]];
    let e = refused(json!({"partition_by": "v"}), &long);
    assert!(e.message.contains("too long") && !e.message.contains("secret"), "{e}");
}

/// On most Macs `v=IN` and `v=in` are the same folder.
#[test]
fn values_that_differ_in_capital_letters_are_never_mixed_up() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("probe"), "").unwrap();
    let one_name = dir.path().join("PROBE").exists();
    let table = pairs();
    let load = |stream: &str, run: &str, mode, rows: &[Row]| {
        let config = json!({"path": dir.path().join(stream), "partition_by": "v"});
        load(&config, run, mode, &table, rows)
    };
    for mode in [WriteMode::Append, WriteMode::Replace] {
        let name = format!("{mode:?}");
        let (upper, lower) = (pair(1, "IN"), pair(2, "in"));
        let both = [upper.clone(), lower.clone()];
        load(&name, "a", mode, &[upper]).unwrap();
        // Together, and one after the other.
        let after = load(&name, "b", mode, &[lower]);
        assert_eq!(after.is_err(), one_name && mode == WriteMode::Append, "{after:?}");
        let together = load(&name, "c", mode, &both);
        assert_eq!(together.is_err(), one_name);
        if let Err(e) = together {
            assert!(e.message.contains("capital letters"), "{e}");
        } else {
            let types = json!({"path": dir.path().join(&name).join("t"), "types": {"v": "text"}});
            let rows = read_with(types, "t", 1, 0).unwrap().rows;
            assert_eq!(rows.iter().filter(|r| r[1] == t("in")).count(), rows.len() / 2);
        }
    }

    let file = json!({"path": dir.path().join("{stream}.csv")});
    let stream = |name: &str| {
        let table = TableDef::new(name, &[("id", T::Int64), ("v", T::Text)], &[]);
        self::load(&file, "a", WriteMode::Replace, &table, &[pair(1, "x")])
    };
    stream("Orders").unwrap();
    let after = stream("orders");
    assert_eq!(after.is_err(), one_name, "{after:?}");
    if let Err(e) = after {
        assert!(e.message.contains("Orders") && e.message.contains("capital letters"), "{e}");
    }
}

#[test]
fn a_cursor_may_be_the_name_of_a_folder() {
    let dir = tempdir().unwrap();
    for (day, id) in [("2026-01-01", 1), ("2026-01-02", 2), ("2026-01-03", 3)] {
        let path = dir.path().join(format!("orders/day={day}/a.csv"));
        put(&path, format!("id\n{id}\n").as_bytes()).unwrap();
    }
    let source = start(Role::Source, json!({"path": dir.path().join("orders")})).unwrap();
    let streams = vec![StreamOpen { stream: id("orders"), cursor: Some("day".into()) }];
    let open = OpenSpec { streams, mode: ReadMode::Table };
    let Response::ReadOpened(ReadOpened { cursors }) =
        source.call(Request::OpenRead(open)).unwrap()
    else {
        panic!()
    };
    let max = cursors[0].as_ref().unwrap().max.clone();
    assert!(matches!(max, Some(CursorValue::Date(20456))), "{max:?}");
}

#[test]
fn every_stream_is_read_with_its_own_settings() {
    let dir = tempdir().unwrap();
    let write = |name: &str, text: &str| put(&dir.path().join(name), text.as_bytes()).unwrap();
    write("in/a.csv", "id,v\n1,x\n");
    write("in/b.csv", "1;x\n2;y\n");
    write("in/old.csv", "id\n1\n");
    write("more/2024.csv", "id,price\n1,1.5\n");
    write("more/2025.csv", "id,price\n2,2.5\n");
    let config = json!({"path": dir.path().join("in")});
    let own = [
        ("a", json!({})),
        ("b", json!({"delimiter": ";", "header": false, "columns": ["n", "w"], "key": "n"})),
        // Two files that are called something else.
        ("old", json!({"path": dir.path().join("more"), "types": {"price": "decimal(5,2)"}})),
    ];
    let source = start_with(Role::Source, &config, &own).unwrap();
    // Types for all streams still may name a column that only some have.
    let all = json!({"types": {"price": "text"}});
    let paths = [
        ("a", json!({"path": dir.path().join("in/a.csv"), "key": "id"})),
        ("old", json!({"path": dir.path().join("more")})),
    ];
    let some = start_with(Role::Source, &all, &paths).unwrap();
    let Response::Streams { streams } = some.call(Request::Discover).unwrap() else { panic!() };
    assert_eq!(names(&streams[0].schema), ["id", "v"]);
    assert_eq!((&*streams[0].primary_key[0], &streams[1].schema.fields[1].ty), ("id", &T::Text));
    let missing = [("a", json!({"types": {"price": "text"}}))];
    let refused = start_with(Role::Source, &config, &missing).unwrap().call(Request::Discover);
    assert!(refused.unwrap_err().message.contains("has no column \"price\""));

    source.call(Request::Check).unwrap();
    let Response::Streams { streams } = source.call(Request::Discover).unwrap() else { panic!() };
    let found: Vec<_> = streams.iter().map(|s| (&*s.id.name, names(&s.schema))).collect();
    let expected = [("a", vec!["id", "v"]), ("b", vec!["n", "w"]), ("old", vec!["id", "price"])];
    assert_eq!(found, expected);
    assert_eq!(streams[1].primary_key, ["n"]);
    assert_eq!(streams[2].schema.fields[1].ty, T::Decimal { precision: 5, scale: 2 });

    // In one view, each lane still reads its stream the right way.
    let open = |s: &str| StreamOpen { stream: id(s), cursor: None };
    let streams = vec![open("b"), open("old"), open("a")];
    source.call(Request::OpenRead(OpenSpec { streams, mode: ReadMode::Table })).unwrap();
    let mut rows = vec![];
    for stream in 0..3 {
        let spec = ReadSpec {
            columns: None,
            window: None,
            target_partitions: 1,
            max_rejected: 0,
            required: vec![],
            keep_rejected: false,
        };
        let answer = source.call(Request::PlanRead { stream, spec }).unwrap();
        let Response::ReadPlan(mut plan) = answer else { panic!("{answer:?}") };
        let lane = LaneSpec::new(dir.path(), &format!("l{stream}")).unwrap();
        let capture = Capture::bind(&lane).unwrap();
        let partition = plan.partitions.remove(0);
        let waiting = source.send(Request::ReadPartition { stream, partition, lane }).unwrap();
        let schema = plan.lane_schema().unwrap();
        let sent = capture.accept(|| None).and_then(|s| capture.read(s, &schema)).unwrap();
        waiting.wait().unwrap();
        rows.push(sorted(sent));
    }
    assert_eq!(rows[0], [[int(1), t("x")], [int(2), t("y")]]);
    assert_eq!(rows[1], [[int(1), Cell::decimal(150)], [int(2), Cell::decimal(250)]]);
    assert_eq!(rows[2], [[int(1), t("x")]]);

    // A mistake in the settings of one stream is about that stream.
    let wrong = [("a", json!({"types": {"nope": "int64"}}))];
    let e = start_with(Role::Source, &config, &wrong).unwrap().call(Request::Discover).unwrap_err();
    assert!(e.message.contains("\"a\" has no column \"nope\""), "{e}");
    let e = start_with(Role::Source, &config, &[("a", json!({"delimitr": ";"}))]).err().unwrap();
    assert!(e.message.contains("\"a\"") && e.message.contains("did you mean"), "{e}");
    // No path for all, as each has its own.
    let own = [("x", json!({"path": dir.path().join("in/a.csv")}))];
    let source = start_with(Role::Source, &json!({}), &own).unwrap();
    let Response::Streams { streams } = source.call(Request::Discover).unwrap() else { panic!() };
    assert_eq!((streams.len(), &*streams[0].id.name), (1, "x"));
}

#[test]
fn every_stream_is_written_with_its_own_settings() {
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path().join("out")});
    let own = [
        ("a", json!({"partition_by": "id"})),
        ("b", json!({"path": dir.path().join("b/{stream}.csv.gz"), "delimiter": ";"})),
        ("*", json!({})),
    ];
    let table = pairs();
    for name in ["a", "b", "c"] {
        let sink = start_with(Role::Sink, &config, &own).unwrap();
        sink.call(Request::Check).unwrap();
        let (l, status) = Loader::with(sink, name, name).unwrap();
        l.prepare(&table, WriteMode::Replace, &status).unwrap();
        l.write(&table, 0, &[pair(1, "x"), pair(2, "y")]).unwrap();
        l.commit(0, true, 2).unwrap();
    }
    let list = |folder: &str| visible(&dir.path().join(folder)).unwrap().len();
    assert_eq!((list("out/a/id=1"), list("out/a/id=2"), list("out/c")), (1, 1, 1));
    let text = content(&dir.path().join("b/b.csv.gz")).unwrap();
    assert!(text.contains("1;x"), "{text}");
}
