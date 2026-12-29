//! What the conformance suite cannot know about these files.

mod common;

use common::{from_line, Fixed, Logfmt, NULL};
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, BadRow, Got};
use elver_testkit::files::{self, packed, visible, Format};
use serde_json::{json, Value};
use std::fs;
use tempfile::tempdir;
use Cell::Null;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-lines");

fn start(role: Role, config: Value) -> Result<Client> {
    driver::start(PROGRAM, role, &config, &[])
}

fn read_with(config: Value, stream: &str, partitions: u32, max_rejected: u64) -> Result<Got> {
    driver::read_table(&start(Role::Source, config)?, stream, partitions, max_rejected)
}

fn with(mut config: Value, more: Value) -> Value {
    config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    config
}

/// One file `t.<ending>`, read with these settings on top of its path.
fn parse(ending: &str, text: impl AsRef<[u8]>, settings: Value) -> Result<Got> {
    let dir = tempdir()?;
    let path = dir.path().join(format!("t.{ending}"));
    fs::write(&path, packed(ending, text.as_ref())?)?;
    read_with(with(json!({ "path": path }), settings), "t", 1, 100)
}

fn logfmt(text: impl AsRef<[u8]>, settings: Value) -> Got {
    parse("logfmt", text, settings).unwrap()
}

fn fixed(text: impl AsRef<[u8]>, settings: Value) -> Got {
    parse("fwf", text, settings).unwrap()
}

fn refused(ending: &str, text: &str, settings: Value) -> String {
    parse(ending, text, settings).unwrap_err().message
}

fn names(schema: &Schema) -> Vec<&str> {
    schema.fields.iter().map(|f| f.name.as_str()).collect()
}

fn types(schema: &Schema) -> Vec<T> {
    schema.fields.iter().map(|f| f.ty.clone()).collect()
}

fn int(v: i64) -> Cell {
    Cell::Int(v)
}

fn t(v: &str) -> Cell {
    Cell::text(v)
}

/// Reads everything with bad rows kept: how many were good, and each bad one.
fn kept(config: Value, columns: Option<&[&str]>) -> (usize, Vec<BadRow>) {
    let source = start(Role::Source, config).unwrap();
    driver::bad_rows(&source, "t", columns, &[]).unwrap()
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

#[test]
fn fixed_width_columns_are_trimmed_typed_and_may_have_gaps() {
    let text = "made by hand\nid name  day\n  1|ann |2024-01-31\n\n 20|     2024-02-01\r\n300|bob ";
    let settings = json!({
        "columns": [{"id": 3}, {"_": 1}, {"name": 4}, {"_": 1}, {"day": 10}],
        "header": true, "skip_rows": 1,
    });
    let got = fixed(format!("\u{feff}{text}"), settings);
    assert_eq!(names(&got.schema), ["id", "name", "day"]);
    assert_eq!(types(&got.schema), [T::Int64, T::Text, T::Date]);
    let day = |d| Cell::Int(d);
    assert_eq!(
        got.rows,
        [
            vec![int(1), t("ann"), day(19753)],
            vec![int(20), Null, day(19754)],
            // It ends between two columns.
            vec![int(300), t("bob"), Null],
        ]
    );
    assert_eq!(got.rejected.count, 0);
}

#[test]
fn a_line_that_ends_inside_a_column_or_goes_on_is_bad_unless_allowed() {
    let columns = json!([{"a": 2}, {"b": 4}]);
    let text = "1 ab  \n2 ab\n3 \n4\n5 abcd  \n6 abcde\n";
    let got = fixed(text, json!({ "columns": columns }));
    assert_eq!(
        sorted(got.rows),
        [vec![int(1), t("ab")], vec![int(3), Null], vec![int(5), t("abcd")]]
    );
    assert_eq!(got.rejected.count, 3);
    let samples = got.rejected.samples.join("\n");
    assert!(
        samples.contains("ends inside column \"b\"") && samples.contains("line 2"),
        "{samples}"
    );
    assert!(samples.contains("follows the last column") && samples.contains("line 6"), "{samples}");
    let settings = json!({"columns": columns, "short_rows": "keep", "long_rows": "ignore"});
    let got = fixed(text, settings);
    assert_eq!(got.rejected.count, 0);
    assert_eq!(got.rows.len(), 6);
    assert_eq!(got.rows[1], [int(2), t("ab")]);
    assert_eq!(got.rows[3], [int(4), Null]);
    assert_eq!(got.rows[5], [int(6), t("abcd")]);
}

#[test]
fn widths_are_characters_and_bad_bytes_never_move_a_column() {
    let columns = json!([{"a": 3}, {"b": 2}]);
    let got = fixed("äöü12\n中文🎉34\né  5\n", json!({ "columns": columns, "short_rows": "keep" }));
    assert_eq!(
        got.rows,
        [vec![t("äöü"), int(12)], vec![t("中文🎉"), int(34)], vec![t("é"), int(5)]]
    );
    // Latin-1: one byte where UTF-8 has two. The row is bad, also if only `b` is loaded.
    let text = b"abc12\n\xe9\xe9\xe934\nxyz56\n";
    let got = fixed(text, json!({ "columns": columns }));
    assert_eq!(got.rows, [vec![t("abc"), int(12)], vec![t("xyz"), int(56)]]);
    assert!(got.rejected.samples[0].contains("not valid UTF-8"), "{:?}", got.rejected);
    let got = fixed(b"\xe9 12 \n", json!({ "columns": columns, "long_rows": "ignore" }));
    assert_eq!(got.rejected.count, 1);
}

#[test]
fn blanks_and_null_markers() {
    let columns = json!([{"a": 4}, {"b": 4}]);
    let got = fixed(" x  NULL\n        \n", json!({ "columns": columns }));
    assert_eq!(got.rows, [vec![t("x"), t("NULL")], vec![Null, Null]]);
    let got = fixed(" x  NULL\n        \n", json!({ "columns": columns, "null": ["NULL", "-"] }));
    assert_eq!(got.rows, [vec![t("x"), Null], vec![t(""), t("")]]);
    // Text keeps its blanks, numbers are read all the same.
    let got = fixed(" x    12\n", json!({ "columns": columns, "trim": false }));
    assert_eq!(got.rows, [vec![t(" x  "), int(12)]]);
}

#[test]
fn settings_that_do_not_fit_are_refused() {
    let dir = tempdir().unwrap();
    for (config, why) in [
        (json!({}), "set format"),
        (json!({"path": "x.log"}), "set format"),
        (json!({"format": "fixed"}), "needs columns"),
        (json!({"format": "fixed", "columns": {"a": 1}}), "list"),
        (json!({"format": "fixed", "columns": []}), "widths"),
        (json!({"format": "fixed", "columns": [{"_": 3}]}), "widths"),
        (json!({"format": "fixed", "columns": [{"a": 0}]}), "widths"),
        (json!({"format": "fixed", "columns": [{"a": 1, "b": 2}]}), "widths"),
        (json!({"format": "fixed", "columns": [{"a": 100_000_000}]}), "widths"),
        (json!({"format": "fixed", "columns": [{"a": 1}, {"a": 2}]}), "twice"),
        (json!({"format": "fixed", "columns": [{"a": 1}], "duplicate_keys": "last"}), "logfmt"),
        (json!({"format": "fixed", "columns": [{"a": 1}], "null": 5}), "null"),
        (json!({"format": "logfmt", "columns": [{"a": 1}]}), "format: fixed"),
        (json!({"format": "logfmt", "header": true}), "format: fixed"),
        (json!({"format": "logfmt", "trim": false}), "format: fixed"),
    ] {
        let path = dir.path().join("in");
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("t.logfmt"), "a=1\n").unwrap();
        let config = with(json!({ "path": path }), config);
        let e = start(Role::Source, config.clone()).and_then(|s| driver::discover(&s)).unwrap_err();
        assert!(e.message.contains(why), "{config}: {e}");
    }
    for (config, why) in [
        (json!({"format": "logfmt", "columns": [{"a": 1}]}), "format: fixed"),
        (json!({"format": "logfmt", "null": "-"}), "format: fixed"),
        (json!({"format": "fixed", "null": " "}), "blank"),
        (json!({"format": "fixed", "null": "a\nb"}), "line break"),
    ] {
        let config = with(json!({"path": dir.path().join("out")}), config);
        let e = start(Role::Sink, config.clone()).map(drop).unwrap_err();
        assert!(e.message.contains(why), "{config}: {e}");
    }
    // Streams of one side cannot differ in format.
    let own = [("t", json!({"format": "fixed", "columns": [{"a": 1}]}))];
    let config = json!({"path": dir.path(), "format": "logfmt"});
    let e = driver::start(PROGRAM, Role::Source, &config, &own).map(drop).unwrap_err();
    assert!(e.message.contains("same format"), "{e}");
}

#[test]
fn a_folder_is_read_as_each_of_its_files() {
    let dir = tempdir().unwrap();
    let d = dir.path();
    fs::create_dir_all(d.join("t/day=2024-01-02")).unwrap();
    fs::write(d.join("t/a.logfmt"), "n=1 s=a\n").unwrap();
    fs::write(d.join("t/b.log"), "n=2 s=\"b c\"\n").unwrap();
    fs::write(d.join("t/c.txt.gz"), packed(".gz", b"n=3\n").unwrap()).unwrap();
    fs::write(d.join("t/day=2024-01-02/d.log.zst"), packed(".zst", b"n=4 s=d\n").unwrap()).unwrap();
    fs::write(d.join("t/skipped.csv"), "n\n9\n").unwrap();
    let folder = read_with(json!({"path": d, "format": "logfmt"}), "t", 1, 0).unwrap();
    assert_eq!(names(&folder.schema), ["n", "s", "day"]);
    let mut all = vec![];
    for name in ["a.logfmt", "b.log", "c.txt.gz", "day=2024-01-02/d.log.zst"] {
        let config = json!({"path": d.join("t").join(name), "format": "logfmt", "stream": "t"});
        all.extend(read_with(config, "t", 1, 0).unwrap().rows.into_iter().map(|r| r[0].clone()));
    }
    assert_eq!(sorted(folder.rows).into_iter().map(|r| r[0].clone()).collect::<Vec<_>>(), all);
    // The ending of a single file says enough, a pattern as well.
    assert_eq!(read_with(json!({"path": d.join("t/a.logfmt")}), "a", 1, 0).unwrap().rows.len(), 1);
    let config = json!({"path": d.join("t/*.logfmt")});
    assert_eq!(read_with(config, "a", 1, 0).unwrap().rows.len(), 1);
}

#[test]
fn logfmt_reads_quotes_escapes_flags_and_empty_values() {
    let text = "a=1 msg=\"say \\\"hi\\\"\\n\\u00e9 \\\\\" flag\r\n\
                \n  \t \na= msg=\"\" url=/x?q=1\n\"a b\"=\"c\" a=2";
    let got = logfmt(text, json!({}));
    assert_eq!(names(&got.schema), ["a", "msg", "flag", "url", "a b"]);
    assert_eq!(types(&got.schema), [T::Int64, T::Text, T::Bool, T::Text, T::Text]);
    assert_eq!(
        got.rows,
        [
            vec![int(1), t("say \"hi\"\né \\"), Cell::Bool(true), Null, Null],
            vec![Null, t(""), Null, t("/x?q=1"), Null],
            vec![int(2), Null, Null, Null, t("c")],
        ]
    );
    // `key=` is the null marker unless it says otherwise.
    let got = logfmt("a= b=-\n", json!({"null": "-"}));
    assert_eq!(got.rows, [vec![t(""), Null]]);
    let got = logfmt("flag x=1\n", json!({"types": {"flag": "text"}}));
    assert_eq!(got.rows, [vec![int(1), t("true")]].map(|_| vec![t("true"), int(1)]));
}

#[test]
fn logfmt_rows_that_cannot_be_read_say_why() {
    for (line, why) in [
        ("a=\"never", "never closed"),
        ("a=\"x\\", "never closed"),
        ("a=\"x\"y", "follows a closing quote"),
        ("a=\"\\q\"", "unknown escape"),
        ("a=\"\\u12\"", "four digits"),
        ("a=\"\\ud800\"", "half a character"),
        ("=5", "where a key is expected"),
        ("a\"b\"=5", "where a key is expected"),
        ("\"a\" b=1", "where a key is expected"),
        ("\"a", "never closed"),
        ("\"\\ud800\"=1", "half a character"),
        ("a=1 a=2", "there twice"),
        ("late=1", "the key \"late\" was not in the first rows"),
        ("password123", "a word without = was not in the first rows"),
        ("a=x", "not a whole number"),
    ] {
        let text = format!("a=1\n{line}\n");
        let got = logfmt(text, json!({"sample_rows": 1, "types": {"a": "bigint"}}));
        assert_eq!(got.rows, [vec![int(1)]], "{line}");
        let sample = &got.rejected.samples[0];
        assert!(sample.contains(why) && sample.contains("line 2"), "{line}: {sample}");
        assert!(!sample.contains("password123"), "{sample}");
    }
    let got = logfmt("a=1 a=2\n", json!({"duplicate_keys": "last"}));
    assert_eq!(got.rows, [vec![int(2)]]);
    // Keys that nobody chose are nobody's concern.
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.logfmt");
    fs::write(&path, "a=1\na=2 late=1\n").unwrap();
    let config = json!({"path": path, "sample_rows": 1});
    let source = start(Role::Source, config).unwrap();
    driver::open(&source, &[driver::stream("t")], None, ReadMode::Table).unwrap();
    let spec = ReadSpec { columns: Some(vec!["a".into()]), ..driver::spec(1) };
    let plan = driver::plan(&source, 0, spec).unwrap();
    assert_eq!(driver::read_to_end(&source, plan).unwrap().rows.len(), 2);
    // A file where nothing is logfmt is no logfmt file.
    assert!(refused("logfmt", "=1\n=2\n", json!({})).contains("line 1"));
    // One where every row is bad still says so row by row.
    let got = logfmt("a=\"x\n", json!({}));
    assert_eq!((got.rows.len(), got.rejected.count), (0, 1));
    let got = logfmt(b"n=a\nn=\xff\nm\xff=1\n", json!({"sample_rows": 1}));
    assert_eq!((got.rows.len(), got.rejected.count), (1, 2));
}

#[test]
fn bad_rows_are_kept_as_they_were() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.fwf");
    fs::write(&path, "title\nid name\n1  ann \r\nx  bö  \n3  c\n").unwrap();
    let config = json!({
        "path": path, "columns": [{"id": 3}, {"name": 4}], "header": true, "skip_rows": 1,
        "types": {"id": "bigint"},
    });
    let row = |line, column: &str, raw: &str, header: &str| {
        ("t.fwf".into(), Some(line), column.into(), raw.into(), header.into())
    };
    let head = "title\nid name\n";
    let all = [row(4, "id", "x  bö  ", head), row(5, "", "3  c", head)];
    assert_eq!(kept(config.clone(), None), (1, all.to_vec()));
    let some = [row(4, "id", "x  ", "id \n"), row(5, "", "", "")];
    assert_eq!(kept(config, Some(&["id"])), (1, some.to_vec()));

    let path = dir.path().join("t.logfmt");
    fs::write(&path, "id=1\nid=x s=\"a b\" f \"k 1\"=2\nid=\"y\"z\n").unwrap();
    let config = json!({"path": path, "types": {"id": "bigint"}, "sample_rows": 0});
    let row = |line, column: &str, raw: &str| {
        ("t.logfmt".into(), Some(line), column.into(), raw.into(), "".into())
    };
    let all = [row(2, "id", "id=x s=\"a b\" f \"k 1\"=2"), row(3, "", "id=\"y\"z")];
    assert_eq!(kept(config.clone(), None), (1, all.to_vec()));
    let some = [row(2, "id", "s=\"a b\" f \"k 1\"=2 id=x"), row(3, "", "")];
    assert_eq!(kept(config, Some(&["s", "f", "k 1", "id"])), (1, some.to_vec()));
}

/// Bad rows of both formats are logfmt files, and can be read from there.
#[test]
fn saved_rows_are_found_again() {
    let dir = tempdir().unwrap();
    let d = dir.path();
    let columns = json!([{"a": 5}]);
    for (path, format, file) in [
        (d.join("out"), "logfmt", "out/t_errors/t_errors-000001.logfmt"),
        (d.join("{stream}.log"), "logfmt", "t_errors.log"),
        (d.join("f"), "fixed", "f/t_errors/t_errors-000001.logfmt"),
        (d.join("g/{stream}.fwf"), "fixed", "g/t_errors.logfmt"),
        (d.join("h/one.txt.gz"), "fixed", "h/t_errors.logfmt.gz"),
    ] {
        let mut config = json!({"path": path, "format": format});
        if format == "fixed" {
            config = with(config, json!({"columns": columns, "header": true, "null": "-"}));
        }
        let errors = start(Role::Errors, config.clone()).unwrap();
        let saved = || driver::start(PROGRAM, Role::Saved, &config, &[("t_errors", Value::Null)]);
        files::saved_rows_are_found_again(&errors, saved, d, &d.join(file));
    }
}

/// Every type and awkward values: written by the sink and read back with types.
fn round_trip(sink: Value, source: Value, table: &TableDef, rows: &[Row]) -> Result<String> {
    let dir = tempdir()?;
    let out = dir.path().join("out");
    let config = with(json!({ "path": out }), sink);
    driver::load(start(Role::Sink, config)?, "a", WriteMode::Replace, table, rows)?;
    let file = visible(&out.join(&table.name))?.remove(0);
    let text = fs::read_to_string(&file)?;
    let types: serde_json::Map<_, _> = table
        .schema
        .fields
        .iter()
        .map(|f| (f.name.clone(), files::type_name(&f.ty).into()))
        .collect();
    let config = with(json!({"path": file, "stream": table.name, "types": types}), source);
    let got = read_with(config, &table.name, 1, 0)?;
    // A column that is null in every row is not in a logfmt file, but a type keeps it.
    let at = |f: &Field| got.schema.fields.iter().position(|g| g.name == f.name).unwrap();
    let order: Vec<_> = table.schema.fields.iter().map(at).collect();
    let rows_back: Vec<Row> =
        got.rows.iter().map(|r| order.iter().map(|i| r[*i].clone()).collect()).collect();
    assert_eq!(sorted(rows_back), sorted(rows.to_vec()), "{text}");
    Ok(text)
}

fn typed() -> (TableDef, Vec<Row>) {
    let decimal = T::Decimal { precision: 12, scale: 3 };
    let negative = T::Decimal { precision: 5, scale: -2 };
    let fraction = T::Decimal { precision: 4, scale: 4 };
    let table = TableDef::new(
        "t",
        &[
            ("b", T::Bool),
            ("i2", T::Int16),
            ("i4", T::Int32),
            ("i8", T::Int64),
            ("f4", T::Float32),
            ("f8", T::Float64),
            ("d", decimal),
            ("h", negative),
            ("s", fraction),
            ("day", T::Date),
            ("time", T::Time),
            ("ts", T::Timestamp { utc: false }),
            ("tsz", T::Timestamp { utc: true }),
            ("u", T::Uuid),
        ],
        &[],
    );
    let float = Cell::float;
    let low = vec![
        Cell::Bool(false),
        int(i16::MIN.into()),
        int(i32::MIN.into()),
        int(i64::MIN),
        float(f64::from(f32::MIN)),
        float(-f64::MAX),
        Cell::Decimal((-999_999_999_999i128).to_string()),
        Cell::Decimal((-99_999i128).to_string()),
        Cell::Decimal((-99i128).to_string()),
        int(i32::MIN.into()),
        int(0),
        int(i64::MIN),
        int(i64::MIN),
        Cell::Bytes(vec![0; 16]),
    ];
    let small = |v: f64| float(f64::from(v as f32));
    let high = vec![
        Cell::Bool(true),
        int(i16::MAX.into()),
        int(i32::MAX.into()),
        int(i64::MAX),
        small(-1.234_567_8e-7),
        float(-f64::MIN_POSITIVE),
        Cell::Decimal(1.to_string()),
        Cell::Decimal(0.to_string()),
        Cell::Decimal(5.to_string()),
        int(i32::MAX.into()),
        int(86_399_999_999),
        int(i64::MAX),
        int(i64::MAX),
        Cell::Bytes(vec![255; 16]),
    ];
    let nan = |v| float(v);
    let mut odd = low.clone();
    (odd[4], odd[5]) = (nan(f64::NAN), nan(f64::INFINITY));
    let nulls = vec![Null; table.schema.fields.len()];
    (table, vec![low, high, odd, nulls])
}

#[test]
fn all_types_come_back_with_widths_from_their_types() {
    let (table, rows) = typed();
    let names: Vec<_> = table.schema.fields.iter().map(|f| f.name.clone()).collect();
    let widths = [5, 6, 11, 20, 17, 25, 14, 8, 7, 14, 15, 29, 30, 36];
    let columns: Vec<_> = names.iter().zip(widths).map(|(n, w)| json!({ n: w })).collect();
    let source = json!({"format": "fixed", "columns": columns});
    round_trip(json!({"format": "fixed"}), source.clone(), &table, &rows).unwrap();
    let header = json!({"format": "fixed", "header": true});
    round_trip(header, with(source, json!({"header": true})), &table, &rows).unwrap();
    round_trip(json!({"format": "logfmt"}), json!({"format": "logfmt"}), &table, &rows).unwrap();
}

#[test]
fn text_is_written_so_that_it_reads_back() {
    let columns = [("id", T::Int64), ("v", T::Text), ("x \"y\"=z", T::Text), ("j", T::Binary)];
    let table = TableDef::new("t", &columns, &[]);
    let letters =
        ["a", " ", "\t", "\n", "\r", "\"", "\\", "=", "é", "🎉", "\u{0}", "\u{1}", "\u{7f}", "-"];
    let mut state = 7u64;
    let mut random = |n: usize| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (state >> 33) as usize % n
    };
    let mut rows = vec![];
    for i in 0..3000 {
        let mut text = || match random(8) {
            0 => Null,
            _ => t(&(0..random(12)).map(|_| letters[random(letters.len())]).collect::<String>()),
        };
        let (a, b) = (text(), text());
        rows.push(vec![int(i), a, b, Cell::Bytes(vec![i as u8; i as usize % 3])]);
    }
    rows.push(vec![Null; 4]);
    let logfmt = json!({"format": "logfmt"});
    let text = round_trip(logfmt.clone(), logfmt, &table, &rows).unwrap();
    // As another reader sees it.
    let lines: Vec<_> = text.split_terminator('\n').map(from_line).collect();
    assert_eq!(lines.len(), rows.len());
    for line in &lines {
        let value = |key: &str| line.iter().find(|(k, _)| k == key).and_then(|(_, v)| v.clone());
        let Some(id) = value("id") else { continue };
        let row = &rows[id.parse::<usize>().unwrap()];
        for (name, cell) in [("v", &row[1]), ("x \"y\"=z", &row[2])] {
            assert_eq!(value(name).map(|v| t(&v)).unwrap_or(Null), *cell, "{line:?}");
        }
    }

    // Fixed-width keeps what has no blank at either end and no line break.
    let fits = |c: &Cell| match c {
        Cell::Text(v) => !v.starts_with([' ', '\t']) && !v.ends_with([' ', '\t']),
        _ => true,
    };
    let breaks = |c: &Cell| matches!(c, Cell::Text(v) if v.contains(['\n', '\r']));
    let rows: Vec<Row> =
        rows.into_iter().filter(|r| r.iter().all(|c| fits(c) && !breaks(c))).collect();
    assert!(rows.len() > 200);
    let columns = json!([{"x \"y\"=z": 11}, {"_": 2}, {"id": 6}, {"v": 11}, {"j": 8}]);
    let fixed = json!({"format": "fixed", "columns": columns, "null": NULL, "header": true});
    round_trip(fixed.clone(), fixed, &table, &rows).unwrap();
}

#[test]
fn what_fixed_width_cannot_hold_is_refused() {
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &[]);
    let load = |settings: Value, v: Cell| {
        let dir = tempdir().unwrap();
        let config = with(json!({"path": dir.path().join("out"), "format": "fixed"}), settings);
        let sink = start(Role::Sink, config).unwrap();
        let rows = [vec![int(1234), v]];
        let result = driver::load(sink, "a", WriteMode::Replace, &table, &rows);
        assert!(result.is_err() || dir.path().join("out/t").exists());
        result.map_err(|e| e.message).err().unwrap_or_default()
    };
    let columns = json!({"columns": [{"id": 4}, {"v": 6}]});
    let marked = with(columns.clone(), json!({"null": "-"}));
    assert_eq!(load(columns.clone(), t("abcdef")), "");
    assert_eq!(load(columns.clone(), t("äöüäöü")), "");
    assert_eq!(load(marked.clone(), t("")), "");
    for (settings, v, why) in [
        (columns.clone(), t("abcdefg"), "7 characters wide, more than the 6"),
        (columns.clone(), t(""), "read as null"),
        (marked.clone(), t("-"), "the same as the text for null"),
        (columns.clone(), t(" a"), "blank"),
        (columns.clone(), t("a\t"), "blank"),
        (columns.clone(), t("a\nb"), "line break"),
        (json!({"columns": [{"id": 3}, {"v": 6}]}), t("x"), "4 characters wide"),
        (json!({"columns": [{"v": 6}, {"id": 4}]}), t("\u{feff}x"), "byte order mark"),
        (json!({"columns": [{"id": 4}]}), t("x"), "gives it no width"),
        (json!({"columns": [{"id": 4}, {"v": 6}, {"w": 1}]}), t("x"), "not among the columns"),
        (json!({}), t("x"), "set columns"),
        (json!({"columns": [{"id": 4}, {"v": 6}], "null": "toolongnull"}), Null, "11 characters"),
        (json!({"columns": [{"id": 1}, {"v": 6}], "header": true}), t("x"), "wider than"),
    ] {
        let said = load(settings.clone(), v.clone());
        assert!(said.contains(why), "{settings} {v:?}: {said:?}");
    }
    let odd = TableDef::new("t", &[("a\nb", T::Int64)], &[]);
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path(), "format": "fixed", "header": true});
    let sink = start(Role::Sink, config).unwrap();
    let e = driver::load(sink, "a", WriteMode::Replace, &odd, &[]).unwrap_err();
    assert!(e.message.contains("header cannot hold"), "{e}");
    let odd = TableDef::new("t", &[("\u{feff}a", T::Int64)], &[]);
    let dir = tempdir().unwrap();
    let config = json!({"path": dir.path(), "format": "logfmt"});
    let sink = start(Role::Sink, config).unwrap();
    let e = driver::load(sink, "a", WriteMode::Replace, &odd, &[]).unwrap_err();
    assert!(e.message.contains("byte order mark"), "{e}");
}

/// Files of several pieces, read in one lane and in many: the same rows, and the same bad ones.
#[test]
fn lanes_read_the_same_rows_as_one() {
    let dir = tempdir().unwrap();
    let words = ["a", "bee", "中文", "with space", "q\"uote", ""];
    let (mut logfmt, mut fixed) = (String::new(), String::new());
    for i in 0..120_000u32 {
        let word = words[i as usize % words.len()];
        let end = if i % 7 == 0 { "\r\n" } else { "\n" };
        let quoted = serde_json::to_string(word).unwrap();
        if i % 9000 == 4 {
            logfmt += "n=\"torn\n";
            fixed += "torn\n";
        }
        logfmt += &format!("n={i} w={quoted}{end}");
        fixed += &format!("{i:>8} {word:<12}{end}");
    }
    for (name, text, settings) in [
        ("t.logfmt", &logfmt, json!({})),
        ("t.fwf", &fixed, json!({"columns": [{"n": 8}, {"_": 1}, {"w": 12}]})),
    ] {
        let path = dir.path().join(name);
        fs::write(&path, text.trim_end()).unwrap();
        let config = with(json!({"path": path, "sample_rows": 100}), settings);
        let one = read_with(config.clone(), "t", 1, 100).unwrap();
        let many = read_with(config, "t", 8, 100).unwrap();
        assert!(many.partitions > 1, "{name}");
        assert_eq!((one.rows.len(), one.rejected.count), (120_000, 14), "{name}");
        assert_eq!(sorted(many.rows), sorted(one.rows), "{name}");
        // Each lane keeps the first few of its own, with their lines in the file.
        let found = |s: &String| many.rejected.samples.contains(s);
        assert!(one.rejected.samples.iter().all(found), "{name}: {:?}", many.rejected.samples);
    }
}

#[test]
fn the_highest_cursor_and_a_window() {
    let dir = tempdir().unwrap();
    for (name, text, settings) in [
        ("t.logfmt", "n=1\nn=\"3\"\nn=\"\\u0032\"\nx=1\n", json!({})),
        ("t.fwf", "  1\n  3\n  2\n   \n", json!({"columns": [{"n": 3}]})),
    ] {
        let path = dir.path().join(name);
        fs::write(&path, text).unwrap();
        let config = with(json!({ "path": path }), settings);
        let source = start(Role::Source, config).unwrap();
        let opened = driver::open(&source, &[driver::stream("t")], Some("n"), ReadMode::Table);
        let bounds = opened.unwrap().remove(0).unwrap();
        assert_eq!(bounds.max, Some(CursorValue::Int(3)), "{name}");
    }
}

#[test]
fn a_line_longer_than_the_limit_is_an_error() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.logfmt");
    let mut text = vec![b'x'; (128 << 20) + 10];
    text.splice(..0, *b"a=1\n");
    fs::write(&path, &text).unwrap();
    let e = read_with(json!({"path": path, "sample_rows": 1}), "t", 1, 9).unwrap_err();
    assert!(e.message.contains("larger than 128 MB"), "{e}");
}

/// What the test formats write is what the source reads.
#[test]
fn the_tests_and_the_connector_agree() {
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &[]);
    let rows = vec![vec![int(1), t("a b")], vec![Null, Null], vec![int(3), t("")]];
    for format in [&Logfmt { file_rows: 9 } as &dyn Format, &Fixed { file_rows: 9, width: 6 }] {
        let dir = tempdir().unwrap();
        let path = dir.path().join(format!("t.{}", format.extension()));
        fs::write(&path, format.encode(&table, &rows).unwrap()).unwrap();
        let config = with(json!({ "path": path }), format.source_settings());
        let types = json!({"types": {"id": "bigint", "v": "text"}});
        let got = read_with(with(config, types), "t", 1, 0).unwrap();
        assert_eq!(got.rows, rows);
        assert_eq!(format.read(&table, &[path]).unwrap(), rows);
    }
}
