//! Fixed-width and logfmt: reading, writing, and reading back.

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Got};
use serde_json::{json, Value};
use std::fs;
use tempfile::tempdir;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-text");

fn start(role: Role, config: Value) -> Result<Client> {
    driver::start(PROGRAM, role, &config, &[])
}

fn with(mut config: Value, more: Value) -> Value {
    config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    config
}

fn read(config: Value, stream: &str) -> Result<Got> {
    driver::read_table(&start(Role::Source, config)?, stream, 1, 0)
}

fn parse(file: &str, text: &str, settings: Value) -> Result<Got> {
    let dir = tempdir()?;
    fs::write(dir.path().join(file), text)?;
    let stream = file.split('.').next().unwrap();
    read(with(json!({ "path": dir.path().join(file) }), settings), stream)
}

fn names(got: &Got) -> Vec<&str> {
    got.schema.fields.iter().map(|f| f.name.as_str()).collect()
}

fn load(config: &Value, table: &TableDef, rows: &[Row]) -> Result<()> {
    driver::load(start(Role::Sink, config.clone())?, "run", WriteMode::Replace, table, rows)
}

#[test]
fn fixed_width_reads_by_widths_and_header() {
    let got = parse(
        "t.txt",
        "name    age note\nAda     36  first programmer\nBo      7   \n",
        json!({ "format": "fixed", "widths": [8, 4, 10] }),
    )
    .unwrap();
    assert_eq!(names(&got), ["name", "age", "note"]);
    assert_eq!(got.schema.fields[1].ty, T::Int64);
    assert_eq!(
        got.rows,
        [
            vec![Cell::text("Ada"), Cell::Int(36), Cell::text("first programmer")],
            vec![Cell::text("Bo"), Cell::Int(7), Cell::Null],
        ]
    );
}

#[test]
fn fixed_width_without_a_header_and_with_columns() {
    let got = parse(
        "t.txt",
        "Ada     36\n",
        json!({ "format": "fixed", "widths": [8, 4], "header": false, "columns": ["name", "age"] }),
    )
    .unwrap();
    assert_eq!(names(&got), ["name", "age"]);
    assert_eq!(got.rows, [vec![Cell::text("Ada"), Cell::Int(36)]]);
}

#[test]
fn a_short_fixed_line_is_a_bad_row_unless_allowed() {
    let text = "name    age note\nAda\n";
    let err =
        parse("t.txt", text, json!({ "format": "fixed", "widths": [8, 4, 10] })).err().unwrap();
    assert!(err.message.contains("before the last column"), "{}", err.message);
    let got = parse(
        "t.txt",
        text,
        json!({ "format": "fixed", "widths": [8, 4, 10], "short_rows": "null" }),
    )
    .unwrap();
    assert_eq!(got.rows, [vec![Cell::text("Ada"), Cell::Null, Cell::Null]]);
}

#[test]
fn fixed_width_needs_widths_and_refuses_csv_settings() {
    for settings in [
        json!({ "format": "fixed" }),
        json!({ "format": "fixed", "widths": [4], "delimiter": ";" }),
        json!({ "widths": [4] }),
        json!({ "format": "logfmt", "widths": [4] }),
    ] {
        assert!(parse("t.txt", "x\n", settings).is_err());
    }
}

#[test]
fn logfmt_reads_keys_as_columns() {
    let got = parse(
        "t.logfmt",
        "level=info msg=\"hello world\" count=3 debug\nlevel=warn count=1 extra=x\n",
        json!({}),
    )
    .unwrap();
    assert_eq!(names(&got), ["level", "msg", "count", "debug", "extra"]);
    assert_eq!(got.schema.fields[2].ty, T::Int64);
    assert_eq!(got.schema.fields[3].ty, T::Bool);
    assert_eq!(
        got.rows,
        [
            vec![
                Cell::text("info"),
                Cell::text("hello world"),
                Cell::Int(3),
                Cell::Bool(true),
                Cell::Null
            ],
            vec![Cell::text("warn"), Cell::Null, Cell::Int(1), Cell::Null, Cell::text("x")],
        ]
    );
}

#[test]
fn logfmt_empty_quoted_and_null_differ() {
    let got =
        parse("t.txt", "a= b=\"\" c=NULL\n", json!({ "format": "logfmt", "null": ["", "NULL"] }))
            .unwrap();
    assert_eq!(got.rows, [vec![Cell::Null, Cell::text(""), Cell::Null]]);
}

#[test]
fn a_logfmt_key_after_the_sample_is_a_bad_row() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("t.logfmt"), "a=1\na=2 b=3\n").unwrap();
    let config = json!({ "path": dir.path().join("t.logfmt"), "sample_rows": 1 });
    let err = read(config, "t").err().unwrap();
    assert!(err.message.contains("\"b\""), "{}", err.message);
}

#[test]
fn fixed_width_writes_and_reads_back() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("out.txt");
    let table = TableDef::new("t", &[("name", T::Text), ("age", T::Int64), ("note", T::Text)], &[]);
    let rows = [
        vec![Cell::text("Ada"), Cell::Int(36), Cell::text("a long note")],
        vec![Cell::text("Bo"), Cell::Int(7), Cell::Null],
    ];
    let config = json!({ "path": path, "format": "fixed", "widths": [8, 4, 10] });
    load(&config, &table, &rows).unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "name    age note\nAda     36  a long note\nBo      7   \n"
    );
    let got = read(config, "out").unwrap();
    assert_eq!(got.rows, rows);
}

#[test]
fn fixed_width_refuses_values_it_cannot_hold() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("name", T::Text), ("note", T::Text)], &[]);
    let config =
        json!({ "path": dir.path().join("out.txt"), "format": "fixed", "widths": [4, 10] });
    for value in ["toolong", " x", "a\nb"] {
        let rows = [vec![Cell::text(value), Cell::text("n")]];
        assert!(load(&config, &table, &rows).is_err(), "{value:?}");
    }
}

#[test]
fn logfmt_writes_and_reads_back() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("out.logfmt");
    let table = TableDef::new(
        "t",
        &[("level", T::Text), ("msg", T::Text), ("count", T::Int64), ("empty", T::Text)],
        &[],
    );
    let rows = [
        vec![Cell::text("info"), Cell::text("hello \"world\"\nnext"), Cell::Int(3), Cell::text("")],
        vec![Cell::text("warn"), Cell::Null, Cell::Int(1), Cell::text("x=y")],
    ];
    let config = json!({ "path": path });
    load(&config, &table, &rows).unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "level=info msg=\"hello \\\"world\\\"\\nnext\" count=3 empty=\"\"\nlevel=warn msg= count=1 empty=\"x=y\"\n"
    );
    let got = read(config, "out").unwrap();
    assert_eq!(got.rows, rows);
}

#[test]
fn a_folder_of_logfmt_files_appends() {
    let dir = tempdir().unwrap();
    let out = dir.path().join("out");
    let table = TableDef::new("t", &[("a", T::Int64)], &[]);
    let config = json!({ "path": out, "format": "logfmt" });
    for run in ["one", "two"] {
        driver::load(
            start(Role::Sink, config.clone()).unwrap(),
            run,
            WriteMode::Append,
            &table,
            &[vec![Cell::Int(1)]],
        )
        .unwrap();
    }
    let files: Vec<_> = fs::read_dir(out.join("t")).unwrap().flatten().collect();
    assert_eq!(files.len(), 2);
    assert!(files.iter().all(|f| f.file_name().to_string_lossy().ends_with(".logfmt")));
}

#[test]
fn line_formats_read_in_pieces() {
    let dir = tempdir().unwrap();
    let mut logfmt = String::new();
    let mut fixed = String::from("id      v\n");
    for i in 0..5000 {
        logfmt += &format!("id={i} v=x{i}\n");
        fixed += &format!("{i:<8}x{i}\n");
    }
    fs::write(dir.path().join("t.logfmt"), logfmt).unwrap();
    fs::write(dir.path().join("f.txt"), fixed).unwrap();
    let got = driver::read_table(
        &start(Role::Source, json!({ "path": dir.path().join("t.logfmt") })).unwrap(),
        "t",
        4,
        0,
    )
    .unwrap();
    assert_eq!(got.rows.len(), 5000);
    let got = driver::read_table(
        &start(
            Role::Source,
            json!({ "path": dir.path().join("f.txt"), "format": "fixed", "widths": [8, 8] }),
        )
        .unwrap(),
        "f",
        4,
        0,
    )
    .unwrap();
    assert_eq!(got.rows.len(), 5000);
    assert_eq!(got.rows[4999], [Cell::Int(4999), Cell::text("x4999")]);
}

#[test]
fn tsv_has_no_quoting_unless_asked() {
    let got = parse("t.tsv", "name\tnote\nAda\t\"quoted\" and spaces \n", json!({})).unwrap();
    assert_eq!(names(&got), ["name", "note"]);
    assert_eq!(got.rows, [vec![Cell::text("Ada"), Cell::text("\"quoted\" and spaces ")]]);
    let got =
        parse("t.txt", "name\tnote\nAda\t\"a\tb\"\n", json!({ "format": "tsv", "quote": "\"" }))
            .unwrap();
    assert_eq!(got.rows, [vec![Cell::text("Ada"), Cell::text("a\tb")]]);
}

#[test]
fn tsv_writes_and_reads_back_and_refuses_tabs() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("out.tsv");
    let table = TableDef::new("t", &[("name", T::Text), ("age", T::Int64)], &[]);
    let rows = [vec![Cell::text("Ada"), Cell::Int(36)], vec![Cell::Null, Cell::Int(7)]];
    let config = json!({ "path": path });
    load(&config, &table, &rows).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "name\tage\nAda\t36\n\t7\n");
    assert_eq!(read(config.clone(), "out").unwrap().rows, rows);
    let rows = [vec![Cell::text("a\tb"), Cell::Int(1)]];
    assert!(load(&config, &table, &rows).is_err());
    let quoted = json!({ "path": path, "quote": "\"" });
    load(&quoted, &table, &rows).unwrap();
    assert_eq!(read(quoted, "out").unwrap().rows, rows);
}

#[test]
fn bad_rows_keep_their_content_in_each_format() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("t.logfmt"), "a=1 b=x\na=two b=y\n").unwrap();
    let client = start(
        Role::Source,
        json!({ "path": dir.path().join("t.logfmt"), "types": { "a": "bigint" } }),
    )
    .unwrap();
    let (good, bad) = driver::bad_rows(&client, "t", Some(&["a"]), &[]).unwrap();
    assert_eq!(good, 1);
    assert_eq!(bad.len(), 1);
    assert!(bad[0].3.contains("a=two"), "{bad:?}");

    fs::write(dir.path().join("f.txt"), "name    age\nAda     36\nBo      xx\n").unwrap();
    let client = start(
        Role::Source,
        json!({ "path": dir.path().join("f.txt"), "format": "fixed", "widths": [8, 4], "types": { "age": "bigint" } }),
    )
    .unwrap();
    let (good, bad) = driver::bad_rows(&client, "f", Some(&["name", "age"]), &[]).unwrap();
    assert_eq!(good, 1);
    assert_eq!(bad.len(), 1);
    assert!(bad[0].3.contains("Bo"), "{bad:?}");
}

#[test]
fn more_refusals_and_edges() {
    // Duplicate fixed header names, and columns naming a header that is skipped.
    assert!(
        parse("t.txt", "a   a\n1   2\n", json!({ "format": "fixed", "widths": [4, 4] })).is_err()
    );
    let got = parse(
        "t.txt",
        "x   y\nAda 36\n",
        json!({ "format": "fixed", "widths": [4, 4], "columns": ["name", "age"] }),
    )
    .unwrap();
    assert_eq!(names(&got), ["name", "age"]);
    // Logfmt escapes, duplicate keys and broken quotes are bad rows.
    let got = parse("t.logfmt", "a=\"\\u00e9\\t\\\\\"\n", json!({})).unwrap();
    assert_eq!(got.rows, [vec![Cell::text("é\t\\")]]);
    for text in ["a=1 a=2\n", "a=\"never\n", "=1\n"] {
        assert!(parse("t.logfmt", text, json!({})).is_err(), "{text:?}");
    }
    // Settings that do not belong.
    for settings in [
        json!({ "format": "logfmt", "columns": ["a"] }),
        json!({ "format": "fixed", "widths": [4], "columns": ["a", "b"], "header": false }),
        json!({ "format": "fixed", "widths": [] }),
        json!({ "format": "fixed", "widths": [0] }),
    ] {
        assert!(parse("t.txt", "x\n", settings).is_err());
    }
    // An empty logfmt file has no columns; skip_rows works.
    assert!(parse("t.logfmt", "", json!({})).is_err());
    let got = parse("t.logfmt", "junk\na=1\n", json!({ "skip_rows": 1 })).unwrap();
    assert_eq!(got.rows, [vec![Cell::Int(1)]]);
}

#[test]
fn writing_refusals_and_align() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("name", T::Text), ("age", T::Int64)], &[]);
    let rows = [vec![Cell::text("Ada"), Cell::Int(36)]];
    // Widths that do not match the stream, a name wider than its width, align elsewhere.
    for config in [
        json!({ "path": dir.path().join("o.txt"), "format": "fixed", "widths": [8] }),
        json!({ "path": dir.path().join("o.txt"), "format": "fixed", "widths": [3, 4] }),
        json!({ "path": dir.path().join("o.csv"), "align": "right" }),
        json!({ "path": dir.path().join("o.logfmt"), "null": "not bare" }),
    ] {
        assert!(load(&config, &table, &rows).is_err(), "{config}");
    }
    // A column name that cannot be a logfmt key.
    let table = TableDef::new("t", &[("a b", T::Text)], &[]);
    let config = json!({ "path": dir.path().join("o.logfmt") });
    assert!(load(&config, &table, &[vec![Cell::text("x")]]).is_err());
    // Right alignment pads on the left and reads back.
    let table = TableDef::new("t", &[("name", T::Text), ("age", T::Int64)], &[]);
    let path = dir.path().join("right.txt");
    let config = json!({ "path": path, "format": "fixed", "widths": [8, 4], "align": "right" });
    load(&config, &table, &rows).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "    nameage\n     Ada36\n");
    let back = json!({ "path": path, "format": "fixed", "widths": [8, 4] });
    assert_eq!(read(back, "right").unwrap().rows, rows);
}
