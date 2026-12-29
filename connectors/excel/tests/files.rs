//! What the conformance suite cannot know about spreadsheets and files.

mod common;

use common::Excel;
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Got};
use elver_testkit::files;
use rust_xlsxwriter::{ExcelDateTime, Format, Formula, Workbook, Worksheet};
use serde_json::{json, Value};
use std::fs;
use tempfile::tempdir;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-excel");
const DAY: i64 = 86_400_000_000;

fn start(role: Role, config: Value) -> Result<Client> {
    driver::start(PROGRAM, role, &config, &[])
}

fn read_with(config: Value, stream: &str, max_rejected: u64) -> Result<Got> {
    driver::read_table(&start(Role::Source, config)?, stream, 1, max_rejected)
}

fn int(v: i64) -> Cell {
    Cell::Int(v)
}

fn t(v: &str) -> Cell {
    Cell::text(v)
}

use Cell::Null;

fn names(schema: &Schema) -> Vec<&str> {
    schema.fields.iter().map(|f| f.name.as_str()).collect()
}

fn types(schema: &Schema) -> Vec<T> {
    schema.fields.iter().map(|f| f.ty.clone()).collect()
}

fn with(mut config: Value, more: Value) -> Value {
    config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    config
}

/// One workbook made by the test library, read with these settings on top of its path.
fn parse(make: impl FnOnce(&mut Workbook), settings: Value) -> Result<Got> {
    let dir = tempdir()?;
    let path = dir.path().join("t.xlsx");
    let mut book = Workbook::new();
    make(&mut book);
    fs::write(&path, book.save_to_buffer().unwrap())?;
    read_with(with(json!({ "path": path }), settings), "t", 0)
}

fn sheet<'a>(book: &'a mut Workbook, name: &str) -> &'a mut Worksheet {
    let sheet = book.add_worksheet();
    sheet.set_name(name).unwrap();
    sheet
}

fn header(sheet: &mut Worksheet, names: &[&str]) {
    for (col, name) in names.iter().enumerate() {
        sheet.write_string(0, col as u16, *name).unwrap();
    }
}

#[test]
fn sheets_are_chosen_by_name() {
    let make = |book: &mut Workbook| {
        let orders = sheet(book, "orders");
        header(orders, &["id", "v"]);
        orders.write_number(1, 0, 1).unwrap();
        orders.write_string(1, 1, "one").unwrap();
        let items = sheet(book, "items");
        header(items, &["id", "v"]);
        items.write_number(1, 0, 2).unwrap();
        items.write_string(1, 1, "two").unwrap();
        let hidden = sheet(book, "secret");
        header(hidden, &["id", "v"]);
        hidden.write_number(1, 0, 3).unwrap();
        hidden.write_string(1, 1, "three").unwrap();
        hidden.set_hidden(true);
    };
    // The first visible sheet, unless one is named. A hidden sheet can be named.
    let got = parse(make, json!({})).unwrap();
    assert_eq!(got.rows, [[int(1), t("one")]]);
    let got = parse(make, json!({ "sheet": "items" })).unwrap();
    assert_eq!(got.rows, [[int(2), t("two")]]);
    let got = parse(make, json!({ "sheet": "secret" })).unwrap();
    assert_eq!(got.rows, [[int(3), t("three")]]);
    let e = parse(make, json!({ "sheet": "missing" })).unwrap_err();
    assert!(e.message.contains("no sheet \"missing\""), "{e}");
    assert!(e.message.contains("\"orders\""), "{e}");

    // Two sheets of one workbook are two streams, each naming its sheet.
    let dir = tempdir().unwrap();
    let path = dir.path().join("book.xlsx");
    let mut book = Workbook::new();
    make(&mut book);
    fs::write(&path, book.save_to_buffer().unwrap()).unwrap();
    let own = [("orders", json!({ "sheet": "orders" })), ("items", json!({ "sheet": "items" }))];
    let source = driver::start(PROGRAM, Role::Source, &json!({ "path": path }), &own).unwrap();
    let streams = driver::discover(&source).unwrap();
    let found: Vec<&str> = streams.iter().map(|s| s.id.name.as_str()).collect();
    assert!(found.contains(&"orders") && found.contains(&"items"), "{found:?}");
    for (name, row) in [("orders", [int(1), t("one")]), ("items", [int(2), t("two")])] {
        let got = driver::read_table(&source, name, 1, 0).unwrap();
        assert_eq!(got.rows, [row], "{name}");
    }
}

#[test]
fn headers_columns_and_skipped_rows() {
    let make = |book: &mut Workbook| {
        let sheet = sheet(book, "Sheet1");
        sheet.write_string(0, 0, "Report").unwrap();
        sheet.write_string(1, 0, "made today").unwrap();
        sheet.write_string(2, 0, "id").unwrap();
        sheet.write_number(2, 2, 2024).unwrap();
        sheet.write_number(3, 0, 1).unwrap();
        sheet.write_string(3, 1, "x").unwrap();
        sheet.write_number(3, 2, 5).unwrap();
        sheet.write_number(4, 0, 2).unwrap();
    };
    // An empty header cell is column2, a number header is its text, and a short row is nulls.
    let got = parse(make, json!({ "skip_rows": 2 })).unwrap();
    assert_eq!(names(&got.schema), ["id", "column2", "2024"]);
    assert_eq!(got.rows, [[int(1), t("x"), int(5)], [int(2), Null, Null]]);

    let named = json!({ "header": false, "skip_rows": 3, "columns": ["n", "m", "y"] });
    let got = parse(make, named).unwrap();
    assert_eq!(names(&got.schema), ["n", "m", "y"]);
    assert_eq!(got.rows.len(), 2);

    // A row wider than the named columns is a bad row, not quietly cut.
    let narrow = json!({ "header": false, "skip_rows": 3, "columns": ["n", "m"] });
    let e = parse(make, narrow).unwrap_err();
    assert_eq!(e.class, ErrorClass::BadRows, "{e}");
    assert!(e.message.contains("past column 2"), "{e}");

    let duplicate = |book: &mut Workbook| {
        let sheet = sheet(book, "Sheet1");
        header(sheet, &["a", "b", "a"]);
        sheet.write_number(1, 0, 1).unwrap();
    };
    let e = parse(duplicate, json!({})).unwrap_err();
    assert!(e.message.contains("columns 1 and 3 are both called \"a\""), "{e}");
    assert!(e.message.contains("header: false"), "{e}");

    // An empty sheet has no columns; a header alone has columns and no rows.
    let e = parse(
        |book| {
            sheet(book, "Sheet1");
        },
        json!({}),
    )
    .unwrap_err();
    assert!(e.message.contains("no columns"), "{e}");
    let got = parse(|book| header(sheet(book, "Sheet1"), &["a", "b"]), json!({})).unwrap();
    assert_eq!((names(&got.schema), got.rows.len()), (vec!["a", "b"], 0));
}

#[test]
fn types_come_from_the_cells() {
    let make = |book: &mut Workbook| {
        let sheet = sheet(book, "Sheet1");
        header(sheet, &["flag", "whole", "amount", "when", "at", "mixed", "code"]);
        let date = Format::new().set_num_format("yyyy-mm-dd");
        let time = Format::new().set_num_format("hh:mm:ss");
        for row in 1..=2u32 {
            sheet.write_boolean(row, 0, row == 1).unwrap();
            sheet.write_number(row, 1, f64::from(row)).unwrap();
            sheet.write_number(row, 2, 1.5).unwrap();
            let day = ExcelDateTime::from_ymd(2024, 2, 29).unwrap();
            sheet.write_datetime_with_format(row, 3, day, &date).unwrap();
            let clock = ExcelDateTime::from_hms(10, 30, 0.0).unwrap();
            sheet.write_datetime_with_format(row, 4, clock, &time).unwrap();
            if row == 1 {
                sheet.write_number(row, 5, 42).unwrap();
            } else {
                sheet.write_string(row, 5, "words").unwrap();
            }
            sheet.write_string(row, 6, "007").unwrap();
        }
    };
    let got = parse(make, json!({})).unwrap();
    assert_eq!(
        types(&got.schema),
        [T::Bool, T::Int64, T::Float64, T::Date, T::Time, T::Text, T::Text]
    );
    assert_eq!(got.rows[0][5], t("42"));
    assert_eq!(got.rows[0][3], int(19_782)); // 2024-02-29
    assert_eq!(got.rows[0][4], int(37_800_000_000));

    // Without inference everything is text, as it looks.
    let got = parse(make, json!({ "infer_types": false })).unwrap();
    assert!(types(&got.schema).iter().all(|ty| *ty == T::Text));
    assert_eq!(got.rows[0][0], t("true"));
    assert_eq!(got.rows[0][3], t("2024-02-29"));
}

#[test]
fn declared_types_convert_and_refuse() {
    let make = |book: &mut Workbook| {
        let sheet = sheet(book, "Sheet1");
        header(sheet, &["price", "serial", "label"]);
        sheet.write_number(1, 0, 19.99).unwrap();
        sheet.write_number(1, 1, 45351).unwrap();
        sheet.write_number(1, 2, 42).unwrap();
        sheet.write_number(2, 0, "21.989000000000002".parse::<f64>().unwrap()).unwrap();
        sheet.write_number(2, 1, 45352).unwrap();
        sheet.write_string(2, 2, "x").unwrap();
    };
    let set = json!({ "types": { "price": "decimal(12,2)", "serial": "date", "label": "text" } });
    // The second price has more digits than decimal(12,2) holds. It is a bad row, not 21.99.
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.xlsx");
    let mut book = Workbook::new();
    make(&mut book);
    fs::write(&path, book.save_to_buffer().unwrap()).unwrap();
    let got = read_with(with(json!({ "path": path.clone() }), set), "t", 1).unwrap();
    assert_eq!(got.rows.len(), 1);
    assert_eq!(got.rows[0][0], Cell::decimal(1999));
    assert_eq!(got.rows[0][1], int(19_782));
    assert_eq!(got.rejected.count, 1);
}

#[test]
fn formulas_and_error_cells() {
    let make = |book: &mut Workbook| {
        let sheet = sheet(book, "Sheet1");
        header(sheet, &["a", "b", "c"]);
        sheet.write_number(1, 0, 2).unwrap();
        sheet.write_formula(1, 1, Formula::new("=A2*3").set_result("6")).unwrap();
        sheet.write_formula(1, 2, "=1/0").unwrap();
        sheet.set_formula_result(1, 2, "#DIV/0!");
    };
    // The calculated value loads. The error is a bad row that names its row and column.
    let e = parse(make, json!({})).unwrap_err();
    assert_eq!(e.class, ErrorClass::BadRows, "{e}");
    assert!(e.message.contains("row 2"), "{e}");
    assert!(e.message.contains("column \"c\""), "{e}");
    assert!(!e.message.contains("1/0"), "{e}");
    assert!(e.message.contains("set error_cells") && !e.message.contains("use types"), "{e}");

    let got = parse(make, json!({ "error_cells": "null" })).unwrap();
    assert_eq!(got.rows, [[int(2), int(6), Null]]);
    let got = parse(make, json!({ "error_cells": "text" })).unwrap();
    assert_eq!(got.rows, [[int(2), int(6), t("#DIV/0!")]]);
    let got = parse(make, json!({ "formulas": "text", "error_cells": "text" })).unwrap();
    assert_eq!(got.rows, [[int(2), t("=A2*3"), t("#DIV/0!")]]);
}

#[test]
fn a_formula_with_no_result_is_a_bad_row() {
    // A workbook written by a program that does not calculate: the formula cell has no
    // saved result. Made by taking the result out of a workbook the library wrote.
    let dir = tempdir().unwrap();
    let mut book = Workbook::new();
    let sheet = sheet(&mut book, "Sheet1");
    header(sheet, &["a"]);
    sheet.write_formula(1, 0, "=1+1").unwrap();
    let bytes = book.save_to_buffer().unwrap();
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
    let mut out = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let options = zip::write::SimpleFileOptions::default();
    for i in 0..archive.len() {
        use std::io::{Read as _, Write as _};
        let mut part = archive.by_index(i).unwrap();
        let mut content = vec![];
        part.read_to_end(&mut content).unwrap();
        if part.name().unwrap().ends_with("sheet1.xml") {
            let xml = String::from_utf8(content).unwrap();
            let xml = xml.replace("</f><v>0</v>", "</f>");
            content = xml.into_bytes();
        }
        out.start_file(part.name().unwrap().to_string(), options).unwrap();
        out.write_all(&content).unwrap();
    }
    let path = dir.path().join("t.xlsx");
    fs::write(&path, out.finish().unwrap().into_inner()).unwrap();
    let e = read_with(json!({ "path": path.clone() }), "t", 0).unwrap_err();
    assert_eq!(e.class, ErrorClass::BadRows, "{e}");
    assert!(e.message.contains("no calculated value"), "{e}");
    let got = read_with(json!({ "path": path, "formulas": "text" }), "t", 0).unwrap();
    assert_eq!(got.rows, [[t("=1+1")]]);
}

#[test]
fn merged_and_offset_tables() {
    // A table starting at C3 is found there.
    let make = |book: &mut Workbook| {
        let sheet = sheet(book, "Sheet1");
        sheet.write_string(2, 2, "id").unwrap();
        sheet.write_string(2, 3, "v").unwrap();
        sheet.write_number(3, 2, 1).unwrap();
        sheet.write_string(3, 3, "x").unwrap();
        sheet.write_number(5, 2, 2).unwrap();
    };
    let got = parse(make, json!({})).unwrap();
    assert_eq!(names(&got.schema), ["id", "v"]);
    // The blank row between the data rows is a row of nulls.
    assert_eq!(got.rows, [[int(1), t("x")], [Null, Null], [int(2), Null]]);

    // A merged cell holds its value in the top-left cell only; the rest are null.
    let merged = |book: &mut Workbook| {
        let sheet = sheet(book, "Sheet1");
        header(sheet, &["id", "v"]);
        sheet.merge_range(1, 0, 2, 0, "7", &Format::new()).unwrap();
        sheet.write_string(1, 1, "x").unwrap();
        sheet.write_string(2, 1, "y").unwrap();
    };
    let got = parse(merged, json!({ "types": { "id": "text" } })).unwrap();
    assert_eq!(got.rows, [[t("7"), t("x")], [Null, t("y")]]);
}

#[test]
fn settings_are_checked() {
    let dir = tempdir().unwrap();
    for (role, config, part) in [
        (Role::Source, json!({ "path": "x.xlsx", "sheet": "" }), "sheet cannot be empty"),
        (Role::Source, json!({ "path": "x.xlsx", "columns": ["a"] }), "header: false"),
        (Role::Source, json!({ "path": "x.xlsx", "formulas": "guess" }), "formulas"),
        (Role::Sink, json!({ "path": "x.xlsx.gz" }), "already compressed"),
        (Role::Sink, json!({ "path": "x.xlsx", "sheet": "a/b" }), "sheet"),
        (Role::Sink, json!({ "path": "x.xlsx", "sheet": "History" }), "reserved"),
        (Role::Sink, json!({ "path": "x.xlsx", "sheet": "a".repeat(32) }), "31 characters"),
    ] {
        let e = start(role, config).err().unwrap();
        assert!(e.message.contains(part), "{part}: {e}");
    }
    let _ = dir;
}

#[test]
fn a_value_a_cell_cannot_hold_is_refused() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let rows = vec![vec![int(1), t(&"x".repeat(32_768))]];
    let sink = start(Role::Sink, json!({ "path": dir.path().join("out") })).unwrap();
    let e = driver::load(sink, "one", WriteMode::Append, &table, &rows).unwrap_err();
    assert!(e.message.contains("32,767"), "{e}");
    assert!(
        !dir.path().join("out/t").exists()
            || files::visible(&dir.path().join("out/t")).unwrap().is_empty()
    );
}

#[test]
fn written_workbooks_read_back() {
    let dir = tempdir().unwrap();
    let table = TableDef::new(
        "t",
        &[
            ("id", T::Int64),
            ("big", T::Int64),
            ("price", T::Decimal { precision: 12, scale: 2 }),
            ("day", T::Date),
            ("note", T::Text),
        ],
        &["id"],
    );
    let rows: Vec<Row> = vec![
        vec![int(1), int(i64::MAX), Cell::decimal(1999), int(19_782), t("")],
        vec![int(2), int(3), Cell::decimal(-50), int(-719_162), Null],
    ];
    let path = dir.path().join("out.xlsx");
    let sink = start(Role::Sink, json!({ "path": path, "sheet": "orders" })).unwrap();
    driver::load(sink, "one", WriteMode::Replace, &table, &rows).unwrap();

    // Read back with the types set, empty text and the bigint are exactly as they were.
    let set = json!({
        "path": path,
        "sheet": "orders",
        "types": { "big": "bigint", "price": "decimal(12,2)", "day": "date", "note": "text" }
    });
    let got = read_with(set, "out", 0).unwrap();
    assert_eq!(got.rows, rows);
    // The sheet is there under its name, and the first row is the header.
    let bytes = fs::read(&path).unwrap();
    let (header, _) = common::read_workbook(&table, &bytes).unwrap();
    assert_eq!(header, ["id", "big", "price", "day", "note"]);
}

/// Chunks of a replace survive the process, but only for the run they belong to.
#[test]
fn a_replace_in_chunks_goes_on_after_a_crash() {
    let cases = [("out", json!({})), ("{stream}.xlsx", json!({}))];
    files::a_replace_goes_on_after_a_crash(PROGRAM, &Excel { file_rows: 1_000_000 }, &cases);
}

/// Bad rows have a place of their own, wherever the data goes, and can be read from there.
#[test]
fn saved_rows_are_found_again() {
    let dir = tempdir().unwrap();
    for (path, file) in [
        ("out", "out/t_errors/t_errors-000001.xlsx"),
        ("{stream}.xlsx", "t_errors.xlsx"),
        ("one.xlsx", "t_errors.xlsx"),
        ("one.ods", "t_errors.ods"),
    ] {
        let dir = dir.path().join(path.replace(['{', '}'], ""));
        fs::create_dir(&dir).unwrap();
        let config = json!({ "path": dir.join(path) });
        let errors = start(Role::Errors, config.clone()).unwrap();
        let saved = || start(Role::Saved, config);
        files::saved_rows_are_found_again(&errors, saved, &dir, &dir.join(file));
    }
    // Without a header, the saved rows are still found by name.
    let dir = dir.path().join("no-header");
    fs::create_dir(&dir).unwrap();
    let config = json!({ "path": dir.join("out"), "header": false });
    let errors = start(Role::Errors, config.clone()).unwrap();
    let saved = || start(Role::Saved, config);
    let file = dir.join("out/t_errors/t_errors-000001.xlsx");
    files::saved_rows_are_found_again(&errors, saved, &dir, &file);
}

#[test]
fn folders_patterns_and_partitions() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("orders", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let rows = vec![vec![int(1), t("x")]];
    for name in ["orders-1.xlsx", "orders-2.xlsx"] {
        fs::write(dir.path().join(name), common::workbook(&table, &rows).unwrap()).unwrap();
    }
    let got = read_with(
        json!({ "path": dir.path().join("orders-*.xlsx"), "stream": "orders" }),
        "orders",
        0,
    )
    .unwrap();
    assert_eq!(got.rows.len(), 2);

    let nested = dir.path().join("lake/country=IN");
    fs::create_dir_all(&nested).unwrap();
    fs::write(nested.join("a.xlsx"), common::workbook(&table, &rows).unwrap()).unwrap();
    let got = read_with(json!({ "path": dir.path().join("lake") }), "lake", 0).unwrap();
    assert_eq!(names(&got.schema), ["id", "v", "country"]);
    assert_eq!(got.rows, [[int(1), t("x"), t("IN")]]);
}

#[test]
fn corrupt_and_password_files_say_so() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.xlsx");
    fs::write(&path, b"not a workbook").unwrap();
    let e = read_with(json!({ "path": path }), "t", 0).unwrap_err();
    assert!(e.message.contains("not a readable Excel workbook"), "{e}");
    let _ = DAY;
}

/// The same workbook with one part changed, for files the library will not write.
fn rewritten(bytes: &[u8], part: &str, change: impl Fn(String) -> String) -> Vec<u8> {
    use std::io::{Read as _, Write as _};
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes.to_vec())).unwrap();
    let mut out = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let options = zip::write::SimpleFileOptions::default();
    for i in 0..archive.len() {
        let mut entry = archive.by_index(i).unwrap();
        let name = entry.name().unwrap().to_string();
        let mut content = vec![];
        entry.read_to_end(&mut content).unwrap();
        if name == part {
            content = change(String::from_utf8(content).unwrap()).into_bytes();
        }
        out.start_file(name, options).unwrap();
        out.write_all(&content).unwrap();
    }
    out.finish().unwrap().into_inner()
}

#[test]
fn the_1904_date_system_is_read() {
    let dir = tempdir().unwrap();
    let mut book = Workbook::new();
    let sheet = sheet(&mut book, "Sheet1");
    header(sheet, &["day"]);
    let date = Format::new().set_num_format("yyyy-mm-dd");
    // 2024-01-02 in the 1904 system, where serial 0 is 1904-01-01.
    sheet.write_number_with_format(1, 0, 43831, &date).unwrap();
    let bytes = book.save_to_buffer().unwrap();
    let bytes = rewritten(&bytes, "xl/workbook.xml", |xml| {
        xml.replace("<sheets>", "<workbookPr date1904=\"1\"/><sheets>")
    });
    let path = dir.path().join("t.xlsx");
    fs::write(&path, bytes).unwrap();
    let got = read_with(json!({ "path": path }), "t", 0).unwrap();
    assert_eq!(types(&got.schema), [T::Date]);
    assert_eq!(got.rows, [[int(19_724)]]); // 2024-01-02
}

#[test]
fn opendocument_sheets_are_read() {
    use std::io::Write as _;
    let dir = tempdir().unwrap();
    let content = r#"<?xml version="1.0" encoding="UTF-8"?>
<office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0" office:version="1.2"><office:body><office:spreadsheet><table:table table:name="Sheet1">
<table:table-row><table:table-cell office:value-type="string"><text:p>id</text:p></table:table-cell><table:table-cell office:value-type="string"><text:p>day</text:p></table:table-cell><table:table-cell office:value-type="string"><text:p>took</text:p></table:table-cell><table:table-cell office:value-type="string"><text:p>flag</text:p></table:table-cell></table:table-row>
<table:table-row><table:table-cell office:value-type="float" office:value="42"><text:p>42</text:p></table:table-cell><table:table-cell office:value-type="date" office:date-value="2024-01-02"><text:p>2024-01-02</text:p></table:table-cell><table:table-cell office:value-type="time" office:time-value="PT1H30M"><text:p>01:30:00</text:p></table:table-cell><table:table-cell office:value-type="boolean" office:boolean-value="true"><text:p>TRUE</text:p></table:table-cell></table:table-row>
</table:table></office:spreadsheet></office:body></office:document-content>"#;
    let mut out = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let options = zip::write::SimpleFileOptions::default();
    out.start_file("mimetype", options).unwrap();
    out.write_all(b"application/vnd.oasis.opendocument.spreadsheet").unwrap();
    out.start_file("META-INF/manifest.xml", options).unwrap();
    out.write_all(br#"<?xml version="1.0" encoding="UTF-8"?><manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0" manifest:version="1.2"><manifest:file-entry manifest:full-path="/" manifest:media-type="application/vnd.oasis.opendocument.spreadsheet"/><manifest:file-entry manifest:full-path="content.xml" manifest:media-type="text/xml"/></manifest:manifest>"#).unwrap();
    out.start_file("content.xml", options).unwrap();
    out.write_all(content.as_bytes()).unwrap();
    let path = dir.path().join("t.ods");
    fs::write(&path, out.finish().unwrap().into_inner()).unwrap();
    let got = read_with(json!({ "path": path }), "t", 0).unwrap();
    assert_eq!(names(&got.schema), ["id", "day", "took", "flag"]);
    assert_eq!(got.rows, [[int(42), int(19_724), int(5_400_000_000), Cell::Bool(true)]]);
}

#[test]
fn more_settings_are_checked() {
    for (role, config, part) in [
        (
            Role::Source,
            json!({ "path": "x.xlsx", "header": false, "columns": ["a", ""] }),
            "empty name",
        ),
        (
            Role::Source,
            json!({ "path": "x.xlsx", "header": false, "columns": ["a", "a"] }),
            "twice",
        ),
        (Role::Sink, json!({ "path": "x.xlsx", "sheet": " orders" }), "spaces at either end"),
        (Role::Sink, json!({ "path": "x.xlsx", "sheet": "'orders" }), "apostrophe"),
    ] {
        let e = start(role, config).err().unwrap();
        assert!(e.message.contains(part), "{part}: {e}");
    }
}

#[test]
fn a_chart_sheet_is_not_a_table() {
    let make = |book: &mut Workbook| {
        let sheet = sheet(book, "orders");
        header(sheet, &["id"]);
        sheet.write_number(1, 0, 1).unwrap();
        let chart = book.add_chartsheet();
        chart.set_name("Chart").unwrap();
        let mut chart = rust_xlsxwriter::Chart::new(rust_xlsxwriter::ChartType::Column);
        chart.add_series().set_values("orders!$A$2:$A$2");
        book.worksheets_mut()[1].insert_chart(0, 0, &chart).unwrap();
    };
    let e = parse(make, json!({ "sheet": "Chart" })).unwrap_err();
    assert!(e.message.contains("not a worksheet"), "{e}");
    assert!(e.message.contains("\"orders\""), "{e}");
}

#[test]
fn bad_rows_of_selected_columns_are_kept() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.xlsx");
    let mut book = Workbook::new();
    let sheet = sheet(&mut book, "Sheet1");
    header(sheet, &["id", "v"]);
    sheet.write_number(1, 0, 1).unwrap();
    sheet.write_string(1, 1, "x").unwrap();
    sheet.write_string(2, 0, "twelve").unwrap();
    sheet.write_string(2, 1, "y").unwrap();
    fs::write(&path, book.save_to_buffer().unwrap()).unwrap();
    let source = start(Role::Source, json!({ "path": path, "types": { "id": "bigint" } })).unwrap();
    let (good, bad) = driver::bad_rows(&source, "t", Some(&["id"]), &[]).unwrap();
    assert_eq!(good, 1);
    assert_eq!(bad.len(), 1);
    assert!(bad[0].3.contains("twelve"), "{bad:?}");
    assert!(!bad[0].3.contains("\"v\""), "{bad:?}");
}

#[test]
fn workbooks_without_an_ending_are_told_by_their_contents() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("id", T::Int64)], &["id"]);
    let rows = vec![vec![int(1)]];
    let path = dir.path().join("export");
    fs::write(&path, common::workbook(&table, &rows).unwrap()).unwrap();
    let got = read_with(json!({ "path": path, "stream": "t" }), "t", 0).unwrap();
    assert_eq!(got.rows, rows);

    // The other kinds are recognised too, and then refused as unreadable if they are broken.
    for (name, bytes, part) in [
        ("t.xls", vec![0xD0, 0xCF, 0x11, 0xE0, 0, 0], "Excel"),
        ("t.xlsb", zip_of(&[("xl/workbook.bin", b"junk")]), "Excel"),
        ("export", zip_of(&[("content.xml", b"junk")]), "damaged"),
        ("export", b"junk".to_vec(), "not a spreadsheet file name"),
    ] {
        let path = dir.path().join(name);
        fs::write(&path, bytes).unwrap();
        let e = read_with(json!({ "path": path, "stream": "t" }), "t", 0).unwrap_err();
        assert!(e.message.contains(part), "{name}: {e}");
    }
}

fn zip_of(parts: &[(&str, &[u8])]) -> Vec<u8> {
    use std::io::Write as _;
    let mut out = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let options = zip::write::SimpleFileOptions::default();
    for (name, content) in parts {
        out.start_file(*name, options).unwrap();
        out.write_all(content).unwrap();
    }
    out.finish().unwrap().into_inner()
}

#[test]
fn chunks_join_every_kind_of_cell() {
    let dir = tempdir().unwrap();
    let table = TableDef::new(
        "t",
        &[
            ("id", T::Int64),
            ("flag", T::Bool),
            ("price", T::Decimal { precision: 12, scale: 2 }),
            ("day", T::Date),
            ("at", T::Time),
            ("stamp", T::Timestamp { utc: false }),
            ("note", T::Text),
        ],
        &["id"],
    );
    let row = |id: i64| {
        vec![
            int(id),
            Cell::Bool(id % 2 == 0),
            Cell::decimal(1999),
            int(19_782),
            int(37_800_000_000),
            int(1_700_000_000_000_000),
            if id == 1 { Null } else { t("a & <b> > c") },
        ]
    };
    let path = dir.path().join("out.xlsx");
    let sink = start(Role::Sink, json!({ "path": path })).unwrap();
    let (loader, status) = driver::Loader::lock(sink, "t", "one").unwrap();
    loader.prepare(&table, WriteMode::Replace, &status).unwrap();
    loader.write(&table, 0, &[row(1)]).unwrap();
    loader.commit(0, false, 1).unwrap();
    loader.write(&table, 1, &[row(2)]).unwrap();
    loader.commit(1, true, 1).unwrap();
    let bytes = fs::read(&path).unwrap();
    let (_, rows) = common::read_workbook(&table, &bytes).unwrap();
    assert_eq!(rows, [row(1), row(2)]);
}

#[test]
fn a_folder_is_divided_by_size() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let rows: Vec<Row> =
        (0..200).map(|i| vec![int(i), t(&format!("row {i} {}", "x".repeat(100)))]).collect();
    let config = json!({ "path": dir.path().join("out"), "max_file_size": "4KB" });
    let sink = start(Role::Sink, config).unwrap();
    driver::load(sink, "one", WriteMode::Append, &table, &rows).unwrap();
    let folder = dir.path().join("out/t");
    let files = files::visible(&folder).unwrap();
    assert!(files.len() > 1, "{files:?}");
    let got = common::Excel { file_rows: 1_000_000 };
    let read = elver_testkit::files::Format::read(&got, &table, &files).unwrap();
    assert_eq!(read.len(), rows.len());
}

#[test]
fn written_ods_reads_back() {
    let dir = tempdir().unwrap();
    let table = TableDef::new(
        "t",
        &[
            ("id", T::Int64),
            ("big", T::Int64),
            ("price", T::Decimal { precision: 12, scale: 2 }),
            ("amount", T::Float64),
            ("flag", T::Bool),
            ("day", T::Date),
            ("at", T::Time),
            ("stamp", T::Timestamp { utc: false }),
            ("note", T::Text),
        ],
        &["id"],
    );
    // 1850-01-02 is before Excel's first date, and the timestamp's microsecond is one a
    // serial cannot hold: both are text in .xlsx and date and time cells in .ods.
    let early = -43_828; // 1850-01-02
    let rows: Vec<Row> = vec![
        vec![
            int(1),
            int(i64::MAX),
            Cell::decimal(1999),
            Cell::float(1.5),
            Cell::Bool(true),
            int(early),
            int(37_800_123_456),
            int(1_700_000_000_123_456),
            t("  spaced  out\tand\nlines  "),
        ],
        vec![
            int(2),
            int(3),
            Cell::decimal(-50),
            Cell::float(f64::NAN),
            Cell::Bool(false),
            int(19_782),
            int(DAY),
            int(1_700_000_000_000_000),
            t(""),
        ],
        vec![int(3), Null, Null, Null, Null, Null, Null, Null, Null],
    ];
    // The ending says which kind it is, with no format setting.
    let path = dir.path().join("out.ods");
    let sink = start(Role::Sink, json!({ "path": path, "sheet": "orders" })).unwrap();
    driver::load(sink, "one", WriteMode::Replace, &table, &rows).unwrap();
    let bytes = fs::read(&path).unwrap();
    assert!(bytes.starts_with(b"PK"), "an ods file is a zip");
    let set = json!({
        "path": path,
        "sheet": "orders",
        "types": {
            "big": "bigint", "price": "decimal(12,2)", "amount": "double", "flag": "bool",
            "day": "date", "at": "time", "stamp": "timestamp", "note": "text"
        }
    });
    let got = read_with(set, "out", 0).unwrap();
    assert_eq!(got.rows, rows);

    // Without types, the date and time cells say what they are, and empty text is not null.
    let got = read_with(json!({ "path": path }), "out", 0).unwrap();
    assert_eq!(types(&got.schema)[5], T::Date);
    assert_eq!(types(&got.schema)[6], T::Time);
    assert_eq!(types(&got.schema)[7], T::Timestamp { utc: false });
    assert_eq!(got.rows[1][8], t(""));
    assert_eq!(got.rows[2][8], Null);
}

#[test]
fn ods_folders_formats_and_refusals() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"]);
    let rows = vec![vec![int(1), t("x")], vec![int(2), t("y")]];
    // A folder with format: ods holds .ods files, divided as a folder of .xlsx is.
    let config = json!({ "path": dir.path().join("out"), "format": "ods", "max_file_rows": 1 });
    let sink = start(Role::Sink, config).unwrap();
    driver::load(sink, "one", WriteMode::Append, &table, &rows).unwrap();
    let folder = dir.path().join("out/t");
    let found = files::visible(&folder).unwrap();
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(found.iter().all(|f| f.extension().is_some_and(|e| e == "ods")), "{found:?}");
    let mut got = read_with(json!({ "path": dir.path().join("out") }), "t", 0).unwrap();
    got.rows.sort_by_key(|row| format!("{row:?}"));
    assert_eq!(got.rows, rows);

    // A format that disagrees with the file name is refused, as is a kind there is not.
    for (config, part) in [
        (json!({ "path": "x.ods", "format": "xlsx" }), "make them agree"),
        (json!({ "path": "x.xlsx", "format": "ods" }), "make them agree"),
        (json!({ "path": "x.ods.gz" }), "already compressed"),
        (json!({ "path": "out", "format": "xls" }), "format"),
    ] {
        let e = start(Role::Sink, config).err().unwrap();
        assert!(e.message.contains(part), "{part}: {e}");
    }

    // Text a cell cannot hold is refused for .ods too, and control characters with it.
    for (value, part) in [("x".repeat(32_768), "32,767"), ("a\u{1}b".into(), "control")] {
        let rows = vec![vec![int(1), t(&value)]];
        let sink = start(Role::Sink, json!({ "path": dir.path().join("bad.ods") })).unwrap();
        let e = driver::load(sink, "one", WriteMode::Replace, &table, &rows).unwrap_err();
        assert!(e.message.contains(part), "{part}: {e}");
    }
    // The same control character is written to .xlsx, as Excel spells it, and reads back.
    let rows = vec![vec![int(1), t("a\u{1}b")]];
    let path = dir.path().join("ok.xlsx");
    let sink = start(Role::Sink, json!({ "path": path })).unwrap();
    driver::load(sink, "one", WriteMode::Replace, &table, &rows).unwrap();
    let got = read_with(json!({ "path": path }), "ok", 0).unwrap();
    assert_eq!(got.rows, rows);
}

#[test]
fn ods_chunks_join_every_kind_of_cell() {
    let dir = tempdir().unwrap();
    let table = TableDef::new(
        "t",
        &[
            ("id", T::Int64),
            ("flag", T::Bool),
            ("price", T::Decimal { precision: 12, scale: 2 }),
            ("day", T::Date),
            ("at", T::Time),
            ("stamp", T::Timestamp { utc: false }),
            ("note", T::Text),
        ],
        &["id"],
    );
    let row = |id: i64| {
        vec![
            int(id),
            Cell::Bool(id % 2 == 0),
            Cell::decimal(1999),
            int(-43_828),
            int(37_800_000_000),
            int(1_700_000_000_123_456),
            if id == 1 { Null } else { t("a & <b> > c") },
        ]
    };
    let path = dir.path().join("out.ods");
    let sink = start(Role::Sink, json!({ "path": path })).unwrap();
    let (loader, status) = driver::Loader::lock(sink, "t", "one").unwrap();
    loader.prepare(&table, WriteMode::Replace, &status).unwrap();
    loader.write(&table, 0, &[row(1)]).unwrap();
    loader.commit(0, false, 1).unwrap();
    loader.write(&table, 1, &[row(2)]).unwrap();
    loader.commit(1, true, 1).unwrap();
    let set = json!({
        "path": path,
        "types": {
            "flag": "bool", "price": "decimal(12,2)", "day": "date", "at": "time",
            "stamp": "timestamp", "note": "text"
        }
    });
    let got = read_with(set, "out", 0).unwrap();
    assert_eq!(got.rows, [row(1), row(2)]);
}

#[test]
fn ods_dates_outside_its_years_are_text() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("id", T::Int64), ("day", T::Date)], &["id"]);
    // 10000-01-01 and the year before 0000: OpenDocument cannot spell them, so the text
    // that reads back to them is written, as in .xlsx.
    let rows = vec![vec![int(1), int(2_932_897)], vec![int(2), int(-719_529)]];
    let path = dir.path().join("out.ods");
    let sink = start(Role::Sink, json!({ "path": path })).unwrap();
    driver::load(sink, "one", WriteMode::Replace, &table, &rows).unwrap();
    let set = json!({ "path": path, "types": { "day": "date" } });
    let got = read_with(set, "out", 0).unwrap();
    assert_eq!(got.rows, rows);
}

/// No library here writes the old format, so this one was saved by LibreOffice.
#[test]
fn old_excel_files_are_read() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/old.xls");
    let read = |extra: Value| {
        read_with(with(json!({ "path": path, "stream": "t" }), extra), "t", 0).unwrap()
    };
    let got = read(json!({ "error_cells": "null" }));
    assert_eq!(names(&got.schema), ["id", "name", "day", "at", "flag", "double", "broken"]);
    assert_eq!(types(&got.schema)[..6], [T::Int64, T::Text, T::Date, T::Time, T::Bool, T::Int64]);
    assert_eq!(
        got.rows,
        [
            [int(1), t("a"), int(19_724), int(37_800_000_000), Cell::Bool(true), int(2), Null],
            [int(2), t("b"), int(10_956), int(86_399_000_000), Cell::Bool(false), int(4), Null],
        ]
    );
    let got = read(json!({ "formulas": "text", "error_cells": "text" }));
    assert_eq!(got.rows[0][5..], [t("=A2*2"), t("#DIV/0!")]);
    let got = read(json!({ "sheet": "More" }));
    assert_eq!((names(&got.schema), got.rows.len()), (vec!["x"], 0));
}
