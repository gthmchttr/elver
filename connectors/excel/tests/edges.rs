//! Workbooks that are untidy, hostile or at the edge of what the format holds.

mod common;

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Got};
use serde_json::{json, Value};
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use tempfile::tempdir;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-excel");

fn read(config: Value) -> Result<Got> {
    let source = driver::start(PROGRAM, Role::Source, &config, &[])?;
    driver::read_table(&source, "t", 1, 0)
}

/// The connector with at most this much address space.
fn limited(dir: &Path, megabytes: u64, config: &Value) -> Result<Client> {
    let script = dir.join("limited.sh");
    fs::write(&script, format!("#!/bin/sh\nulimit -v {}\nexec {PROGRAM}\n", megabytes * 1024))?;
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755))?;
    driver::start(script.to_str().unwrap(), Role::Source, config, &[])
}

fn zip_of(parts: &[(&str, &str)]) -> Vec<u8> {
    let mut out = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let options = zip::write::SimpleFileOptions::default();
    for (name, content) in parts {
        out.start_file(*name, options).unwrap();
        out.write_all(content.as_bytes()).unwrap();
    }
    out.finish().unwrap().into_inner()
}

const RELS: &str = r#"<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#;
const BOOK_RELS: &str = r#"<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" Target="sharedStrings.xml"/></Relationships>"#;
const STYLED_RELS: &str = r#"<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/><Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings" Target="sharedStrings.xml"/></Relationships>"#;
const BOOK: &str = r#"<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>"#;

/// A workbook whose sheet has this in it.
fn xlsx(dimension: &str, rows: &str) -> Vec<u8> {
    let sheet = format!(
        r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><dimension ref="{dimension}"/><sheetData>{rows}</sheetData></worksheet>"#
    );
    zip_of(&[
        ("_rels/.rels", RELS),
        ("xl/workbook.xml", BOOK),
        ("xl/_rels/workbook.xml.rels", BOOK_RELS),
        ("xl/worksheets/sheet1.xml", &sheet),
    ])
}

fn text(at: &str, value: &str) -> String {
    format!(r#"<c r="{at}" t="inlineStr"><is><t>{value}</t></is></c>"#)
}

fn ods(rows: &str) -> Vec<u8> {
    let content = format!(
        r#"<office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0" xmlns:calcext="urn:org:documentfoundation:names:experimental:calc:xmlns:calcext:1.0"><office:body><office:spreadsheet><table:table table:name="Sheet1">{rows}</table:table></office:spreadsheet></office:body></office:document-content>"#
    );
    zip_of(&[
        ("mimetype", "application/vnd.oasis.opendocument.spreadsheet"),
        ("META-INF/manifest.xml", "<manifest:manifest/>"),
        ("content.xml", &content),
    ])
}

fn ods_row(cells: &[&str]) -> String {
    format!("<table:table-row>{}</table:table-row>", cells.concat())
}

fn ods_text(v: &str) -> String {
    format!(
        r#"<table:table-cell office:value-type="string"><text:p>{v}</text:p></table:table-cell>"#
    )
}

fn file(dir: &Path, name: &str, bytes: &[u8]) -> Value {
    let path = dir.join(name);
    fs::write(&path, bytes).unwrap();
    json!({ "path": path, "stream": "t" })
}

#[test]
fn cells_far_apart_need_little_memory() {
    let dir = tempdir().unwrap();
    let rows = format!(
        r#"<row r="1">{}</row><row r="1000000">{}</row>"#,
        text("A1", "id"),
        r#"<c r="CV1000000"><v>1</v></c>"#
    );
    let config = file(dir.path(), "t.xlsx", &xlsx("A1:CV1000000", &rows));
    let source = limited(dir.path(), 1500, &config).unwrap();
    let got = driver::read_table(&source, "t", 1, 0).unwrap();
    assert_eq!((got.schema.fields.len(), got.rows.len()), (100, 999_999));
}

#[test]
fn a_zip_bomb_is_refused_before_it_fills_memory() {
    let dir = tempdir().unwrap();
    // 3 GB of one text in the shared strings, a few MB in the file.
    let mut out = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let options =
        zip::write::SimpleFileOptions::default().large_file(true).compression_level(Some(1));
    for (name, content) in [
        ("_rels/.rels", RELS),
        ("xl/workbook.xml", BOOK),
        ("xl/_rels/workbook.xml.rels", BOOK_RELS),
        ("xl/worksheets/sheet1.xml", "<worksheet><sheetData/></worksheet>"),
    ] {
        out.start_file(name, options).unwrap();
        out.write_all(content.as_bytes()).unwrap();
    }
    out.start_file("xl/sharedStrings.xml", options).unwrap();
    out.write_all(b"<sst><si><t>").unwrap();
    let block = vec![b'a'; 1 << 20];
    for _ in 0..3000 {
        out.write_all(&block).unwrap();
    }
    out.write_all(b"</t></si></sst>").unwrap();
    let config = file(dir.path(), "t.xlsx", &out.finish().unwrap().into_inner());
    let source = limited(dir.path(), 4000, &config).unwrap();
    let e = driver::read_table(&source, "t", 1, 0).unwrap_err();
    assert!(e.message.contains("unpacks to more than"), "{e}");
}

#[test]
fn blank_rows_the_sheet_only_declares_are_not_rows() {
    let dir = tempdir().unwrap();
    let rows = format!(
        r#"<row r="1">{}</row><row r="2"><c r="A2"><v>1</v></c></row><row r="3"><c r="A3" s="0"/></row>"#,
        text("A1", "id")
    );
    let config = file(dir.path(), "t.xlsx", &xlsx("A1:B1048576", &rows));
    let got = read(config).unwrap();
    assert_eq!(got.schema.fields.len(), 1);
    assert_eq!(got.rows, [[Cell::Int(1)]]);
}

fn table() -> TableDef {
    TableDef::new("t", &[("a", T::Int64), ("b", T::Int64)], &[])
}

/// Blank rows and columns at the edges of what was written come back, with and without a header.
#[test]
fn null_rows_and_columns_at_the_edges_come_back() {
    use Cell::{Int, Null};
    let rows: Vec<Row> =
        vec![vec![Null, Null], vec![Null, Int(1)], vec![Null, Int(2)], vec![Null, Null]];
    for name in ["t.xlsx", "t.ods"] {
        for header in [true, false] {
            let dir = tempdir().unwrap();
            let path = dir.path().join(name);
            let config = json!({ "path": path, "header": header });
            let sink = driver::start(PROGRAM, Role::Sink, &config, &[]).unwrap();
            driver::load(sink, "one", WriteMode::Replace, &table(), &rows).unwrap();
            let mut saved = json!({ "path": path, "header": header, "stream": "t" });
            saved["types"] = if header {
                json!({ "a": "bigint", "b": "bigint" })
            } else {
                json!({ "column1": "bigint", "column2": "bigint" })
            };
            assert_eq!(read(saved.clone()).unwrap().rows, rows, "{name}, header {header}");

            // The same when the file is put together from chunks.
            let sink =
                driver::start(PROGRAM, Role::Sink, &json!({ "path": path, "header": header }), &[])
                    .unwrap();
            let (loader, status) = driver::Loader::lock(sink, "t", "two").unwrap();
            loader.prepare(&table(), WriteMode::Replace, &status).unwrap();
            loader.write(&table(), 0, &rows[..2]).unwrap();
            loader.commit(0, false, 2).unwrap();
            loader.write(&table(), 1, &rows[2..]).unwrap();
            loader.commit(1, true, 2).unwrap();
            assert_eq!(read(saved).unwrap().rows, rows, "chunks of {name}, header {header}");
        }
    }
}

#[test]
fn the_end_of_a_day_is_not_its_start() {
    let dir = tempdir().unwrap();
    let table = TableDef::new("t", &[("id", T::Int64), ("at", T::Time)], &[]);
    let rows: Vec<Row> =
        vec![vec![Cell::Int(1), Cell::Int(86_400_000_000)], vec![Cell::Int(2), Cell::Int(0)]];
    for name in ["t.xlsx", "t.ods"] {
        let path = dir.path().join(name);
        let sink = driver::start(PROGRAM, Role::Sink, &json!({ "path": path }), &[]).unwrap();
        let (loader, status) = driver::Loader::lock(sink, "t", "one").unwrap();
        loader.prepare(&table, WriteMode::Replace, &status).unwrap();
        loader.write(&table, 0, &rows[..1]).unwrap();
        loader.commit(0, false, 1).unwrap();
        loader.write(&table, 1, &rows[1..]).unwrap();
        loader.commit(1, true, 1).unwrap();
        let got = read(json!({ "path": path, "stream": "t", "types": { "at": "time" } })).unwrap();
        assert_eq!(got.rows, rows, "{name}");
        let got = read(json!({ "path": path, "stream": "t" })).unwrap();
        assert_eq!(got.rows, rows, "{name} without types");
    }
}

#[test]
fn a_broken_duration_is_a_bad_row() {
    let dir = tempdir().unwrap();
    let cell = r#"<table:table-cell office:value-type="time" office:time-value="PT1.é€€S"><text:p>x</text:p></table:table-cell>"#;
    let rows = ods_row(&[&ods_text("at")]) + &ods_row(&[cell]);
    let e = read(file(dir.path(), "t.ods", &ods(&rows))).unwrap_err();
    assert_eq!(e.class, ErrorClass::BadRows, "{e}");
    assert!(e.message.contains("duration"), "{e}");
}

#[test]
fn errors_saved_by_libreoffice_are_errors() {
    let dir = tempdir().unwrap();
    let error = r#"<table:table-cell table:formula="of:=1/0" office:value-type="string" office:string-value="" calcext:value-type="error"><text:p>#DIV/0!</text:p></table:table-cell>"#;
    let empty =
        r#"<table:table-cell table:formula="of:=&quot;&quot;"><text:p/></table:table-cell>"#;
    let rows = ods_row(&[&ods_text("a"), &ods_text("b")]) + &ods_row(&[error, empty]);
    let config = file(dir.path(), "t.ods", &ods(&rows));
    let e = read(config.clone()).unwrap_err();
    assert_eq!(e.class, ErrorClass::BadRows, "{e}");
    let mut config = config;
    config["error_cells"] = "text".into();
    assert_eq!(read(config).unwrap().rows, [[Cell::text("#DIV/0!"), Cell::text("")]]);
}

#[test]
fn a_time_saved_with_15_digits_is_the_time_it_was() {
    let dir = tempdir().unwrap();
    // 2024-03-05 10:30:01 as LibreOffice saves it.
    let rows = format!(
        r#"<row r="1">{}</row><row r="2"><c r="A2" s="1"><v>45356.4375115741</v></c></row>"#,
        text("A1", "at")
    );
    let styles = r#"<styleSheet><cellXfs count="2"><xf numFmtId="0"/><xf numFmtId="22"/></cellXfs></styleSheet>"#;
    let sheet = format!("<worksheet><sheetData>{rows}</sheetData></worksheet>");
    let book = zip_of(&[
        ("_rels/.rels", RELS),
        ("xl/workbook.xml", BOOK),
        ("xl/_rels/workbook.xml.rels", STYLED_RELS),
        ("xl/styles.xml", styles),
        ("xl/worksheets/sheet1.xml", &sheet),
    ]);
    let got = read(file(dir.path(), "t.xlsx", &book)).unwrap();
    assert_eq!(got.rows, [[Cell::Int(1_709_634_601_000_000)]]);
}

#[test]
fn a_day_of_the_1904_system_that_is_serial_60() {
    let dir = tempdir().unwrap();
    let rows = format!(
        r#"<row r="1">{}</row><row r="2"><c r="A2" s="1"><v>60</v></c></row><row r="3"><c r="A3" s="1"><v>0</v></c></row>"#,
        text("A1", "day")
    );
    let styles = r#"<styleSheet><cellXfs count="2"><xf numFmtId="0"/><xf numFmtId="14"/></cellXfs></styleSheet>"#;
    let sheet = format!("<worksheet><sheetData>{rows}</sheetData></worksheet>");
    let book = BOOK.replace("<sheets>", r#"<workbookPr date1904="1"/><sheets>"#);
    let bytes = zip_of(&[
        ("_rels/.rels", RELS),
        ("xl/workbook.xml", &book),
        ("xl/_rels/workbook.xml.rels", STYLED_RELS),
        ("xl/styles.xml", styles),
        ("xl/worksheets/sheet1.xml", &sheet),
    ]);
    let got = read(file(dir.path(), "t.xlsx", &bytes)).unwrap();
    // 1904-03-01 and 1904-01-01.
    assert_eq!(got.rows, [[Cell::Int(-24_047)], [Cell::Int(-24_107)]]);
}

/// One value at the far corner of a sheet would make billions of nulls.
#[test]
fn a_value_far_from_the_table_is_refused() {
    let dir = tempdir().unwrap();
    let rows = format!(
        r#"<row r="1">{}</row><row r="1048576"><c r="XFD1048576"><v>1</v></c></row>"#,
        text("A1", "id")
    );
    let e = read(file(dir.path(), "t.xlsx", &xlsx("A1", &rows))).unwrap_err();
    assert!(e.message.contains("far from the rest"), "{e}");
    let end = r#"<table:table-cell table:number-columns-repeated="16383"/>"#;
    let value = r#"<table:table-cell office:value-type="float" office:value="1"/>"#;
    let rows = ods_row(&[&ods_text("id")])
        + r#"<table:table-row table:number-rows-repeated="1048574"><table:table-cell table:number-columns-repeated="16384"/></table:table-row>"#
        + &ods_row(&[end, value]);
    let e = read(file(dir.path(), "t.ods", &ods(&rows))).unwrap_err();
    assert!(e.message.contains("far from the rest"), "{e}");
}

#[test]
fn a_row_of_errors_read_as_null_is_still_a_row() {
    let dir = tempdir().unwrap();
    let rows = format!(
        r#"<row r="1">{}</row><row r="2"><c r="A2"><v>1</v></c></row><row r="3"><c r="A3" t="e"><v>#N/A</v></c></row>"#,
        text("A1", "id")
    );
    let mut config = file(dir.path(), "t.xlsx", &xlsx("A1", &rows));
    config["error_cells"] = "null".into();
    assert_eq!(read(config).unwrap().rows, [[Cell::Int(1)], [Cell::Null]]);
}

/// A part is checked against its checksum, which is after the last of it.
#[test]
fn a_damaged_sheet_is_refused() {
    let dir = tempdir().unwrap();
    let rows = format!(
        r#"<row r="1">{}</row><row r="2"><c r="A2"><v>1234567</v></c></row>"#,
        text("A1", "id")
    );
    let sheet = format!("<worksheet><sheetData>{rows}</sheetData><extLst/></worksheet>");
    let mut out = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let stored =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for (name, content) in [
        ("_rels/.rels", RELS),
        ("xl/workbook.xml", BOOK),
        ("xl/_rels/workbook.xml.rels", BOOK_RELS),
        ("xl/worksheets/sheet1.xml", &sheet),
    ] {
        out.start_file(name, stored).unwrap();
        out.write_all(content.as_bytes()).unwrap();
    }
    let mut bytes = out.finish().unwrap().into_inner();
    let at = bytes.windows(7).position(|w| w == b"1234567").unwrap();
    bytes[at] = b'9';
    let e = read(file(dir.path(), "t.xlsx", &bytes)).unwrap_err();
    assert!(e.message.contains("damaged"), "{e}");
}

/// Without its styles, dates would be read as numbers.
#[test]
fn styles_that_are_named_and_missing_are_damage() {
    let dir = tempdir().unwrap();
    let bytes = zip_of(&[
        ("_rels/.rels", RELS),
        ("xl/workbook.xml", BOOK),
        ("xl/_rels/workbook.xml.rels", STYLED_RELS),
        ("xl/worksheets/sheet1.xml", "<worksheet><sheetData/></worksheet>"),
    ]);
    let e = read(file(dir.path(), "t.xlsx", &bytes)).unwrap_err();
    assert!(e.message.contains("styles are missing"), "{e}");
}
