//! Writing: one sheet in each workbook, with the values as the format holds them.
//!
//! The workbook is written here rather than by a library, because the libraries drop empty
//! text cells, and empty text is not null. It is a zip of XML parts: the sheet, its styles
//! (the number formats that say a serial is a date, a time or a decimal with its places), and
//! the parts that name them. OpenDocument (`.ods`) workbooks are written the same way, in
//! [`crate::ods`]: a zip whose first part is the uncompressed `mimetype`, then `content.xml`
//! with the sheet in it.
//!
//! A value a cell cannot hold exactly is written as the text that reads back to it, as in CSV:
//! a bigint too large for a double, a decimal whose digits a double would change, NaN, binary
//! as `\x` hex, a UUID, JSON. Dates and times differ by format: Excel holds serial numbers, so
//! a date before 1900 and a timestamp whose microsecond a serial cannot hold are text in
//! `.xlsx`, while OpenDocument holds ISO dates and times, so they are date and time cells in
//! `.ods`. With the same `types` either reads back exactly; without them it is text, which is
//! what it looks like. A cell holds at most 32,767 characters in either format, as Excel and
//! LibreOffice both stop there, so a longer value is refused rather than cut.

use crate::cell;
use crate::config::{Book, Write as Settings, MAX_COLUMNS, MAX_TEXT, SINK_ENDINGS};
use elver_files::input::bad;
use elver_files::out::Out;
use elver_files::settings::Compress;
use elver_files::sink::{self, Input, Part};
use elver_files::value::{decimal, Number, DAY};
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType as T, Field};
use elver_sdk::{Error, Result};
use std::io::{Read as _, Write as _};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub struct Format {
    pub write: Settings,
}

/// One cell to write.
#[derive(Debug, Clone)]
pub enum OutCell {
    Empty,
    Bool(bool),
    Number(f64),
    /// A value with a number format: a date, a time, a timestamp or a decimal. It is held as
    /// what it means — days or microseconds since 1970 — and each format spells it its own
    /// way: a serial number in Excel, an ISO date or duration in OpenDocument.
    Styled(Styled),
    Text(String),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Styled {
    /// Days since 1970-01-01.
    Date(i64),
    /// Microseconds since midnight. A joined part may hold more than a day.
    Time(i64),
    /// Microseconds since 1970-01-01, without a zone.
    Timestamp(i64),
    /// A number, and the decimal places its type's scale asks to show.
    Places(f64, u8),
}

/// The number format a styled cell is shown with, in Excel's terms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Style {
    Date,
    Time,
    Timestamp,
    Places(u8),
}

impl Styled {
    fn style(self) -> Style {
        match self {
            Self::Date(_) => Style::Date,
            Self::Time(_) => Style::Time,
            Self::Timestamp(_) => Style::Timestamp,
            Self::Places(_, places) => Style::Places(places),
        }
    }

    /// The serial number Excel holds it as. `None` for a date or timestamp Excel cannot
    /// hold, which `convert` has already written as text instead, so a part being joined is
    /// the only way one arrives here — and a part was written in the same format.
    fn serial(self) -> Option<f64> {
        match self {
            Self::Date(days) => cell::date_serial(days),
            Self::Time(micros) => Some(micros as f64 / DAY as f64),
            Self::Timestamp(micros) => cell::timestamp_serial(micros),
            Self::Places(value, _) => Some(value),
        }
    }
}

impl OutCell {
    fn bytes(&self) -> u64 {
        match self {
            Self::Empty => 8,
            Self::Bool(_) => 16,
            Self::Number(_) | Self::Styled(_) => 32,
            Self::Text(v) => 32 + v.len() as u64,
        }
    }
}

impl sink::Format for Format {
    const ENDINGS: &'static [&'static str] = &SINK_ENDINGS;
    const HEADER: bool = true;
    type Body = Body;

    fn ending(&self) -> &'static str {
        self.write.format.ending()
    }

    fn begin(&self, out: Out, part: Part) -> Result<Body> {
        if part.compression != Compress::None {
            return Err(Error::config("a workbook is already compressed"));
        }
        if part.fields.len() > MAX_COLUMNS {
            return Err(bad(format!(
                "{} columns, more than the {MAX_COLUMNS} a sheet holds; load fewer columns, \
                 or split the stream",
                part.fields.len()
            )));
        }
        Ok(Body {
            write: self.write.clone(),
            fields: part.fields,
            columns: part.columns,
            out: Mutex::new(Some(out)),
            rows: Mutex::new(vec![]),
            size: Mutex::new(0),
            ended: Mutex::new(None),
        })
    }

    /// Reads the parts back and writes them as one workbook. Each part is a workbook this
    /// connector wrote, so its sheet is read with the same reader a source uses.
    fn join(&self, parts: &[Input], whole: Out) -> Result<()> {
        let mut names: Option<Vec<String>> = None;
        let mut rows: Vec<Vec<OutCell>> = vec![];
        for part in parts {
            let mut bytes = vec![];
            part.file
                .reader(0..part.size)
                .read_to_end(&mut bytes)
                .map_err(|e| Error::from(e).context(&part.name))?;
            let read = crate::config::Read {
                sheet: Some(self.write.sheet.clone()),
                header: self.write.header,
                columns: None,
                skip_rows: 0,
                formulas: crate::config::Formulas::Cached,
                error_cells: crate::config::ErrorCells::Reject,
            };
            let sheet =
                crate::source::parse(&bytes, &format!("part{}", self.write.format.ending()), &read)
                    .map_err(|e| e.context(&part.name))?;
            match &names {
                None => names = Some(sheet.names.clone()),
                Some(names) if *names != sheet.names => {
                    return Err(Error::fatal("the parts of a load have different columns"));
                }
                _ => {}
            }
            for row in sheet.rows {
                rows.push(row.cells.iter().map(from_cell).collect::<Result<Vec<_>>>()?);
            }
        }
        let names = names.unwrap_or_default();
        let bytes = workbook(&self.write, &names, &rows)?;
        write_out(whole, &bytes)
    }
}

/// A cell read back from a part, written again as it was. Dates and times keep what they
/// mean, so nothing is lost by going through text.
fn from_cell(cell: &cell::Cell) -> Result<OutCell> {
    Ok(match cell {
        cell::Cell::Empty => OutCell::Empty,
        cell::Cell::Bool(v) => OutCell::Bool(*v),
        cell::Cell::Int(v) => OutCell::Number(*v as f64),
        cell::Cell::Number(v) => OutCell::Number(*v),
        cell::Cell::Text(v) => OutCell::Text(v.clone()),
        cell::Cell::Moment(m) => OutCell::Styled(match m.kind {
            cell::Kind::Date => Styled::Date(m.micros.div_euclid(DAY)),
            cell::Kind::Time | cell::Kind::Duration => Styled::Time(m.micros),
            cell::Kind::Timestamp => Styled::Timestamp(m.micros),
        }),
        cell::Cell::Error(_) | cell::Cell::Bad(_) => {
            return Err(Error::fatal("a part of the load cannot be read back"));
        }
    })
}

pub struct Body {
    write: Settings,
    fields: Vec<Field>,
    columns: Vec<Target>,
    out: Mutex<Option<Out>>,
    rows: Mutex<Vec<Vec<OutCell>>>,
    size: Mutex<u64>,
    ended: Mutex<Option<u64>>,
}

impl sink::Body for Body {
    type Lane = Lane;

    fn lane(self: &Arc<Self>) -> Result<Lane> {
        Ok(Lane { body: self.clone() })
    }

    fn end(&self, _complete: bool) -> Result<u64> {
        if let Some(size) = *self.ended.lock().unwrap() {
            return Ok(size);
        }
        let names: Vec<String> = self.fields.iter().map(|f| f.name.clone()).collect();
        let rows = self.rows.lock().unwrap();
        let bytes = workbook(&self.write, &names, &rows)?;
        let size = bytes.len() as u64;
        let out = self.out.lock().unwrap().take();
        if let Some(out) = out {
            write_out(out, &bytes)?;
        }
        *self.ended.lock().unwrap() = Some(size);
        Ok(size)
    }

    fn size(&self) -> u64 {
        // About what the workbook will be: the cells, compressed. It only decides when a new
        // file begins, so about right is right.
        2_048 + *self.size.lock().unwrap() / 3
    }
}

pub struct Lane {
    body: Arc<Body>,
}

impl sink::Lane for Lane {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let body = &self.body;
        let columns: Vec<Cells> = body.columns.iter().map(|t| Cells::of(t, batch)).collect();
        let mut mine = Vec::with_capacity(batch.num_rows());
        let mut bytes = 0u64;
        for row in 0..batch.num_rows() {
            let mut cells = Vec::with_capacity(columns.len());
            for (i, column) in columns.iter().enumerate() {
                let field = &body.fields[i];
                let cell = if column.is_null(row) {
                    OutCell::Empty
                } else {
                    convert(column, row, field, body.write.format)?
                };
                bytes += cell.bytes();
                cells.push(cell);
            }
            mine.push(cells);
        }
        let mut rows = body.rows.lock().unwrap();
        if rows.len() as u64 + mine.len() as u64 > body.write.max_rows() {
            return Err(bad(format!(
                "more than {} rows, which one sheet cannot hold; set path to a folder, where \
                 the load is divided over several workbooks",
                body.write.max_rows()
            )));
        }
        rows.extend(mine);
        *body.size.lock().unwrap() += bytes;
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

fn write_out(mut out: Out, bytes: &[u8]) -> Result<()> {
    out.write_all(bytes).map_err(Error::from)
}

/// One value as a cell, exactly or as the text that reads back to it.
fn convert(cells: &Cells, row: usize, field: &Field, format: Book) -> Result<OutCell> {
    let text = |v: String| -> Result<OutCell> {
        if v.chars().count() > MAX_TEXT {
            return Err(bad(format!(
                "column {:?}: a value longer than 32,767 characters, which a cell cannot \
                 hold; load it to another format, or shorten it first",
                field.name
            )));
        }
        // OpenDocument is XML, which cannot hold control characters but tab and the line
        // endings. Excel spells them `_x0001_` and reads them back; OpenDocument has no such
        // spelling, so the value is refused rather than changed.
        if format == Book::Ods && v.chars().any(crate::ods::unholdable) {
            return Err(bad(format!(
                "column {:?}: a value with control characters, which an OpenDocument cell \
                 cannot hold; write xlsx instead, or take them out first",
                field.name
            )));
        }
        Ok(OutCell::Text(v))
    };
    let shown = |cells: &Cells| -> Result<String> {
        let mut out = vec![];
        cells.show(row, b'T', &mut out)?;
        Ok(String::from_utf8(out).unwrap_or_default())
    };
    Ok(match cells {
        Cells::Missing => OutCell::Empty,
        Cells::Bool(a) => OutCell::Bool(a.value(row)),
        Cells::Int16(a) => OutCell::Number(f64::from(a.value(row))),
        Cells::Int32(a) => OutCell::Number(f64::from(a.value(row))),
        Cells::Int64(a) => {
            let v = a.value(row);
            if v.unsigned_abs() <= 1 << 53 {
                OutCell::Number(v as f64)
            } else {
                text(v.to_string())?
            }
        }
        Cells::Float32(a) => float(f64::from(a.value(row)), &text)?,
        Cells::Widened(a) => float(f64::from(a.value(row)), &text)?,
        Cells::Float64(a) => float(a.value(row), &text)?,
        Cells::Decimal(a, scale) => {
            let (value, scale) = (a.value(row), *scale);
            let mut out = vec![];
            cells.show(row, b'T', &mut out)?;
            let shown = String::from_utf8(out).unwrap_or_default();
            // A number if the double it becomes reads back to the same decimal.
            let number = shown.parse::<f64>().ok().filter(|v| {
                v.is_finite() && decimal(cell::shown_number(*v).as_bytes(), 38, scale) == Ok(value)
            });
            match number {
                Some(v) if (0..=30).contains(&scale) => {
                    OutCell::Styled(Styled::Places(v, scale as u8))
                }
                Some(v) => OutCell::Number(v),
                None => text(shown)?,
            }
        }
        Cells::Text(a) => {
            let v = a.value(row);
            match &field.ty {
                // Written as a number only if it is already the plain form of one, so that
                // reading it back gives the same text. Otherwise it stays text.
                T::NumericText => match v.parse::<f64>() {
                    Ok(n)
                        if n.is_finite()
                            && Number::parse(cell::shown_number(n).as_bytes())
                                .map(|p| p.plain())
                                .as_deref()
                                == Some(v) =>
                    {
                        OutCell::Number(n)
                    }
                    _ => text(v.into())?,
                },
                _ => text(v.into())?,
            }
        }
        Cells::Binary(_) | Cells::Uuid(_) => text(shown(cells)?)?,
        Cells::Date(a) => {
            let days = i64::from(a.value(row));
            // Excel holds serials from 1900; OpenDocument holds the ISO date itself, from
            // year 0000 to 9999. Outside what the format holds, the text reads back to it.
            let held = match format {
                Book::Xlsx => cell::date_serial(days).is_some(),
                Book::Ods => crate::ods::holds_date(days),
            };
            if held {
                OutCell::Styled(Styled::Date(days))
            } else {
                text(shown(cells)?)?
            }
        }
        Cells::Time(a) => {
            let v = a.value(row);
            if !(0..=DAY).contains(&v) {
                return Err(bad("a time of day is not between 00:00 and 24:00"));
            }
            OutCell::Styled(Styled::Time(v))
        }
        Cells::Timestamp(a, _) => {
            let micros = a.value(row);
            // A serial cannot always hold the microsecond; an ISO date and time always can,
            // within the years OpenDocument holds.
            let held = match format {
                Book::Xlsx => cell::timestamp_serial(micros).is_some(),
                Book::Ods => crate::ods::holds_date(micros.div_euclid(DAY)),
            };
            if held {
                OutCell::Styled(Styled::Timestamp(micros))
            } else {
                text(shown(cells)?)?
            }
        }
    })
}

fn float(v: f64, text: &impl Fn(String) -> Result<OutCell>) -> Result<OutCell> {
    if v.is_nan() {
        text("NaN".into())
    } else if v.is_infinite() {
        text(if v > 0.0 { "Infinity".into() } else { "-Infinity".into() })
    } else {
        Ok(OutCell::Number(v))
    }
}

/// The workbook itself: a zip of the parts Excel and LibreOffice need.
fn workbook(write: &Settings, names: &[String], rows: &[Vec<OutCell>]) -> Result<Vec<u8>> {
    if names.len() > MAX_COLUMNS {
        return Err(bad(format!("{} columns, more than a sheet holds", names.len())));
    }
    if rows.len() as u64 > write.max_rows() {
        return Err(bad(format!(
            "more than {} rows, which one sheet cannot hold; set path to a folder, where the \
             load is divided over several workbooks",
            write.max_rows()
        )));
    }
    for name in names {
        if name.chars().count() > MAX_TEXT {
            return Err(bad(
                "a column name longer than 32,767 characters, which a cell cannot hold",
            ));
        }
        if write.format == Book::Ods && name.chars().any(crate::ods::unholdable) {
            return Err(bad(
                "a column name with control characters, which an OpenDocument cell cannot \
                 hold; write xlsx instead",
            ));
        }
    }
    if write.format == Book::Ods {
        return crate::ods::workbook(write, names, rows);
    }
    let sheet = sheet_xml(write, names, rows)?;
    let styles = styles_xml(rows);
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    let mut part = |name: &str, content: &str| -> Result<()> {
        zip.start_file(name, options).map_err(zip_failed)?;
        zip.write_all(content.as_bytes()).map_err(Error::from)?;
        Ok(())
    };
    part("[Content_Types].xml", CONTENT_TYPES)?;
    part("_rels/.rels", RELS)?;
    part("xl/workbook.xml", &workbook_xml(&write.sheet))?;
    part("xl/_rels/workbook.xml.rels", WORKBOOK_RELS)?;
    part("xl/styles.xml", &styles)?;
    part("xl/worksheets/sheet1.xml", &sheet)?;
    Ok(zip.finish().map_err(zip_failed)?.into_inner())
}

pub fn zip_failed(e: zip::result::ZipError) -> Error {
    Error::fatal(format!("writing the workbook: {e}"))
}

const CONTENT_TYPES: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/></Types>"#;

const RELS: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#;

const WORKBOOK_RELS: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>"#;

fn workbook_xml(sheet: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="{}" sheetId="1" r:id="rId1"/></sheets></workbook>"#,
        escape(sheet)
    )
}

/// The number formats used, in the order their style indexes count.
fn styles_used(rows: &[Vec<OutCell>]) -> Vec<Style> {
    let mut used = vec![];
    for row in rows {
        for cell in row {
            if let OutCell::Styled(styled) = cell {
                let style = styled.style();
                if !used.contains(&style) {
                    used.push(style);
                }
            }
        }
    }
    used
}

fn format_code(style: Style) -> String {
    match style {
        Style::Date => "yyyy-mm-dd".into(),
        Style::Time => "hh:mm:ss.000000".into(),
        Style::Timestamp => "yyyy-mm-dd hh:mm:ss.000000".into(),
        Style::Places(0) => "0".into(),
        Style::Places(places) => format!("0.{}", "0".repeat(usize::from(places))),
    }
}

fn styles_xml(rows: &[Vec<OutCell>]) -> String {
    let used = styles_used(rows);
    let mut formats = String::new();
    let mut cell_formats = String::from(r#"<xf numFmtId="0" fontId="0" fillId="0" borderId="0"/>"#);
    for (i, style) in used.iter().enumerate() {
        let id = 164 + i;
        formats +=
            &format!(r#"<numFmt numFmtId="{id}" formatCode="{}"/>"#, escape(&format_code(*style)));
        cell_formats += &format!(
            r#"<xf numFmtId="{id}" fontId="0" fillId="0" borderId="0" applyNumberFormat="1"/>"#
        );
    }
    format!(
        r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><numFmts count="{}">{formats}</numFmts><fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts><fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills><borders count="1"><border/></borders><cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="{}">{cell_formats}</cellXfs></styleSheet>"#,
        used.len(),
        used.len() + 1
    )
}

fn sheet_xml(write: &Settings, names: &[String], rows: &[Vec<OutCell>]) -> Result<String> {
    let used = styles_used(rows);
    let style_index = |style: Style| used.iter().position(|s| *s == style).map_or(0, |i| i + 1);
    let height = rows.len() + usize::from(write.header);
    let width = names.len().max(1);
    let mut out = String::with_capacity(1024 + rows.len() * names.len().max(1) * 24);
    out += r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#;
    out += r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">"#;
    if height > 0 {
        out += &format!(r#"<dimension ref="A1:{}{height}"/>"#, column_name(width - 1));
    }
    if write.header && !rows.is_empty() {
        out += r#"<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/><selection pane="bottomLeft" activeCell="A2" sqref="A2"/></sheetView></sheetViews>"#;
    }
    out += "<sheetData>";
    let mut number = 0usize;
    if write.header {
        number += 1;
        out += &format!(r#"<row r="{number}">"#);
        for (i, name) in names.iter().enumerate() {
            out += &text_cell(&format!("{}{number}", column_name(i)), name);
        }
        out += "</row>";
    }
    for row in rows {
        number += 1;
        out += &format!(r#"<row r="{number}">"#);
        for (i, cell) in row.iter().enumerate() {
            let at = format!("{}{number}", column_name(i));
            match cell {
                OutCell::Empty => {}
                OutCell::Bool(v) => {
                    out += &format!(r#"<c r="{at}" t="b"><v>{}</v></c>"#, u8::from(*v));
                }
                OutCell::Number(v) => {
                    out += &format!(r#"<c r="{at}"><v>{}</v></c>"#, number_text(*v));
                }
                OutCell::Styled(styled) => {
                    let serial = styled
                        .serial()
                        .ok_or_else(|| Error::fatal("a date or timestamp Excel cannot hold"))?;
                    out += &format!(
                        r#"<c r="{at}" s="{}"><v>{}</v></c>"#,
                        style_index(styled.style()),
                        number_text(serial)
                    );
                }
                OutCell::Text(v) => out += &text_cell(&at, v),
            }
        }
        out += "</row>";
    }
    out += "</sheetData></worksheet>";
    Ok(out)
}

/// A text cell, inline so that empty text is a cell and not nothing.
fn text_cell(at: &str, value: &str) -> String {
    format!(
        r#"<c r="{at}" t="inlineStr"><is><t xml:space="preserve">{}</t></is></c>"#,
        escape(value)
    )
}

/// A double in full, so that it reads back to the same one.
pub fn number_text(v: f64) -> String {
    if v == 0.0 {
        return if v.is_sign_negative() { "-0".into() } else { "0".into() };
    }
    format!("{v:.17e}")
}

/// `A`, `B`, ..., `Z`, `AA`, as a sheet names its columns.
fn column_name(mut index: usize) -> String {
    let mut name = vec![];
    loop {
        name.push(b'A' + (index % 26) as u8);
        if index < 26 {
            break;
        }
        index = index / 26 - 1;
    }
    name.reverse();
    String::from_utf8(name).unwrap_or_default()
}

/// XML text, with the characters XML cannot hold written as Excel writes them: `_x0000_` and
/// the like, and a literal `_x0000_` in the text protected as `_x005F_x0000_`.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix("_x") {
            let hex = after.get(..4);
            if hex.is_some_and(|h| h.bytes().all(|b| b.is_ascii_hexdigit()))
                && after[4..].starts_with('_')
            {
                out += "_x005F_x";
                rest = &rest[2..];
                continue;
            }
        }
        let c = rest.chars().next().unwrap();
        rest = &rest[c.len_utf8()..];
        match c {
            '&' => out += "&amp;",
            '<' => out += "&lt;",
            '>' => out += "&gt;",
            '"' => out += "&quot;",
            '\'' => out += "&apos;",
            '\t' | '\n' => out.push(c),
            '\r' => out += "&#13;",
            c if (c as u32) < 0x20 || matches!(c as u32, 0xFFFE | 0xFFFF) => {
                out += &format!("_x{:04X}_", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}
