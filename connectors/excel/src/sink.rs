//! Writing: one sheet in each workbook, with the values as the format holds them.
//!
//! The workbook is written here rather than by a library, because the libraries drop empty
//! text cells, and empty text is not null. Rows are compressed into the zip as they come, so
//! memory is the size of the file, and not of the rows.
//!
//! A value a cell cannot hold exactly is written as the text that reads back to it, as in CSV:
//! a bigint too large for a double, a decimal whose digits a double would change, NaN, binary
//! as `\x` hex, a UUID, JSON. Excel holds dates and times as serial numbers, so a date before
//! 1900 and a timestamp whose microsecond a serial cannot hold are text in `.xlsx`, while
//! OpenDocument holds ISO dates and times, so they are date and time cells in `.ods`. A cell
//! holds at most 32,767 characters, so a longer value is refused rather than cut.

use crate::cell;
use crate::config::{Book, Write as Settings, MAX_COLUMNS, MAX_TEXT, SINK_ENDINGS};
use crate::ods;
use crate::xlsx::TABLE;
use elver_files::input::bad;
use elver_files::out::Out;
use elver_files::settings::Compress;
use elver_files::sink::{self, Input, Part};
use elver_files::value::{decimal, Number, DAY};
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType as T, Field};
use elver_sdk::{Error, Result};
use std::borrow::Cow;
use std::io::{BufRead, BufReader, Cursor, Read as _, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

/// The file is a sixth larger than with the usual level of 6, and written in under half the time.
const LEVEL: i64 = 3;

#[derive(Debug, Clone)]
pub struct Format {
    pub write: Settings,
}

/// One value, as a cell holds it.
#[derive(Debug, Clone, PartialEq)]
pub enum Value<'a> {
    Empty,
    Bool(bool),
    Int(i64),
    /// With the decimal places its type asks to show.
    Number(f64, Option<u8>),
    /// Days since 1970-01-01.
    Date(i64),
    /// Microseconds since midnight, up to a whole day.
    Time(i64),
    /// Microseconds since 1970-01-01, without a zone.
    Timestamp(i64),
    /// The same as Excel holds it, already written out.
    Serial(String),
    Text(Cow<'a, str>),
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
        let width = part.fields.len();
        if width > MAX_COLUMNS {
            return Err(bad(format!(
                "{width} columns, more than the {MAX_COLUMNS} a sheet holds; load fewer columns, \
                 or split the stream"
            )));
        }
        let mut sheet = Sheet::new(&self.write, width)?;
        if self.write.header && part.first {
            let names = part.fields.iter().map(|f| {
                let what = format!("the name of column {:?}", f.name);
                text(Cow::Borrowed(f.name.as_str()), &what, self.write.format)
            });
            sheet.row(&names.collect::<Result<Vec<_>>>()?);
            sheet.header = true;
        }
        Ok(Body {
            write: self.write.clone(),
            fields: part.fields,
            columns: part.columns,
            size: sheet.written.clone(),
            sheet: Mutex::new(Some((sheet, out))),
            ended: Mutex::new(None),
        })
    }

    /// Takes the rows of each part's sheet into one. The parts are workbooks this connector
    /// wrote, so their rows are known to the letter.
    fn join(&self, parts: &[Input], whole: Out) -> Result<()> {
        let mut sheet = Sheet::new(&self.write, 0)?;
        for (i, part) in parts.iter().enumerate() {
            let mut bytes = vec![];
            part.file
                .reader(0..part.size)
                .read_to_end(&mut bytes)
                .map_err(|e| Error::from(e).context(&part.name))?;
            let header = self.write.header && i == 0;
            sheet.take(&bytes, header).map_err(|e| e.context(&part.name))?;
        }
        write_out(whole, &sheet.finish()?)
    }
}

fn zip_failed(e: zip::result::ZipError) -> Error {
    Error::fatal(format!("writing the workbook: {e}"))
}

fn deflated() -> SimpleFileOptions {
    SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .compression_level(Some(LEVEL))
}

/// A workbook while its sheet is written.
struct Sheet {
    zip: ZipWriter<Cursor<Vec<u8>>>,
    /// About how large the file is so far.
    written: Arc<AtomicU64>,
    write: Settings,
    /// Rows not yet in the zip.
    buffer: Vec<u8>,
    width: usize,
    columns: Vec<String>,
    rows: u64,
    header: bool,
    /// What a reader could not see without being told: blank rows and columns at the edges.
    first_blank: bool,
    last_blank: bool,
    left_used: bool,
    right_used: bool,
}

impl Sheet {
    fn new(write: &Settings, width: usize) -> Result<Self> {
        let written = Arc::new(AtomicU64::new(2048));
        let mut zip = ZipWriter::new(Cursor::new(vec![]));
        let prologue = match write.format {
            Book::Xlsx => {
                zip.start_file("xl/worksheets/sheet1.xml", deflated().large_file(true))
                    .map_err(zip_failed)?;
                let mut out = String::from(XML);
                out += r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">"#;
                if write.header {
                    out += r#"<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/><selection pane="bottomLeft" activeCell="A2" sqref="A2"/></sheetView></sheetViews>"#;
                }
                out + "<sheetData>"
            }
            Book::Ods => {
                // The type comes first and uncompressed, so the file is told by its first bytes.
                let stored =
                    SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
                zip.start_file("mimetype", stored).map_err(zip_failed)?;
                zip.write_all(ods::MIMETYPE.as_bytes())?;
                zip.start_file("content.xml", deflated().large_file(true)).map_err(zip_failed)?;
                ods::prologue(&write.sheet)
            }
        };
        let mut sheet = Self {
            zip,
            written,
            write: write.clone(),
            buffer: prologue.into_bytes(),
            width: 0,
            columns: vec![],
            rows: 0,
            header: false,
            first_blank: false,
            last_blank: false,
            left_used: false,
            right_used: false,
        };
        sheet.widen(width);
        Ok(sheet)
    }

    fn widen(&mut self, width: usize) {
        if width <= self.width {
            return;
        }
        if self.width == 0 && self.write.format == Book::Xlsx {
            // For joining, as a row does not say how many of its cells are blank.
            _ = write!(self.buffer, "<!--columns:{width}-->");
        }
        self.width = width;
        self.columns.extend((self.columns.len()..width).map(column_name));
    }

    /// Appends one row to the buffer.
    fn row(&mut self, values: &[Value<'_>]) {
        self.rows += 1;
        let used = |v: Option<&Value>| v.is_some_and(|v| *v != Value::Empty);
        let blank = !values.iter().any(|v| used(Some(v)));
        self.note(blank, used(values.first()), used(values.last()));
        let out = &mut self.buffer;
        let before = out.len();
        match self.write.format {
            Book::Xlsx => {
                let number = self.rows;
                _ = write!(out, r#"<row r="{number}">"#);
                for (value, column) in values.iter().zip(&self.columns) {
                    xlsx_cell(out, column, number, value);
                }
                out.extend_from_slice(b"</row>");
            }
            Book::Ods => {
                out.extend_from_slice(b"<table:table-row>");
                for value in values {
                    ods::write_cell(out, value);
                }
                out.extend_from_slice(b"</table:table-row>");
            }
        }
        // Compressed, the rows are about a sixth.
        self.written.fetch_add((out.len() - before) as u64 / 6, Ordering::Relaxed);
    }

    /// What a row has at its edges, counted in `rows` already.
    fn note(&mut self, blank: bool, left: bool, right: bool) {
        if self.rows == 1 {
            self.first_blank = blank;
        }
        self.last_blank = blank;
        self.left_used |= left;
        self.right_used |= right;
    }

    fn flush(&mut self, at_least: usize) -> Result<()> {
        if self.buffer.len() >= at_least {
            self.zip.write_all(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }

    /// The rows of a part, which has this one's format.
    fn take(&mut self, part: &[u8], header: bool) -> Result<()> {
        let broken = || Error::fatal("a part of the load cannot be read back");
        let mut archive = ZipArchive::new(Cursor::new(part)).map_err(|_| broken())?;
        let name = match self.write.format {
            Book::Xlsx => "xl/worksheets/sheet1.xml",
            Book::Ods => "content.xml",
        };
        let entry = archive.by_name(name).map_err(|_| broken())?;
        let mut entry = BufReader::with_capacity(64 << 10, entry);
        // Each piece is a tag, without its `<`, and the text after it.
        let mut piece = vec![];
        let mut inside = false;
        let (mut cells, mut blank, mut left, mut right) = (0, true, false, false);
        let mut header = header;
        loop {
            piece.clear();
            if entry.read_until(b'<', &mut piece)? == 0 {
                return Ok(());
            }
            if piece.last() == Some(&b'<') {
                piece.pop();
            }
            let row_begins = match self.write.format {
                Book::Xlsx => {
                    if let Some(width) = piece.strip_prefix(b"!--columns:") {
                        let width = std::str::from_utf8(width).ok();
                        let width = width.and_then(|w| w.strip_suffix("-->")?.parse().ok());
                        self.widen(width.ok_or_else(broken)?);
                    }
                    if piece.starts_with(b"/sheetData>") {
                        return Ok(());
                    }
                    piece.starts_with(b"row ")
                }
                Book::Ods => {
                    if piece.starts_with(b"/table:table>") {
                        return Ok(());
                    }
                    piece.starts_with(b"table:table-row>")
                }
            };
            inside |= row_begins;
            if !inside {
                continue;
            }
            if row_begins {
                self.rows += 1;
                if self.rows > MAX_ROWS_IN_SHEET {
                    return Err(too_many_rows(&self.write));
                }
                (cells, blank, left, right) = (0, true, false, false);
            }
            self.buffer.push(b'<');
            match self.write.format {
                Book::Xlsx if row_begins => {
                    _ = write!(self.buffer, r#"row r="{}">"#, self.rows);
                }
                Book::Xlsx if piece.starts_with(b"c r=\"") => {
                    let rest = &piece[5..];
                    let letters = rest.iter().take_while(|b| b.is_ascii_uppercase()).count();
                    let digits = rest[letters..].iter().take_while(|b| b.is_ascii_digit()).count();
                    let column = &rest[..letters];
                    blank = false;
                    left |= column == b"A";
                    right |= self.columns.last().is_some_and(|last| last.as_bytes() == column);
                    self.buffer.extend_from_slice(&piece[..5 + letters]);
                    _ = write!(self.buffer, "{}", self.rows);
                    self.buffer.extend_from_slice(&rest[letters + digits..]);
                }
                Book::Ods if piece.starts_with(b"table:table-cell") => {
                    let empty = piece.starts_with(b"table:table-cell/>");
                    blank &= empty;
                    if cells == 0 {
                        left = !empty;
                    }
                    right = !empty;
                    cells += 1;
                    self.buffer.extend_from_slice(&piece);
                }
                _ => self.buffer.extend_from_slice(&piece),
            }
            let row_ends = match self.write.format {
                Book::Xlsx => piece.starts_with(b"/row>"),
                Book::Ods => piece.starts_with(b"/table:table-row>"),
            };
            if row_ends {
                if self.write.format == Book::Ods {
                    self.widen(cells);
                }
                if header {
                    (header, self.header) = (false, true);
                }
                self.note(blank, left, right);
                inside = false;
                self.flush(64 << 10)?;
            }
        }
    }

    /// The area of the table, if a reader has to be told.
    fn area(&self) -> Option<(u64, &str)> {
        let data = self.rows - u64::from(self.header);
        let needed = data > 0
            && (self.last_blank
                || !self.header && (self.first_blank || !self.left_used || !self.right_used));
        let last = self.columns.last()?;
        needed.then_some((self.rows, last.as_str()))
    }

    fn finish(mut self) -> Result<Vec<u8>> {
        let end = match self.write.format {
            Book::Xlsx => "</sheetData></worksheet>".into(),
            Book::Ods => ods::epilogue(&self.write.sheet, self.area()),
        };
        self.buffer.extend_from_slice(end.as_bytes());
        self.flush(0)?;
        let parts = match self.write.format {
            Book::Xlsx => vec![
                ("xl/workbook.xml", workbook_xml(&self.write.sheet, self.area())),
                ("xl/styles.xml", styles_xml()),
                ("[Content_Types].xml", CONTENT_TYPES.into()),
                ("_rels/.rels", RELS.into()),
                ("xl/_rels/workbook.xml.rels", WORKBOOK_RELS.into()),
            ],
            Book::Ods => vec![("META-INF/manifest.xml", ods::MANIFEST.into())],
        };
        for (name, content) in parts {
            self.zip.start_file(name, deflated()).map_err(zip_failed)?;
            self.zip.write_all(content.as_bytes())?;
        }
        Ok(self.zip.finish().map_err(zip_failed)?.into_inner())
    }
}

const MAX_ROWS_IN_SHEET: u64 = crate::config::MAX_ROWS;

fn too_many_rows(write: &Settings) -> Error {
    bad(format!(
        "more than {} rows, which one sheet cannot hold; set path to a folder, where the load is \
         divided over several workbooks",
        write.max_rows()
    ))
}

pub struct Body {
    write: Settings,
    fields: Vec<Field>,
    columns: Vec<Target>,
    size: Arc<AtomicU64>,
    /// Until the end.
    sheet: Mutex<Option<(Sheet, Out)>>,
    ended: Mutex<Option<u64>>,
}

impl sink::Body for Body {
    type Lane = Lane;

    fn lane(self: &Arc<Self>) -> Result<Lane> {
        Ok(Lane { body: self.clone() })
    }

    fn end(&self, _complete: bool) -> Result<u64> {
        let mut ended = self.ended.lock().unwrap();
        if let Some(size) = *ended {
            return Ok(size);
        }
        let taken = self.sheet.lock().unwrap().take();
        let (sheet, out) =
            taken.ok_or_else(|| Error::fatal("the workbook could not be written"))?;
        let bytes = sheet.finish()?;
        write_out(out, &bytes)?;
        *ended = Some(bytes.len() as u64);
        Ok(bytes.len() as u64)
    }

    /// About right: it only decides when a new file begins.
    fn size(&self) -> u64 {
        self.size.load(Ordering::Relaxed)
    }
}

pub struct Lane {
    body: Arc<Body>,
}

impl sink::Lane for Lane {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let body = &self.body;
        let columns: Vec<Cells> = body.columns.iter().map(|t| Cells::of(t, batch)).collect();
        let mut sheet = body.sheet.lock().unwrap();
        let (sheet, _) =
            sheet.as_mut().ok_or_else(|| Error::fatal("a complete file cannot be added to"))?;
        if sheet.rows - u64::from(sheet.header) + batch.num_rows() as u64 > body.write.max_rows() {
            return Err(too_many_rows(&body.write));
        }
        let mut values = Vec::with_capacity(columns.len());
        for row in 0..batch.num_rows() {
            values.clear();
            for (column, field) in columns.iter().zip(&body.fields) {
                values.push(if column.is_null(row) {
                    Value::Empty
                } else {
                    value(column, row, field, body.write.format)?
                });
            }
            sheet.row(&values);
            sheet.flush(64 << 10)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

fn write_out(mut out: Out, bytes: &[u8]) -> Result<()> {
    out.write_all(bytes).map_err(Error::from)
}

/// Text that fits in a cell.
fn text<'a>(v: Cow<'a, str>, what: &str, format: Book) -> Result<Value<'a>> {
    // As Excel counts them. No text has more of these than it has bytes.
    if v.len() > MAX_TEXT && v.encode_utf16().count() > MAX_TEXT {
        return Err(bad(format!(
            "{what}: longer than 32,767 characters, which a cell cannot hold; load it to \
             another format, or shorten it first"
        )));
    }
    // OpenDocument is XML, which cannot hold control characters but tab and the line endings.
    // Excel spells them `_x0001_`; OpenDocument has no such spelling.
    if format == Book::Ods && v.chars().any(ods::unholdable) {
        return Err(bad(format!(
            "{what}: has control characters, which an OpenDocument cell cannot hold; write xlsx \
             instead, or take them out first"
        )));
    }
    Ok(Value::Text(v))
}

/// One value, exactly or as the text that reads back to it.
fn value<'a>(cells: &Cells<'a>, row: usize, field: &Field, format: Book) -> Result<Value<'a>> {
    let what = || format!("column {:?}: a value", field.name);
    let keep = |v: Cow<'a, str>| {
        // The message is only made for what may not fit.
        if v.len() <= MAX_TEXT && format == Book::Xlsx {
            return Ok(Value::Text(v));
        }
        text(v, &what(), format)
    };
    let shown = || -> Result<Value<'a>> {
        let mut out = vec![];
        cells.show(row, b'T', &mut out)?;
        keep(String::from_utf8(out).unwrap_or_default().into())
    };
    let float = |v: f64| {
        Ok(if v.is_nan() {
            Value::Text("NaN".into())
        } else if v.is_infinite() {
            Value::Text(if v > 0.0 { "Infinity".into() } else { "-Infinity".into() })
        } else {
            Value::Number(v, None)
        })
    };
    Ok(match cells {
        Cells::Missing => Value::Empty,
        Cells::Bool(a) => Value::Bool(a.value(row)),
        Cells::Int16(a) => Value::Int(a.value(row).into()),
        Cells::Int32(a) => Value::Int(a.value(row).into()),
        Cells::Int64(a) => {
            let v = a.value(row);
            // Excel holds every number as a double.
            if v.unsigned_abs() <= 1 << 53 {
                Value::Int(v)
            } else {
                keep(v.to_string().into())?
            }
        }
        Cells::Float32(a) => return float(a.value(row).into()),
        Cells::Widened(a) => return float(a.value(row).into()),
        Cells::Float64(a) => return float(a.value(row)),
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
                Some(v) => Value::Number(v, u8::try_from(scale).ok().filter(|s| *s <= 30)),
                None => keep(shown.into())?,
            }
        }
        Cells::Text(a) => {
            let v = a.value(row);
            // A numeric is a number only if reading it back gives the same text.
            let number =
                (field.ty == T::NumericText).then(|| v.parse::<f64>().ok()).flatten().filter(|n| {
                    n.is_finite()
                        && Number::parse(cell::shown_number(*n).as_bytes())
                            .map(|p| p.plain())
                            .as_deref()
                            == Some(v)
                });
            match number {
                Some(n) => Value::Number(n, None),
                None => keep(v.into())?,
            }
        }
        Cells::Binary(_) | Cells::Uuid(_) => shown()?,
        Cells::Date(a) => {
            let days = i64::from(a.value(row));
            // Excel holds serials from 1900; OpenDocument ISO dates, from year 0000 to 9999.
            let held = match format {
                Book::Xlsx => cell::date_serial(days).is_some(),
                Book::Ods => ods::holds_date(days),
            };
            if held {
                Value::Date(days)
            } else {
                shown()?
            }
        }
        Cells::Time(a) => {
            let v = a.value(row);
            if !(0..=DAY).contains(&v) {
                return Err(bad("a time of day is not between 00:00 and 24:00"));
            }
            Value::Time(v)
        }
        Cells::Timestamp(a, _) => {
            let micros = a.value(row);
            match format {
                // A serial cannot always hold the microsecond.
                Book::Xlsx => match cell::timestamp_text(micros) {
                    Some(serial) => Value::Serial(serial),
                    None => shown()?,
                },
                Book::Ods if ods::holds_date(micros.div_euclid(DAY)) => Value::Timestamp(micros),
                Book::Ods => shown()?,
            }
        }
    })
}

/// The styles of `styles.xml`, by their number there.
const DATE: u8 = 1;
const TIME: u8 = 2;
const TIMESTAMP: u8 = 3;
/// 24:00 is a whole day, which only a format for durations shows as one.
const END_OF_DAY: u8 = 4;
const PLACES: u8 = 5;

fn number(out: &mut Vec<u8>, v: f64) {
    if v == 0.0 && v.is_sign_negative() {
        return out.extend_from_slice(b"-0");
    }
    let mut buffer = ryu::Buffer::new();
    let shown = buffer.format_finite(v);
    out.extend_from_slice(shown.strip_suffix(".0").unwrap_or(shown).as_bytes());
}

fn xlsx_cell(out: &mut Vec<u8>, column: &str, row: u64, value: &Value<'_>) {
    if *value == Value::Empty {
        return;
    }
    let mut digits = itoa::Buffer::new();
    out.extend_from_slice(b"<c r=\"");
    out.extend_from_slice(column.as_bytes());
    out.extend_from_slice(digits.format(row).as_bytes());
    out.push(b'"');
    let style = match value {
        Value::Number(_, Some(places)) => Some(PLACES + places),
        Value::Date(_) => Some(DATE),
        Value::Time(v) if *v == DAY => Some(END_OF_DAY),
        Value::Time(_) => Some(TIME),
        Value::Serial(_) => Some(TIMESTAMP),
        _ => None,
    };
    if let Some(style) = style {
        out.extend_from_slice(b" s=\"");
        out.extend_from_slice(digits.format(style).as_bytes());
        out.push(b'"');
    }
    match value {
        // Inline, so that empty text is a cell and not nothing.
        Value::Text(v) => {
            out.extend_from_slice(b" t=\"inlineStr\"><is><t xml:space=\"preserve\">");
            escape(v, out);
            out.extend_from_slice(b"</t></is></c>");
            return;
        }
        Value::Bool(v) => {
            out.extend_from_slice(b" t=\"b\"><v>");
            out.push(if *v { b'1' } else { b'0' });
        }
        _ => {
            out.extend_from_slice(b"><v>");
            match value {
                Value::Int(v) => out.extend_from_slice(digits.format(*v).as_bytes()),
                Value::Number(v, _) => number(out, *v),
                // `value` has checked that there is one.
                Value::Date(days) => number(out, cell::date_serial(*days).unwrap_or_default()),
                Value::Time(micros) => number(out, *micros as f64 / DAY as f64),
                Value::Serial(serial) => out.extend_from_slice(serial.as_bytes()),
                Value::Empty | Value::Bool(_) | Value::Timestamp(_) | Value::Text(_) => {}
            }
        }
    }
    out.extend_from_slice(b"</v></c>");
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
fn escape(text: &str, out: &mut Vec<u8>) {
    let bytes = text.as_bytes();
    let mut done = 0;
    for (i, b) in bytes.iter().enumerate() {
        let mut code = [0u8; 8];
        let (with, length): (&[u8], usize) = match b {
            b'&' => (b"&amp;", 1),
            b'<' => (b"&lt;", 1),
            b'>' => (b"&gt;", 1),
            b'"' => (b"&quot;", 1),
            b'\r' => (b"&#13;", 1),
            b'\t' | b'\n' => continue,
            0..0x20 => {
                _ = write!(&mut code[..], "_x{b:04X}_");
                (&code[..7], 1)
            }
            // U+FFFE and U+FFFF.
            0xEF if bytes.get(i + 1) == Some(&0xBF)
                && matches!(bytes.get(i + 2), Some(0xBE | 0xBF)) =>
            {
                (if bytes[i + 2] == 0xBE { b"_xFFFE_" } else { b"_xFFFF_" }, 3)
            }
            b'_' if looks_escaped(&bytes[i..]) => (b"_x005F_", 1),
            _ => continue,
        };
        out.extend_from_slice(&bytes[done..i]);
        out.extend_from_slice(with);
        done = i + length;
    }
    out.extend_from_slice(&bytes[done..]);
}

/// Whether this begins like `_x0041_`.
fn looks_escaped(bytes: &[u8]) -> bool {
    bytes.len() >= 7
        && bytes[1] == b'x'
        && bytes[2..6].iter().all(u8::is_ascii_hexdigit)
        && bytes[6] == b'_'
}

const XML: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#;

const CONTENT_TYPES: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/></Types>"#;

const RELS: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#;

const WORKBOOK_RELS: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>"#;

/// `area` is where the table is, if blank cells are at its edges.
fn workbook_xml(sheet: &str, area: Option<(u64, &str)>) -> String {
    let attribute = |text: &str| {
        let mut out = vec![];
        escape(text, &mut out);
        String::from_utf8(out).unwrap_or_default()
    };
    let names = area.map_or(String::new(), |(rows, last_column)| {
        let sheet = attribute(&sheet.replace('\'', "''"));
        format!(
            r#"<definedNames><definedName name="{TABLE}" hidden="1">'{sheet}'!$A$1:${last_column}${rows}</definedName></definedNames>"#
        )
    });
    format!(
        r#"{XML}<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="{}" sheetId="1" r:id="rId1"/></sheets>{names}</workbook>"#,
        attribute(sheet)
    )
}

fn styles_xml() -> String {
    let codes = [
        "yyyy-mm-dd".into(),
        "hh:mm:ss.000".into(),
        "yyyy-mm-dd hh:mm:ss.000".into(),
        "[hh]:mm:ss.000".into(),
        "0".into(),
    ]
    .into_iter()
    .chain((1..=30).map(|places| format!("0.{}", "0".repeat(places))));
    let mut formats = String::new();
    let mut styles = String::from(r#"<xf numFmtId="0" fontId="0" fillId="0" borderId="0"/>"#);
    let mut count = 0;
    for (id, code) in (164..).zip(codes) {
        formats += &format!(r#"<numFmt numFmtId="{id}" formatCode="{code}"/>"#);
        styles += &format!(
            r#"<xf numFmtId="{id}" fontId="0" fillId="0" borderId="0" applyNumberFormat="1"/>"#
        );
        count += 1;
    }
    format!(
        r#"{XML}<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><numFmts count="{count}">{formats}</numFmts><fonts count="1"><font><sz val="11"/><name val="Calibri"/></font></fonts><fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills><borders count="1"><border/></borders><cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="{}">{styles}</cellXfs></styleSheet>"#,
        count + 1
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_is_escaped() {
        let escaped = |text| {
            let mut out = vec![];
            escape(text, &mut out);
            String::from_utf8(out).unwrap()
        };
        assert_eq!(escaped("a<b>&\"c\"\t\n\r"), "a&lt;b&gt;&amp;&quot;c&quot;\t\n&#13;");
        assert_eq!(escaped("\u{1}é\u{fffe}\u{ffff}"), "_x0001_é_xFFFE__xFFFF_");
        assert_eq!(escaped("_x0041_ _x41_"), "_x005F_x0041_ _x41_");
        assert_eq!(column_name(0), "A");
        assert_eq!(column_name(MAX_COLUMNS - 1), "XFD");
    }
}
