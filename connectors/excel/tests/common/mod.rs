//! Excel as the tests read and write it, without any code of the connector: workbooks are
//! made with `rust_xlsxwriter` and read with `calamine`, as other programs make and read them.

// Each test program uses its own part of this.
#![allow(dead_code)]

use calamine::{Data, Reader, SheetType, SheetVisible, Xlsx};
use elver_sdk::protocol::{ColumnType as T, Error, Result, Role};
use elver_testkit::conformance::{Harness, Sandbox};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::{FileHarness, Format};
use elver_testkit::text;
use rust_xlsxwriter::{ExcelDateTime, Format as CellFormat, Formula, Workbook, Worksheet};
use std::collections::HashSet;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::process::Command;

const DAY: i64 = 86_400_000_000;
/// Days from 1970-01-01 to 1900-01-01.
const DAYS_1900: i64 = -25_567;

fn failed(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

fn date_serial(days: i64) -> Option<f64> {
    if !(DAYS_1900..=DAYS_1900 + 2_958_464).contains(&days) {
        return None;
    }
    Some((days - DAYS_1900 + 1 + i64::from(days >= DAYS_1900 + 59)) as f64)
}

fn write_text(sheet: &mut Worksheet, row: u32, col: u16, value: &str) -> Result<()> {
    if value.is_empty() {
        // The library drops an empty string cell; a formula that gives empty text is how
        // Excel itself holds one.
        sheet.set_formula_result_default("");
        sheet.write_formula(row, col, Formula::new("=\"\"")).map_err(failed)?;
    } else {
        sheet.write_string(row, col, value).map_err(failed)?;
    }
    Ok(())
}

fn write_cell(sheet: &mut Worksheet, row: u32, col: u16, ty: &T, cell: &Cell) -> Result<()> {
    match (ty, cell) {
        (_, Cell::Null) => Ok(()),
        (T::Bool, Cell::Bool(v)) => sheet.write_boolean(row, col, *v).map(|_| ()).map_err(failed),
        (T::Date, Cell::Int(v)) => match date_serial(*v) {
            Some(serial) => {
                let format = CellFormat::new().set_num_format("yyyy-mm-dd");
                sheet
                    .write_number_with_format(row, col, serial, &format)
                    .map(|_| ())
                    .map_err(failed)
            }
            None => write_text(sheet, row, col, &text::date(*v)),
        },
        (T::Time, Cell::Int(v)) => {
            // 24:00 is a whole day, which only a format for durations shows as one.
            let code = if *v == DAY { "[hh]:mm:ss" } else { "hh:mm:ss.000" };
            let format = CellFormat::new().set_num_format(code);
            sheet
                .write_number_with_format(row, col, *v as f64 / DAY as f64, &format)
                .map(|_| ())
                .map_err(failed)
        }
        (T::Timestamp { utc }, Cell::Int(v)) => {
            let days = v.div_euclid(DAY);
            let serial = date_serial(days)
                .map(|serial| serial + v.rem_euclid(DAY) as f64 / DAY as f64)
                .filter(|serial| {
                    // Only if the serial reads back to the same microsecond.
                    let back = (serial.fract() * DAY as f64).round() as i64;
                    back == v.rem_euclid(DAY)
                });
            match serial {
                Some(serial) => {
                    let format = CellFormat::new().set_num_format("yyyy-mm-dd hh:mm:ss.000");
                    sheet
                        .write_number_with_format(row, col, serial, &format)
                        .map(|_| ())
                        .map_err(failed)
                }
                None => write_text(sheet, row, col, &text::timestamp(*v, 'T', *utc)),
            }
        }
        (T::Decimal { scale, .. }, Cell::Decimal(v)) => {
            write_text(sheet, row, col, &text::decimal(v, *scale))
        }
        (T::Float32, Cell::Float(v)) => {
            float_cell(sheet, row, col, f64::from_bits(*v) as f32 as f64)
        }
        (T::Float64, Cell::Float(v)) => float_cell(sheet, row, col, f64::from_bits(*v)),
        (_, Cell::Int(v)) => {
            if v.unsigned_abs() <= 1 << 53 {
                sheet.write_number(row, col, *v as f64).map(|_| ()).map_err(failed)
            } else {
                write_text(sheet, row, col, &v.to_string())
            }
        }
        (T::Uuid, Cell::Bytes(b)) => write_text(sheet, row, col, &text::uuid(b)),
        (_, Cell::Bytes(b)) => write_text(sheet, row, col, &format!("\\x{}", text::hex(b))),
        (_, Cell::Text(v)) => write_text(sheet, row, col, v),
        other => Err(Error::fatal(format!("cannot write {other:?}"))),
    }
}

fn float_cell(sheet: &mut Worksheet, row: u32, col: u16, v: f64) -> Result<()> {
    if v.is_nan() {
        write_text(sheet, row, col, "NaN")
    } else if v.is_infinite() {
        write_text(sheet, row, col, if v > 0.0 { "Infinity" } else { "-Infinity" })
    } else {
        sheet.write_number(row, col, v).map(|_| ()).map_err(failed)
    }
}

/// A workbook with one sheet, a header row, and these rows.
pub fn workbook(table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
    let mut book = Workbook::new();
    let sheet = book.add_worksheet();
    sheet.set_name("Sheet1").map_err(failed)?;
    for (col, field) in table.schema.fields.iter().enumerate() {
        write_text(sheet, 0, col as u16, &field.name)?;
    }
    for (row, values) in rows.iter().enumerate() {
        for (col, (field, value)) in table.schema.fields.iter().zip(values).enumerate() {
            write_cell(sheet, row as u32 + 1, col as u16, &field.ty, value)?;
        }
    }
    book.save_to_buffer().map_err(failed)
}

/// The rows of one workbook file, as cells of `table`, read with calamine. Blank rows at the
/// end are in the name that Elver gives the area of its table, if there are any.
pub fn read_workbook(table: &TableDef, bytes: &[u8]) -> Result<(Vec<String>, Vec<Row>)> {
    let mut book: Xlsx<_> = Xlsx::new(Cursor::new(bytes.to_vec())).map_err(failed)?;
    let name = book
        .sheets_metadata()
        .iter()
        .find(|s| s.typ == SheetType::WorkSheet && s.visible == SheetVisible::Visible)
        .or_else(|| book.sheets_metadata().iter().find(|s| s.typ == SheetType::WorkSheet))
        .map(|s| s.name.clone())
        .ok_or_else(|| Error::fatal("no worksheet"))?;
    let area = book.defined_names().iter().find(|(n, _)| n == "_elver_table");
    let last_row = area.and_then(|(_, range)| range.rsplit_once('$')?.1.parse::<usize>().ok());
    let range = book.worksheet_range(&name).map_err(failed)?;
    let start_row = range.start().unwrap_or((0, 0)).0;
    let (mut height, width) = (range.height(), range.width());
    if let Some(last_row) = last_row {
        height = height.max(last_row.saturating_sub(start_row as usize));
    }
    if height == 0 {
        return Err(Error::fatal("no header"));
    }
    let cell = |row: usize, col: usize| range.get((row, col)).unwrap_or(&Data::Empty);
    let header: Vec<String> = (0..width)
        .map(|col| match cell(0, col) {
            Data::String(v) => v.clone(),
            other => format!("{other}"),
        })
        .collect();
    if let Some(name) = header.iter().find(|n| table.column(n).is_none()) {
        return Err(Error::fatal(format!("unexpected column {name:?}")));
    }
    let mut rows = vec![];
    for row in 1..height {
        let mut values = vec![];
        for field in &table.schema.fields {
            let at = header.iter().position(|n| *n == field.name);
            values.push(match at {
                Some(col) => read_cell(&field.ty, cell(row, col))?,
                None => Cell::Null,
            });
        }
        rows.push(values);
    }
    Ok((header, rows))
}

fn read_cell(ty: &T, data: &Data) -> Result<Cell> {
    let bad = || Error::fatal(format!("the file has a bad {ty:?}: {data:?}"));
    Ok(match data {
        Data::Empty => Cell::Null,
        Data::Bool(v) => Cell::Bool(*v),
        Data::Int(v) => match ty {
            T::Float32 | T::Float64 => Cell::float(*v as f64),
            T::Decimal { scale, .. } => {
                text::parse_decimal(&v.to_string(), *scale).ok_or_else(bad)?
            }
            T::NumericText | T::Text => Cell::text(v.to_string()),
            _ => Cell::Int(*v),
        },
        Data::Float(v) => match ty {
            T::Float32 => Cell::float((*v as f32).into()),
            T::Float64 => Cell::float(*v),
            T::Decimal { scale, .. } => text::parse_decimal(&shown(*v), *scale).ok_or_else(bad)?,
            T::NumericText | T::Text => Cell::text(shown(*v)),
            _ if v.fract() == 0.0 => Cell::Int(*v as i64),
            _ => return Err(bad()),
        },
        Data::String(v) => read_text(ty, v).ok_or_else(bad)?,
        Data::DateTime(v) => {
            let serial = v.as_f64();
            match ty {
                T::Date => Cell::Int(serial_days(serial)),
                T::Time if v.is_duration() => Cell::Int((serial * DAY as f64).round() as i64),
                T::Time => Cell::Int((serial.fract() * DAY as f64).round() as i64),
                T::Timestamp { .. } => {
                    let days = serial_days(serial);
                    Cell::Int(days * DAY + (serial.fract() * DAY as f64).round() as i64)
                }
                T::Text => Cell::text(format!("{serial}")),
                _ => return Err(bad()),
            }
        }
        other => return Err(Error::fatal(format!("the file has {other:?} in a {ty:?} column"))),
    })
}

fn serial_days(serial: f64) -> i64 {
    let whole = serial.floor() as i64;
    DAYS_1900 - 1 + whole - i64::from(whole >= 61)
}

fn shown(v: f64) -> String {
    if v == 0.0 {
        return if v.is_sign_negative() { "-0".into() } else { "0".into() };
    }
    if v.fract() == 0.0 && v.abs() < 1e16 {
        return format!("{}", v as i64);
    }
    v.to_string()
}

fn read_text(ty: &T, v: &str) -> Option<Cell> {
    Some(match ty {
        T::Bool => Cell::Bool(v.parse().ok()?),
        T::Int16 | T::Int32 | T::Int64 => Cell::Int(v.parse().ok()?),
        T::Float32 => Cell::float(v.parse::<f32>().ok()?.into()),
        T::Float64 => Cell::float(v.parse().ok()?),
        T::Decimal { scale, .. } => text::parse_decimal(v, *scale)?,
        T::Text | T::NumericText | T::Json => Cell::text(v),
        T::Binary => Cell::Bytes(text::unhex(v.strip_prefix("\\x")?)?),
        T::Uuid => Cell::Bytes(text::unhex(&v.replace('-', ""))?),
        T::Date => text::parse_date(v)?,
        T::Time => text::parse_time(v)?,
        T::Timestamp { utc } => text::parse_timestamp(v, 'T', *utc)?,
    })
}

/// Files with a header, as the connector writes them.
#[derive(Clone)]
pub struct Excel {
    pub file_rows: u64,
}

impl Format for Excel {
    fn extension(&self) -> &'static str {
        "xlsx"
    }
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
        workbook(table, rows)
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        let (mut rows, mut seen) = (vec![], HashSet::new());
        for path in files {
            let bytes = std::fs::read(path)?;
            let (header, mine) = read_workbook(table, &bytes)?;
            seen.extend(header);
            rows.extend(mine);
        }
        match table.schema.fields.iter().find(|f| !seen.contains(&f.name)) {
            Some(f) => Err(Error::fatal(format!("column {:?} is missing", f.name))),
            None => Ok(rows),
        }
    }
    fn corrupt(&self, table: &TableDef) -> Result<Vec<u8>> {
        let rows = vec![vec![Cell::text("twelve"), Cell::text("torn")]];
        workbook(table, &rows)
    }
    fn sink_settings(&self) -> serde_json::Value {
        serde_json::json!({ "max_file_rows": self.file_rows })
    }
    fn keeps_name(&self) -> bool {
        false
    }
    fn needs_types(&self) -> bool {
        true
    }
    fn changes_in_place(&self) -> bool {
        true
    }
}

/// A date as the library writes it, for tests that want a real Excel date cell.
pub fn date_cell(year: u16, month: u8, day: u8) -> ExcelDateTime {
    ExcelDateTime::from_ymd(year, month, day).expect("a date")
}

/// The file harness, and what a cell cannot hold: 32,767 characters at most, so text longer
/// than that, and binary whose `\x` hex would be longer, are refused rather than cut. Every
/// conformance run needs this, on disk and in object stores alike.
pub struct HarnessOf(pub FileHarness<Excel>);

impl Harness for HarnessOf {
    fn command(&self) -> Command {
        self.0.command()
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        self.0.sandbox(dir)
    }
    fn cannot_hold(&self, _role: Role, ty: &T, value: &Cell) -> Option<String> {
        let why = "a cell holds at most 32,767 characters";
        match (ty, value) {
            (_, Cell::Text(v)) if v.chars().count() > 32_767 => Some(why.into()),
            (T::Binary, Cell::Bytes(v)) if 2 + 2 * v.len() > 32_767 => Some(why.into()),
            _ => None,
        }
    }
}
