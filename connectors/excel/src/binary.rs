//! Reading the binary formats, `.xls` and `.xlsb`, with calamine.

use crate::cell::{self, Moment, Shown};
use crate::package::Package;
use crate::sheet::{bad_data, choose, password, Listed, Stored, Walk};
use calamine::{Data, DataRef, Reader, SheetType, SheetVisible, Xls, XlsOptions, Xlsb};
use elver_sdk::{Error, Result};
use std::collections::HashMap;
use std::io::Cursor;

/// The cells an `.xls` may have in all its sheets, blank ones included: all of them are read
/// into memory at once. A full sheet of this format has half as many.
const MAX_XLS_CELLS: usize = 32_000_000;

fn unreadable(e: impl std::fmt::Display) -> Error {
    let why = e.to_string();
    if why.to_ascii_lowercase().contains("password") {
        password()
    } else {
        bad_data(format!("not a readable Excel workbook: {why}"))
    }
}

fn chosen(sheets: &[calamine::Sheet], wanted: Option<&str>) -> Result<String> {
    let listed: Vec<Listed> = sheets
        .iter()
        .map(|s| Listed {
            name: s.name.clone(),
            visible: s.visible == SheetVisible::Visible,
            worksheet: s.typ == SheetType::WorkSheet,
        })
        .collect();
    Ok(sheets[choose(&listed, wanted)?].name.clone())
}

/// A cell of a range as the streaming reader would give it.
fn borrowed(data: &Data) -> DataRef<'_> {
    match data {
        Data::Empty => DataRef::Empty,
        Data::Bool(v) => DataRef::Bool(*v),
        Data::Int(v) => DataRef::Int(*v),
        Data::Float(v) => DataRef::Float(*v),
        Data::String(v) => DataRef::SharedString(v),
        Data::DateTime(v) => DataRef::DateTime(*v),
        Data::DateTimeIso(v) => DataRef::DateTimeIso(v.clone()),
        Data::DurationIso(v) => DataRef::DurationIso(v.clone()),
        Data::Error(v) => DataRef::Error(v.clone()),
    }
}

fn convert(data: &DataRef<'_>, is_1904: bool, walk: &mut Walk) -> Result<Stored> {
    let text = |walk: &mut Walk, text: &str| {
        let (start, end) = walk.row.keep(text)?;
        Ok::<_, Error>(Stored::Text(start, end))
    };
    let moment = |m: std::result::Result<Moment, _>| m.map_or_else(Stored::Bad, Stored::Moment);
    Ok(match data {
        DataRef::Empty => Stored::Empty,
        DataRef::Bool(v) => Stored::Bool(*v),
        DataRef::Int(v) => Stored::Int(*v),
        DataRef::Float(v) if v.is_finite() => Stored::Number(*v),
        DataRef::Float(_) => Stored::Bad("a number too large to hold"),
        DataRef::String(v) => text(walk, v)?,
        DataRef::SharedString(v) => text(walk, v)?,
        DataRef::DateTime(v) => {
            let shown = if v.is_duration() { Shown::Duration } else { Shown::DateTime };
            moment(cell::moment(v.as_f64(), is_1904, shown, cell::COMPUTED))
        }
        DataRef::DateTimeIso(v) => moment(cell::iso_moment(v)),
        DataRef::DurationIso(v) => moment(cell::iso_duration(v)),
        DataRef::Error(v) => walk.row.error(&v.to_string(), walk.config)?,
    })
}

pub fn xls(bytes: &[u8], walk: &mut Walk) -> Result<()> {
    let mut options = XlsOptions::default();
    options.max_cells = MAX_XLS_CELLS;
    let mut book = Xls::new_with_options(Cursor::new(bytes), options).map_err(unreadable)?;
    let name = chosen(book.sheets_metadata(), walk.config.sheet.as_deref())?;
    let is_1904 = book.has_1904_epoch();
    let range = book.worksheet_range(&name).map_err(unreadable)?;
    let formulas = if walk.formulas() {
        book.worksheet_formula(&name).map_err(unreadable)?
    } else {
        calamine::Range::empty()
    };
    let bounds = |r: Option<(u32, u32)>, other: Option<(u32, u32)>, last: bool| {
        r.into_iter().chain(other).reduce(|a, b| {
            if last {
                (a.0.max(b.0), a.1.max(b.1))
            } else {
                (a.0.min(b.0), a.1.min(b.1))
            }
        })
    };
    let Some(start) = bounds(range.start(), formulas.start(), false) else { return Ok(()) };
    let end = bounds(range.end(), formulas.end(), true).unwrap_or(start);
    for row in start.0..=end.0 {
        walk.row.clear();
        for column in start.1..=end.1 {
            let data = range.get_value((row, column));
            let error = matches!(data, Some(calamine::Data::Error(_)));
            let formula = formulas.get_value((row, column)).filter(|f| !f.is_empty() && !error);
            let cell = match (formula, data) {
                (Some(formula), _) => walk.row.formula(formula)?,
                (None, Some(data)) => convert(&borrowed(data), is_1904, walk)?,
                (None, None) => continue,
            };
            walk.row.push(column, cell)?;
        }
        walk.emit(row)?;
    }
    Ok(())
}

pub fn xlsb(bytes: &[u8], walk: &mut Walk) -> Result<()> {
    // The library keeps all that a workbook shares between its sheets.
    let mut package = Package::open(bytes, "Excel")?;
    let parts: Vec<String> = package.names().filter(|n| !n.contains("worksheets/")).collect();
    for part in parts {
        package.measure(&part)?;
    }
    let mut book = Xlsb::new(Cursor::new(bytes)).map_err(unreadable)?;
    let name = chosen(book.sheets_metadata(), walk.config.sheet.as_deref())?;
    let is_1904 = book.has_1904_epoch();
    let mut formulas = HashMap::new();
    if walk.formulas() {
        let mut cells = book.worksheet_cells_reader(&name).map_err(unreadable)?;
        while let Some(cell) = cells.next_formula().map_err(unreadable)? {
            if !cell.get_value().is_empty() {
                formulas.insert(cell.get_position(), cell.get_value().clone());
            }
        }
    }
    let mut cells = book.worksheet_cells_reader(&name).map_err(unreadable)?;
    let mut current = None;
    walk.row.clear();
    while let Some(cell) = cells.next_cell().map_err(unreadable)? {
        let (row, column) = cell.get_position();
        if current.is_some_and(|c| c != row) {
            walk.emit(current.unwrap_or(row))?;
            walk.row.clear();
        }
        current = Some(row);
        let error = matches!(cell.get_value(), DataRef::Error(_));
        let value = match formulas.get(&(row, column)).filter(|_| !error) {
            Some(formula) => walk.row.formula(formula)?,
            None => convert(cell.get_value(), is_1904, walk)?,
        };
        walk.row.push(column, value)?;
    }
    if let Some(row) = current {
        walk.emit(row)?;
    }
    Ok(())
}
