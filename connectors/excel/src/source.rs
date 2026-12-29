//! Reading: one sheet of each workbook, as a table.
//!
//! A workbook is a file like any other to `elver-files`: a folder of workbooks is a stream of
//! them, and the sheet setting says which sheet of each is the table. The whole sheet is parsed
//! into memory, twice: once to find the columns and guess their types, and once to read the
//! rows. A workbook must be read whole, so it is one piece however many lanes there are.

use crate::cell::{self, Cell, Guess};
use crate::config::{ErrorCells, Formulas, Read, SOURCE_ENDINGS};
use calamine::{Data, Ods, Reader, SheetType, SheetVisible, Xls, Xlsb, Xlsx};
use elver_files::cursor::Key;
use elver_files::input::{Head, Part};
use elver_files::settings::uncompressed;
use elver_files::source::{self, At, Format, Looked, Opened};
use elver_files::value::{Bad, Reader as ValueReader};
use elver_sdk::protocol::Field;
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::collections::HashMap;
use std::io::{Cursor, Read as _};
use std::ops::Range;

#[derive(Clone)]
pub struct Excel {
    pub config: Read,
}

/// One sheet, as rows of cells. The first row is the header, if there is one.
pub struct Sheet {
    pub names: Vec<String>,
    pub rows: Vec<Row>,
    /// The sheet had nothing in it at all.
    pub empty: bool,
}

pub struct Row {
    pub cells: Vec<Cell>,
    /// In the sheet, from 1.
    pub number: u64,
    /// Cells past the columns that hold something, when `columns` named fewer than there are.
    pub extra: bool,
    names: Vec<String>,
    raw: Vec<u8>,
}

impl Row {
    fn cell(&self, column: usize) -> &Cell {
        self.cells.get(column).unwrap_or(&Cell::Empty)
    }

    fn json(&self, columns: Option<&[(usize, &str)]>) -> Vec<u8> {
        let fields: Vec<(&str, serde_json::Value)> = match columns {
            Some(columns) => {
                columns.iter().map(|(i, name)| (*name, self.cell(*i).json())).collect()
            }
            None => self
                .names
                .iter()
                .enumerate()
                .map(|(i, name)| (name.as_str(), self.cell(i).json()))
                .collect(),
        };
        elver_sdk::reject::json_object(fields)
    }
}

impl source::Row for Row {
    fn wrong(&self, all: bool) -> Option<String> {
        (all && self.extra)
            .then(|| format!("cells past column {}, which columns does not name", self.names.len()))
    }

    fn place(&self, _part: &Part) -> Result<At> {
        Ok(At { unit: "row", first: self.number, last: self.number })
    }

    fn raw(&self) -> &[u8] {
        &self.raw
    }

    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        self.json(Some(columns))
    }

    fn read(
        &self,
        column: usize,
        reader: &ValueReader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        cell::read(self.cell(column), reader, scratch, out)
    }

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &ValueReader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        cell::key(self.cell(column), reader, scratch)
    }
}

impl Format for Excel {
    const NAME: &'static str = "Excel";
    const ENDINGS: &'static [&'static str] = &SOURCE_ENDINGS;
    const HEADER: bool = true;
    const RAW: &'static str = "json";
    type Guess = Guess;
    type Row<'a> = Row;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Guess>> {
        let sheet = self.sheet(&file.after(Head::default()), cancel)?;
        if sheet.empty && self.config.columns.is_none() {
            return Ok(Looked { head: Head::default(), columns: None, rows: 0, whole: true });
        }
        let mut guesses: Vec<Guess> = sheet.names.iter().map(|_| Guess::default()).collect();
        for row in sheet.rows.iter().take(usize::try_from(sample).unwrap_or(usize::MAX)) {
            if row.extra {
                continue;
            }
            for (guess, cell) in guesses.iter_mut().zip(&row.cells) {
                guess.add(cell);
            }
        }
        let columns = sheet.names.into_iter().zip(guesses).collect();
        Ok(Looked {
            head: Head::default(),
            columns: Some(columns),
            rows: sheet.rows.len() as u64,
            whole: true,
        })
    }

    fn split(
        &self,
        _file: &Opened,
        range: Range<u64>,
        _pieces: u64,
        _cancel: &Cancel,
    ) -> Result<Vec<Range<u64>>> {
        Ok(vec![range])
    }

    fn rows(
        &self,
        part: &Part,
        _width: usize,
        _columns: &[Field],
        cancel: &Cancel,
        mut each: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        let sheet = self.sheet(part, cancel)?;
        for row in &sheet.rows {
            cancel.check()?;
            each(row)?;
        }
        Ok(())
    }
}

impl Excel {
    fn sheet(&self, part: &Part, cancel: &Cancel) -> Result<Sheet> {
        cancel.check()?;
        let mut bytes = vec![];
        part.open()?.read_to_end(&mut bytes).map_err(|e| part.failed(e).context(&part.name))?;
        cancel.check()?;
        parse(&bytes, &part.name, &self.config).map_err(|e| e.context(&part.name))
    }
}

fn bad_data(why: String) -> Error {
    Error::new(ErrorClass::BadData, why)
}

fn schema(why: String) -> Error {
    Error::new(ErrorClass::Schema, why)
}

/// Which sheet to read, and whether it is there.
fn choose(sheets: &[calamine::Sheet], wanted: Option<&str>) -> Result<String> {
    let worksheets: Vec<&calamine::Sheet> =
        sheets.iter().filter(|s| s.typ == SheetType::WorkSheet).collect();
    let names =
        || worksheets.iter().map(|s| format!("{:?}", s.name)).collect::<Vec<_>>().join(", ");
    match wanted {
        Some(name) => match sheets.iter().find(|s| s.name == name) {
            Some(sheet) if sheet.typ == SheetType::WorkSheet => Ok(name.into()),
            Some(_) => Err(schema(format!(
                "sheet {name:?} is not a worksheet; the worksheets are {}",
                names()
            ))),
            None => {
                Err(schema(format!("there is no sheet {name:?}; the worksheets are {}", names())))
            }
        },
        None => worksheets
            .iter()
            .find(|s| s.visible == SheetVisible::Visible)
            .or_else(|| worksheets.first())
            .map(|s| s.name.clone())
            .ok_or_else(|| schema("the workbook has no worksheet".into())),
    }
}

/// A workbook of one kind, read the same way whatever it is.
trait Book: Reader<Cursor<Vec<u8>>> {
    /// The declared size of the sheet, which says where blank rows at the end are. Only the
    /// zip-based Excel formats declare it in a way that can be read before the cells.
    fn declared(&mut self, _name: &str) -> Option<(u32, u32)> {
        None
    }
}

impl Book for Xlsx<Cursor<Vec<u8>>> {
    fn declared(&mut self, name: &str) -> Option<(u32, u32)> {
        let reader = self.worksheet_cells_reader(name).ok()?;
        let dimensions = reader.dimensions();
        // A sheet with no dimension element says (0, 0) to (0, 0), which is not a size.
        (dimensions.end != (0, 0) || dimensions.start != (0, 0)).then_some(dimensions.end)
    }
}

impl Book for Xlsb<Cursor<Vec<u8>>> {}
impl Book for Xls<Cursor<Vec<u8>>> {}
impl Book for Ods<Cursor<Vec<u8>>> {}

pub fn parse(bytes: &[u8], file: &str, config: &Read) -> Result<Sheet> {
    let plain = uncompressed(file).to_ascii_lowercase();
    let bytes = bytes.to_vec();
    if plain.ends_with(".xlsx") || plain.ends_with(".xlsm") {
        read::<Xlsx<_>>(bytes, config, "Excel")
    } else if plain.ends_with(".xlsb") {
        read::<Xlsb<_>>(bytes, config, "Excel")
    } else if plain.ends_with(".xls") {
        read::<Xls<_>>(bytes, config, "Excel")
    } else if plain.ends_with(".ods") {
        read::<Ods<_>>(bytes, config, "OpenDocument")
    } else {
        // A file at a web address may have no ending, like a published sheet's export. What
        // it is can be told from what is in it.
        match sniff(&bytes) {
            Some("xlsx") => read::<Xlsx<_>>(bytes, config, "Excel"),
            Some("xlsb") => read::<Xlsb<_>>(bytes, config, "Excel"),
            Some("xls") => read::<Xls<_>>(bytes, config, "Excel"),
            Some("ods") => read::<Ods<_>>(bytes, config, "OpenDocument"),
            _ => Err(bad_data(format!(
                "not a spreadsheet file name: it must end in {}",
                SOURCE_ENDINGS.join(", ")
            ))),
        }
    }
}

fn read<B: Book>(bytes: Vec<u8>, config: &Read, what: &str) -> Result<Sheet>
where
    B::Error: std::fmt::Display,
{
    let failed = |e: B::Error| {
        let why = e.to_string();
        if why.to_ascii_lowercase().contains("password") {
            bad_data(
                "the workbook is password-protected; remove the password, or save it without \
                 one, and load that"
                    .into(),
            )
        } else {
            bad_data(format!("not a readable {what} workbook: {why}"))
        }
    };
    let mut book = B::new(Cursor::new(bytes)).map_err(failed)?;
    let name = choose(book.sheets_metadata(), config.sheet.as_deref())?;
    let declared = book.declared(&name);
    let range = book.worksheet_range(&name).map_err(failed)?;
    let formulas = book.worksheet_formula(&name).map_err(failed)?;
    sheet(range, formulas, declared, config)
}

fn sheet(
    range: calamine::Range<Data>,
    formulas: calamine::Range<String>,
    declared: Option<(u32, u32)>,
    config: &Read,
) -> Result<Sheet> {
    let (start_row, start_col) = range.start().unwrap_or((0, 0));
    let (mut height, mut width) = (range.height(), range.width());
    if let Some((end_row, end_col)) = declared {
        // Blank rows and columns at the end are only in the declared size. A stale size, left
        // by formatting that was cleared, would make a table of nulls, so it is refused rather
        // than loaded when it is far beyond the cells there are.
        let rows = (end_row as usize + 1).saturating_sub(start_row as usize);
        let cols = (end_col as usize + 1).saturating_sub(start_col as usize);
        if rows > height || cols > width {
            let cells = rows.saturating_mul(cols);
            if cells > 100_000_000 {
                return Err(schema(format!(
                    "the sheet says it is {rows} rows by {cols} columns, which is more than \
                     can be loaded; clear the formatting and contents beyond the table, or \
                     copy the table to a new sheet"
                )));
            }
            height = height.max(rows);
            width = width.max(cols);
        }
    }
    if width > crate::config::MAX_COLUMNS {
        return Err(schema(format!(
            "the sheet is {width} columns wide, more than the {} a sheet holds",
            crate::config::MAX_COLUMNS
        )));
    }

    let mut formula_at: HashMap<(usize, usize), String> = HashMap::new();
    let (formula_row, formula_col) = formulas.start().unwrap_or((0, 0));
    for (row, col, formula) in formulas.used_cells() {
        if !formula.is_empty() {
            let at = (formula_row as usize + row, formula_col as usize + col);
            formula_at.insert(at, formula.clone());
        }
    }

    // Every row of the used range, from its first row. Rows before it are empty in the sheet,
    // and a table that starts lower down is found by skip_rows counting from here.
    let mut grid: Vec<Vec<Cell>> = Vec::with_capacity(height);
    for row in 0..height {
        let mut cells = Vec::with_capacity(width);
        for col in 0..width {
            let at = (start_row as usize + row, start_col as usize + col);
            let data = range.get((row, col)).unwrap_or(&Data::Empty);
            cells.push(convert(data, formula_at.get(&at), config));
        }
        grid.push(cells);
    }

    let skip = usize::try_from(config.skip_rows).unwrap_or(usize::MAX);
    let mut grid: Vec<(u64, Vec<Cell>)> = grid
        .into_iter()
        .enumerate()
        .skip(skip)
        .map(|(row, cells)| (start_row as u64 + row as u64 + 1, cells))
        .collect();

    if grid.is_empty() || width == 0 {
        return Ok(Sheet {
            names: config.columns.clone().unwrap_or_default(),
            rows: vec![],
            empty: config.columns.is_none(),
        });
    }

    let (names, data) = if config.header {
        let (_, header) = grid.remove(0);
        // The table is as wide as the header or the widest row with something in it, whichever
        // is wider. Blank columns past both are formatting, not columns.
        let last = |cells: &[Cell]| cells.iter().rposition(|c| !c.is_empty()).map_or(0, |i| i + 1);
        let width = grid.iter().map(|(_, cells)| last(cells)).fold(last(&header), usize::max);
        if width == 0 {
            return Ok(Sheet { names: vec![], rows: vec![], empty: true });
        }
        let mut names: Vec<String> = vec![];
        for (i, cell) in header.iter().take(width).enumerate() {
            let name = match cell.shown(false) {
                Some(name) if !name.is_empty() => name,
                _ => format!("column{}", i + 1),
            };
            if let Some(other) = names.iter().position(|n| *n == name) {
                return Err(schema(format!(
                    "columns {} and {} are both called {name:?}; name them yourself with \
                     header: false, skip_rows: {} and columns",
                    other + 1,
                    i + 1,
                    config.skip_rows + 1
                )));
            }
            names.push(name);
        }
        (names, grid)
    } else {
        let names = config
            .columns
            .clone()
            .unwrap_or_else(|| (1..=width).map(|i| format!("column{i}")).collect());
        (names, grid)
    };

    let rows = data
        .into_iter()
        .map(|(number, mut cells)| {
            let extra = cells.iter().skip(names.len()).any(|c| !c.is_empty());
            cells.truncate(names.len());
            cells.resize_with(names.len(), || Cell::Empty);
            let mut row = Row { cells, number, extra, names: names.clone(), raw: vec![] };
            row.raw = row.json(None);
            row
        })
        .collect();
    Ok(Sheet { names, rows, empty: false })
}

fn convert(data: &Data, formula: Option<&String>, config: &Read) -> Cell {
    if let Some(formula) = formula {
        let error = matches!(data, Data::Error(_));
        if config.formulas == Formulas::Text && !error {
            let formula = formula.strip_prefix("of:").unwrap_or(formula);
            let formula = formula.strip_prefix('=').unwrap_or(formula);
            return Cell::Text(format!("={formula}"));
        }
        if config.formulas == Formulas::Cached && matches!(data, Data::Empty) {
            return Cell::Bad(
                "a formula with no calculated value; open the file in Excel or LibreOffice, \
                 save it, and load that, or set formulas: text",
            );
        }
    }
    match data {
        Data::Empty => Cell::Empty,
        Data::Bool(v) => Cell::Bool(*v),
        Data::Int(v) => Cell::Int(*v),
        Data::Float(v) => {
            if v.is_finite() {
                Cell::Number(*v)
            } else {
                Cell::Bad("a number too large to hold")
            }
        }
        Data::String(v) => Cell::Text(v.clone()),
        Data::DateTime(v) => match cell::moment(v.as_f64(), is_1904(v), v.is_duration()) {
            Ok(m) => Cell::Moment(m),
            Err(why) => Cell::Bad(why),
        },
        Data::DateTimeIso(v) => match cell::iso_moment(v) {
            Ok(m) => Cell::Moment(m),
            Err(why) => Cell::Bad(why),
        },
        Data::DurationIso(v) => match cell::iso_duration(v) {
            Ok(m) => Cell::Moment(m),
            Err(why) => Cell::Bad(why),
        },
        Data::Error(v) => match config.error_cells {
            ErrorCells::Reject => Cell::Error(v.to_string()),
            ErrorCells::Null => Cell::Empty,
            ErrorCells::Text => Cell::Text(v.to_string()),
        },
    }
}

/// Whether a serial is in the 1904 date system. Calamine keeps this to itself, but its own
/// conversion knows: a serial it converts to a year four years later than the 1900 system
/// would is a 1904 serial. Durations do not depend on the system.
fn is_1904(v: &calamine::ExcelDateTime) -> bool {
    if v.is_duration() {
        return false;
    }
    let serial = v.as_f64();
    if !(0.0..2_957_003.0).contains(&serial) {
        return false;
    }
    let (year, ..) = v.to_ymd_hms_milli();
    let Ok(mine) = cell::moment(serial, false, false) else { return false };
    let (my_year, ..) = elver_files::value::civil(mine.micros.div_euclid(elver_files::value::DAY));
    i64::from(year) - my_year >= 3
}

/// What a workbook is, from its contents: the parts of a zip, or the mark of an old `.xls`.
fn sniff(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xD0, 0xCF, 0x11, 0xE0]) {
        return Some("xls");
    }
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).ok()?;
    let mut names = vec![];
    for i in 0..archive.len() {
        if let Ok(part) = archive.by_index(i) {
            names.push(part.name().unwrap_or_default().to_string());
        }
    }
    if names.iter().any(|n| n == "xl/workbook.bin") {
        Some("xlsb")
    } else if names.iter().any(|n| n == "xl/workbook.xml") {
        Some("xlsx")
    } else if names.iter().any(|n| n == "content.xml") {
        Some("ods")
    } else {
        None
    }
}
