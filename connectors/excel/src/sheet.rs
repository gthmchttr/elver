//! One sheet of a workbook of any kind, row by row: only the cells that have something in them,
//! so that memory does not depend on how far apart they are.

use crate::cell::{Cell, Moment};
use crate::config::SOURCE_ENDINGS;
use crate::config::{ErrorCells, Formulas, Read, MAX_COLUMNS, MAX_ROWS};
use elver_files::settings::uncompressed;
use elver_files::value::Bad;
use elver_sdk::{Cancel, Error, ErrorClass, Result};

/// The texts of one row. More are not from a spreadsheet.
const MAX_ROW_TEXT: usize = 64 << 20;

pub const NO_RESULT: Bad =
    "a formula with no calculated value; open the file in Excel or LibreOffice, save it, and load \
     that, or set formulas: text";

pub fn bad_data(why: String) -> Error {
    Error::new(ErrorClass::BadData, why)
}

pub fn schema(why: String) -> Error {
    Error::new(ErrorClass::Schema, why)
}

pub fn password() -> Error {
    bad_data(
        "the workbook is password-protected; remove the password, or save it without one, and \
         load that"
            .into(),
    )
}

/// A cell as a row keeps it: texts are in the row's buffer.
#[derive(Debug, Clone, Copy, Default)]
pub enum Stored {
    #[default]
    Empty,
    /// Reads as empty, but the sheet has something here: an error that is read as null, or a
    /// value that was not looked at.
    Blank,
    Bool(bool),
    Int(i64),
    Number(f64),
    Text(u32, u32),
    Moment(Moment),
    Error(u32, u32),
    Bad(Bad),
}

impl Stored {
    pub fn cell<'a>(&self, text: &'a str) -> Cell<'a> {
        let part = |start: u32, end: u32| &text[start as usize..end as usize];
        match *self {
            Self::Empty | Self::Blank => Cell::Empty,
            Self::Bool(v) => Cell::Bool(v),
            Self::Int(v) => Cell::Int(v),
            Self::Number(v) => Cell::Number(v),
            Self::Text(start, end) => Cell::Text(part(start, end)),
            Self::Moment(m) => Cell::Moment(m),
            Self::Error(start, end) => Cell::Error(part(start, end)),
            Self::Bad(why) => Cell::Bad(why),
        }
    }
}

/// The cells of one row, by their columns from the left.
#[derive(Debug, Default)]
pub struct RowBuf {
    pub cells: Vec<(u32, Stored)>,
    pub text: String,
}

impl RowBuf {
    pub fn clear(&mut self) {
        self.cells.clear();
        self.text.clear();
    }

    /// Cells come from left to right, as every program writes them.
    pub fn push(&mut self, column: u32, cell: Stored) -> Result<()> {
        if column as usize >= MAX_COLUMNS {
            return Err(schema(format!("the sheet has more than {MAX_COLUMNS} columns")));
        }
        if self.cells.last().is_some_and(|(last, _)| *last >= column) {
            return Err(bad_data("the workbook is damaged: cells are out of order".into()));
        }
        if !matches!(cell, Stored::Empty) {
            self.cells.push((column, cell));
        }
        Ok(())
    }

    /// Keeps a text of this row and says where.
    pub fn keep(&mut self, text: &str) -> Result<(u32, u32)> {
        let start = self.text.len();
        if start + text.len() > MAX_ROW_TEXT {
            return Err(bad_data("a row holds more than 64 MB of text".into()));
        }
        self.text.push_str(text);
        Ok((start as u32, self.text.len() as u32))
    }

    pub fn error(&mut self, shown: &str, config: &Read) -> Result<Stored> {
        Ok(match config.error_cells {
            ErrorCells::Null => Stored::Blank,
            ErrorCells::Text => {
                let (start, end) = self.keep(shown)?;
                Stored::Text(start, end)
            }
            ErrorCells::Reject => {
                let (start, end) = self.keep(shown)?;
                Stored::Error(start, end)
            }
        })
    }

    pub fn formula(&mut self, formula: &str) -> Result<Stored> {
        let formula = formula.strip_prefix("of:").unwrap_or(formula);
        let formula = formula.strip_prefix('=').unwrap_or(formula);
        let (start, _) = self.keep("=")?;
        let (_, end) = self.keep(formula)?;
        Ok(Stored::Text(start, end))
    }
}

/// From the first to the last row and column, counted from 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Area {
    pub rows: (u32, u32),
    pub columns: (u32, u32),
}

/// Takes the rows of a sheet, from the top. Rows without cells may be left out. Returns whether
/// the values of the rows that follow are wanted, or only where there are some.
pub type Visit<'a> = dyn FnMut(u32, &RowBuf) -> Result<bool> + 'a;

/// What reading a sheet needs.
pub struct Walk<'a, 'v> {
    pub config: &'a Read,
    pub cancel: &'a Cancel,
    pub visit: &'a mut Visit<'v>,
    pub row: RowBuf,
    pub values: bool,
    /// The row after the last one.
    next: u32,
}

impl Walk<'_, '_> {
    /// Hands on the row that was collected.
    pub fn emit(&mut self, number: u32) -> Result<()> {
        if number >= MAX_ROWS as u32 {
            return Err(schema(format!("the sheet has more than {MAX_ROWS} rows")));
        }
        if number < self.next {
            return Err(bad_data("the workbook is damaged: rows are out of order".into()));
        }
        self.next = number + 1;
        if number % 1024 == 0 {
            self.cancel.check()?;
        }
        if !self.row.cells.is_empty() {
            self.values = (self.visit)(number, &self.row)?;
        }
        Ok(())
    }

    pub fn formulas(&self) -> bool {
        self.config.formulas == Formulas::Text
    }
}

/// Reads the sheet that the settings choose. Returns the area that the workbook says its table
/// has, which only Elver writes: blank rows and columns at its edges are in it.
pub fn walk(
    bytes: &[u8],
    file: &str,
    config: &Read,
    cancel: &Cancel,
    visit: &mut Visit<'_>,
) -> Result<Option<Area>> {
    let plain = uncompressed(file).to_ascii_lowercase();
    let ending = SOURCE_ENDINGS.iter().find(|e| plain.ends_with(*e)).copied();
    let mut walk = Walk { config, cancel, visit, row: RowBuf::default(), values: true, next: 0 };
    // A file at a web address may have no ending, like a published sheet's export. What it is
    // can be told from what is in it.
    let ending = match ending {
        Some(ending) => ending,
        None => sniff(bytes).ok_or_else(|| {
            bad_data(format!(
                "not a spreadsheet file name: it must end in {}",
                SOURCE_ENDINGS.join(", ")
            ))
        })?,
    };
    match ending {
        ".xlsx" | ".xlsm" => crate::xlsx::walk(bytes, &mut walk),
        ".ods" => crate::ods::walk(bytes, &mut walk),
        ".xlsb" => crate::binary::xlsb(bytes, &mut walk).map(|()| None),
        _ => crate::binary::xls(bytes, &mut walk).map(|()| None),
    }
}

/// The mark of an old `.xls`, and of an encrypted workbook.
pub const COMPOUND: [u8; 4] = [0xD0, 0xCF, 0x11, 0xE0];

/// What a workbook is, from its contents.
fn sniff(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&COMPOUND) {
        return Some(".xls");
    }
    let package = crate::package::Package::open(bytes, "Excel").ok()?;
    ["xl/workbook.bin", "xl/workbook.xml", "content.xml"]
        .iter()
        .zip([".xlsb", ".xlsx", ".ods"])
        .find(|(part, _)| package.find(part).is_some())
        .map(|(_, ending)| ending)
}

/// A sheet of a workbook, as it is chosen.
pub struct Listed {
    pub name: String,
    pub visible: bool,
    /// Not a chart or a dialog.
    pub worksheet: bool,
}

/// Which sheet to read, and whether it is there.
pub fn choose(sheets: &[Listed], wanted: Option<&str>) -> Result<usize> {
    let names = || {
        let worksheets = sheets.iter().filter(|s| s.worksheet);
        worksheets.map(|s| format!("{:?}", s.name)).collect::<Vec<_>>().join(", ")
    };
    match wanted {
        Some(name) => match sheets.iter().position(|s| s.name == name) {
            Some(i) if sheets[i].worksheet => Ok(i),
            Some(_) => Err(schema(format!(
                "sheet {name:?} is not a worksheet; the worksheets are {}",
                names()
            ))),
            None => {
                Err(schema(format!("there is no sheet {name:?}; the worksheets are {}", names())))
            }
        },
        None => sheets
            .iter()
            .position(|s| s.worksheet && s.visible)
            .or_else(|| sheets.iter().position(|s| s.worksheet))
            .ok_or_else(|| schema("the workbook has no worksheet".into())),
    }
}
