//! Reading: one sheet of each workbook, as a table.
//!
//! A workbook is a file like any other to `elver-files`: a folder of workbooks is a stream of
//! them, and the sheet setting says which sheet of each is the table. A sheet is read twice,
//! once to find where the table is and to guess types, and once for its rows. Only the cells
//! that hold something are kept, one row at a time. A workbook is read from its end, so its
//! bytes are in memory, and it is one piece however many lanes there are.

use crate::cell::{self, Cell, Guess};
use crate::config::{Read, SOURCE_ENDINGS};
use crate::sheet::{self, bad_data, schema, RowBuf, Stored};
use elver_files::cursor::Key;
use elver_files::input::{Head, Part};
use elver_files::source::{self, At, Format, Looked, Opened};
use elver_files::value::{Bad, Reader};
use elver_sdk::protocol::Field;
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Result};
use std::cell::OnceCell;
use std::collections::HashMap;
use std::io::Read as _;
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// The largest workbook that is read, when it is unpacked from `.gz` or `.zst` too.
const MAX_FILE: u64 = 1 << 30;

/// A table with more cells than this must have something in one of every 100, so that one value
/// far from the rest does not make billions of nulls.
const SPARSE_CELLS: u64 = 100_000_000;

#[derive(Clone)]
pub struct Excel {
    pub config: Read,
    /// Where the table of each file is, from the first time it was read.
    found: Arc<Mutex<HashMap<String, Arc<Table>>>>,
}

/// Where the table of a sheet is. Rows and columns are counted from 0.
#[derive(Debug, Default)]
struct Table {
    /// The columns of the file. Empty if the sheet is.
    names: Vec<String>,
    /// The first column of the sheet that is in the table.
    left: u32,
    /// The rows of data: from here to before `end`.
    first: u32,
    end: u32,
}

impl Excel {
    pub fn new(config: Read) -> Self {
        Self { config, found: Arc::default() }
    }

    fn bytes(&self, part: &Part) -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(part.size.min(MAX_FILE) as usize);
        let file = part.open()?;
        file.take(MAX_FILE + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| part.failed(e).context(&part.name))?;
        if bytes.len() as u64 > MAX_FILE {
            let why = "a workbook of more than 1 GB, which is more than is read into memory";
            return Err(bad_data(why.into()).context(&part.name));
        }
        Ok(bytes)
    }

    /// Reads the whole sheet once: finds the table and guesses types from `sample` rows.
    fn find(
        &self,
        bytes: &[u8],
        file: &str,
        sample: u64,
        cancel: &Cancel,
    ) -> Result<(Table, Vec<Guess>, bool)> {
        let config = &self.config;
        let skip = u32::try_from(config.skip_rows).unwrap_or(u32::MAX);
        // By the column of the sheet, as where the table begins is known only at the end.
        let mut guesses: Vec<Guess> = vec![];
        let mut header: Vec<(u32, String)> = vec![];
        let mut top = None;
        let (mut left, mut right, mut last) = (u32::MAX, 0, None);
        let mut cells = 0u64;
        let mut visit = |number: u32, row: &RowBuf| -> Result<bool> {
            let above = *top.get_or_insert(number);
            let title = above.saturating_add(skip);
            if number < title {
                return Ok(true);
            }
            cells += row.cells.len() as u64;
            for (column, _) in &row.cells {
                left = left.min(*column);
                right = right.max(*column);
            }
            last = Some(number);
            if config.header && number == title {
                header = row
                    .cells
                    .iter()
                    .filter_map(|(column, cell)| {
                        let name = cell.cell(&row.text).shown(false)?;
                        Some((*column, name.into_owned()))
                    })
                    .collect();
                return Ok(sample > 0);
            }
            let data = title + u32::from(config.header);
            if u64::from(number - data) < sample {
                for (column, cell) in &row.cells {
                    let column = *column as usize;
                    if column >= guesses.len() {
                        guesses.resize_with(column + 1, Guess::default);
                    }
                    guesses[column].add(cell.cell(&row.text));
                }
            }
            Ok(u64::from(number - data).saturating_add(1) < sample)
        };
        let area = sheet::walk(bytes, file, config, cancel, &mut visit)?;

        // Elver says where its table is when the edges of it are blank.
        let top = match area {
            Some(area) => Some(area.rows.0.min(top.unwrap_or(u32::MAX))),
            None => top,
        };
        if let Some(area) = area {
            left = left.min(area.columns.0);
            right = right.max(area.columns.1);
            last = Some(last.unwrap_or(0).max(area.rows.1));
        }
        let title = top.map(|top| top.saturating_add(skip));
        let empty = match (title, last) {
            (Some(title), Some(last)) => title > last || left > right,
            _ => true,
        };
        if empty {
            let names = config.columns.clone().unwrap_or_default();
            return Ok((Table { names, ..Table::default() }, vec![], config.columns.is_none()));
        }
        let (title, end) = (title.unwrap_or(0), last.map_or(0, |last| last + 1));
        let first = title + u32::from(config.header);
        let width = (right - left + 1) as usize;
        let names = match &config.columns {
            Some(columns) => columns.clone(),
            None => {
                let mut names: Vec<String> = (1..=width).map(|i| format!("column{i}")).collect();
                for (column, name) in header {
                    if !name.is_empty() {
                        names[(column - left) as usize] = name;
                    }
                }
                let mut seen = HashMap::new();
                for (i, name) in names.iter().enumerate() {
                    if let Some(other) = seen.insert(name.as_str(), i) {
                        return Err(schema(format!(
                            "columns {} and {} are both called {name:?}; name them yourself \
                             with header: false, skip_rows: {} and columns",
                            other + 1,
                            i + 1,
                            config.skip_rows + 1
                        )));
                    }
                }
                names
            }
        };
        let size = u64::from(end.saturating_sub(first)) * names.len().max(width) as u64;
        if size > SPARSE_CELLS && cells < size / 100 {
            return Err(schema(format!(
                "the table would be {} rows by {width} columns with almost nothing in it: there \
                 is a value far from the rest; take it out, or copy the table to its own sheet",
                end - first
            )));
        }
        guesses.resize_with(left as usize + names.len(), Guess::default);
        guesses.drain(..left as usize);
        Ok((Table { names, left, first, end }, guesses, false))
    }

    fn table(&self, part: &Part, bytes: &[u8], cancel: &Cancel) -> Result<Arc<Table>> {
        if let Some(table) = self.found.lock().unwrap().get(&part.name) {
            return Ok(table.clone());
        }
        let (table, ..) =
            self.find(bytes, &part.name, 0, cancel).map_err(|e| e.context(&part.name))?;
        Ok(Arc::new(table))
    }
}

/// A row of the table. Its cells are by column, with nothing where the sheet has nothing.
pub struct Row<'a> {
    cells: &'a [Stored],
    text: &'a str,
    names: &'a [String],
    /// In the sheet, from 1.
    number: u64,
    /// Cells past the columns that hold something, when `columns` named fewer than there are.
    extra: bool,
    raw: OnceCell<Vec<u8>>,
}

impl Row<'_> {
    fn cell(&self, column: usize) -> Cell<'_> {
        self.cells.get(column).map_or(Cell::Empty, |c| c.cell(self.text))
    }
}

impl source::Row for Row<'_> {
    fn wrong(&self, all: bool) -> Option<String> {
        (all && self.extra)
            .then(|| format!("cells past column {}, which columns does not name", self.names.len()))
    }

    fn place(&self, _part: &Part) -> Result<At> {
        Ok(At { unit: "row", first: self.number, last: self.number })
    }

    fn raw(&self) -> &[u8] {
        self.raw.get_or_init(|| {
            let columns: Vec<(usize, &str)> =
                self.names.iter().map(String::as_str).enumerate().collect();
            self.pick(&columns)
        })
    }

    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        let fields = columns.iter().map(|(i, name)| (*name, self.cell(*i).json()));
        elver_sdk::reject::json_object(fields.collect::<Vec<_>>())
    }

    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        cell::read(&self.cell(column), reader, scratch, out)
    }

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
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
    type Row<'a> = Row<'a>;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Guess>> {
        let part = file.after(Head::default());
        let bytes = self.bytes(&part)?;
        let (table, guesses, empty) =
            self.find(&bytes, &part.name, sample, cancel).map_err(|e| e.context(&part.name))?;
        let rows = u64::from(table.end.saturating_sub(table.first));
        let columns =
            (!empty).then(|| table.names.iter().cloned().zip(guesses).collect::<Vec<_>>());
        self.found.lock().unwrap().insert(part.name.clone(), Arc::new(table));
        Ok(Looked { head: Head::default(), columns, rows, whole: true })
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
        mut each: impl FnMut(&Row<'_>) -> Result<()>,
    ) -> Result<()> {
        let bytes = self.bytes(part)?;
        let table = self.table(part, &bytes, cancel)?;
        let mut cells = vec![Stored::Empty; table.names.len()];
        let mut next = table.first;
        // Whether what failed is the reader of the rows, whose errors say where they are.
        let mut theirs = false;
        let mut emit = |number: u32, cells: &[Stored], text: &str, extra: bool| {
            let number = u64::from(number) + 1;
            let raw = OnceCell::new();
            each(&Row { cells, text, names: &table.names, number, extra, raw })
                .inspect_err(|_| theirs = true)
        };
        let mut visit = |number: u32, row: &RowBuf| -> Result<bool> {
            if number < table.first {
                return Ok(true);
            }
            if number >= table.end {
                return Err(bad_data("the workbook changed while it was read".into()));
            }
            while next < number {
                emit(next, &cells, "", false)?;
                next += 1;
            }
            next += 1;
            let mut extra = false;
            for (column, cell) in &row.cells {
                let at = column.checked_sub(table.left).map(|at| at as usize);
                match at.and_then(|at| cells.get_mut(at)) {
                    Some(slot) => *slot = *cell,
                    None => extra = true,
                }
            }
            emit(number, &cells, &row.text, extra)?;
            for (column, _) in &row.cells {
                if let Some(slot) = cells.get_mut(column.wrapping_sub(table.left) as usize) {
                    *slot = Stored::Empty;
                }
            }
            Ok(true)
        };
        let walked = if table.first < table.end {
            sheet::walk(&bytes, &part.name, &self.config, cancel, &mut visit).map(drop)
        } else {
            Ok(())
        };
        // The blank rows at the end of the table, which the sheet does not hold.
        let done = walked.and_then(|()| {
            while next < table.end {
                emit(next, &cells, "", false)?;
                next += 1;
            }
            Ok(())
        });
        done.map_err(|e| if theirs { e } else { e.context(&part.name) })
    }
}
