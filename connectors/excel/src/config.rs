//! The settings, as users write them.

use elver_files::settings::{names, parse, Compress, Find, Place, Writing};
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::{json, Value};

/// What a source finds in folders, and what a sink writes, see the README.
pub const SOURCE_ENDINGS: [&str; 5] = [".xlsx", ".xlsm", ".xlsb", ".xls", ".ods"];
pub const SINK_ENDINGS: [&str; 2] = [".xlsx", ".ods"];

/// Rows and columns in one sheet, and characters in one cell: Excel's own limits.
pub const MAX_ROWS: u64 = 1_048_576;
pub const MAX_COLUMNS: usize = 16_384;
pub const MAX_TEXT: usize = 32_767;

fn choice(options: &[&str]) -> SettingKind {
    SettingKind::Choice { options: options.iter().map(|o| o.to_string()).collect() }
}

pub fn source_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = [
        on("sheet", Text, "which sheet to read; the first visible sheet unless set"),
        on("header", Bool, "the first row holds the column names").default(true),
        on("columns", List, "column names, for sheets without a header"),
        on("skip_rows", Int, "rows to leave out at the top of the sheet, above the header")
            .default(0)
            .at_least(0),
        on(
            "formulas",
            choice(&["cached", "text"]),
            "cached: the value Excel last calculated; text: the formula itself, like =SUM(A1:A2)",
        )
        .default("cached"),
        on(
            "error_cells",
            choice(&["reject", "null", "text"]),
            "what a cell like #DIV/0! becomes: a bad row, null, or its text",
        )
        .default("reject"),
    ];
    [Find::which("data/orders-*.xlsx"), own.into(), Find::typing(true)].concat()
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = vec![
        Place::path(".xlsx"),
        on(
            "format",
            choice(&["xlsx", "ods"]),
            "xlsx unless set; a path ending in .ods is ods, and a path ending in .xlsx is xlsx",
        ),
        on("sheet", Text, "name of the sheet to write; Sheet1 unless set"),
        on("header", Bool, "write the column names first").default(true),
    ];
    [own, Place::layout()].concat()
}

/// What a formula cell loads as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Formulas {
    Cached,
    Text,
}

/// What an error cell loads as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCells {
    Reject,
    Null,
    Text,
}

#[derive(Deserialize)]
struct Source {
    sheet: Option<String>,
    header: bool,
    columns: Option<Vec<Value>>,
    skip_rows: u64,
    formulas: Formulas,
    error_cells: ErrorCells,
}

/// How sheets are read, checked and in the form it is used in.
#[derive(Debug, Clone)]
pub struct Read {
    pub sheet: Option<String>,
    pub header: bool,
    pub columns: Option<Vec<String>>,
    pub skip_rows: u64,
    pub formulas: Formulas,
    pub error_cells: ErrorCells,
}

impl Read {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Source = parse(config)?;
        if raw.sheet.as_deref() == Some("") {
            return Err(Error::config("sheet cannot be empty; leave it out for the first sheet"));
        }
        let columns = match &raw.columns {
            Some(_) if raw.header => {
                let why = "columns is for sheets without a header; set header: false as well";
                return Err(Error::config(why));
            }
            Some(list) => {
                let names = names(&json!(list)).filter(|n| !n.is_empty());
                let names =
                    names.ok_or_else(|| Error::config("columns must be a list of names"))?;
                if names.iter().any(|n| n.is_empty()) {
                    return Err(Error::config("columns cannot hold an empty name"));
                }
                if let Some(name) =
                    names.iter().find(|n| names.iter().filter(|m| m == n).count() > 1)
                {
                    return Err(Error::config(format!("columns has {name:?} twice")));
                }
                Some(names)
            }
            None => None,
        };
        Ok(Self {
            sheet: raw.sheet,
            header: raw.header,
            columns,
            skip_rows: raw.skip_rows,
            formulas: raw.formulas,
            error_cells: raw.error_cells,
        })
    }
}

/// Which kind of workbook is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Book {
    Xlsx,
    Ods,
}

impl Book {
    pub fn ending(self) -> &'static str {
        match self {
            Self::Xlsx => ".xlsx",
            Self::Ods => ".ods",
        }
    }
}

#[derive(Deserialize)]
struct Sink {
    format: Option<Book>,
    sheet: Option<String>,
    header: bool,
}

/// How workbooks are written.
#[derive(Debug, Clone)]
pub struct Write {
    pub format: Book,
    pub sheet: String,
    pub header: bool,
}

impl Write {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Sink = parse(config)?;
        let sheet = raw.sheet.unwrap_or_else(|| "Sheet1".into());
        sheet_name(&sheet)?;
        // The file name says which kind it is, as the source endings do. `format` says it for
        // a folder, and must agree with the name of a single file.
        let path = config["path"].as_str().unwrap_or_default();
        let plain = elver_files::settings::uncompressed(path).to_ascii_lowercase();
        let by_name = if plain.ends_with(".ods") {
            Some(Book::Ods)
        } else if plain.ends_with(".xlsx") {
            Some(Book::Xlsx)
        } else {
            None
        };
        let format = match (raw.format, by_name) {
            (Some(set), Some(named)) if set != named => {
                return Err(Error::config(format!(
                    "format is {} but path ends in {}; make them agree, or leave format out",
                    set.ending().trim_start_matches('.'),
                    named.ending()
                )));
            }
            (Some(set), _) => set,
            (None, Some(named)) => named,
            (None, None) => Book::Xlsx,
        };
        Ok(Self { format, sheet, header: raw.header })
    }

    /// Data rows that fit in one sheet, with the header if there is one.
    pub fn max_rows(&self) -> u64 {
        MAX_ROWS - u64::from(self.header)
    }
}

/// Excel's rules for a sheet name, which LibreOffice shares, said in a way that helps fix it.
pub fn sheet_name(name: &str) -> Result<()> {
    let why = |what: &str| {
        Error::config(format!(
            "sheet {name:?} {what}; set sheet to a name a sheet allows, like \"orders\""
        ))
    };
    if name.is_empty() || name.trim() != name {
        return Err(why("is empty or has spaces at either end"));
    }
    if name.chars().any(char::is_control) {
        return Err(why("holds a control character"));
    }
    if name.chars().count() > 31 {
        return Err(why("is longer than 31 characters"));
    }
    if name.contains(['[', ']', ':', '*', '?', '/', '\\']) {
        return Err(why("contains one of [ ] : * ? / \\"));
    }
    if name.starts_with('\'') || name.ends_with('\'') {
        return Err(why("begins or ends with an apostrophe"));
    }
    if name.eq_ignore_ascii_case("history") {
        return Err(why("is reserved by Excel"));
    }
    Ok(())
}

/// The sink of one stream, from its settings.
pub fn writing(config: &Value) -> Result<Writing<crate::sink::Format>> {
    let write = Write::new(config)?;
    let mut place = Place::new(config, &SINK_ENDINGS)?;
    if place.compression != Compress::None {
        let why = "path cannot end in .gz or .zst: a workbook is already compressed";
        return Err(Error::config(why));
    }
    // One sheet holds only so many rows, so a folder gets another workbook rather than a load
    // that fails halfway. A single file that overflows is refused when it is written.
    if !place.one_file {
        place.max_rows = place.max_rows.min(write.max_rows());
    }
    Ok(Writing { place, format: crate::sink::Format { write } })
}
