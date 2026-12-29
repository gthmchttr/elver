//! Reading `.xlsx` and `.xlsm`. The parts are read here, in one pass over the sheet and with no
//! more in memory than the shared texts and one row. Only what formulas say is asked of
//! calamine, which knows how formulas that several cells share are written out.

use crate::cell::{self, Shown};
use crate::package::{ahead, attribute, Package};
use crate::sheet::{bad_data, choose, password, Area, Listed, Stored, Walk, COMPOUND, NO_RESULT};
use crate::xml::{self, Event, Tag, Xml};
use calamine::{Reader as _, Xlsx};
use elver_sdk::{Error, Result};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::{Cursor, Read};

/// The name under which Elver says which area its table has, if blank cells are at its edges.
pub const TABLE: &str = "_elver_table";

fn damaged(what: &str) -> Error {
    bad_data(format!("the workbook is damaged: {what}"))
}

fn unreadable(e: impl std::fmt::Display) -> Error {
    let why = e.to_string();
    if why.to_ascii_lowercase().contains("password") {
        password()
    } else {
        bad_data(format!("not a readable Excel workbook: {why}"))
    }
}

/// A target of a relationship, from the part that names it.
fn resolve(from: &str, target: &str) -> String {
    if let Some(absolute) = target.strip_prefix('/') {
        return absolute.into();
    }
    let mut folders: Vec<&str> = from.split('/').collect();
    folders.pop();
    for part in target.split('/') {
        match part {
            ".." => {
                folders.pop();
            }
            "." => {}
            name => folders.push(name),
        }
    }
    folders.join("/")
}

/// By id: what kind of part, and which.
fn relations(package: &mut Package, of: &str) -> Result<HashMap<String, (String, String)>> {
    let (folder, name) = of.rsplit_once('/').map_or(("", of), |(f, n)| (f, n));
    let slash = if folder.is_empty() { "" } else { "/" };
    let mut out = HashMap::new();
    package.each_tag(&format!("{folder}{slash}_rels/{name}.rels"), |event, _| {
        if let Event::Start(tag) = event {
            if tag.local() == "Relationship" {
                let target = resolve(of, &attribute(&tag, "Target")?);
                let kind = attribute(&tag, "Type")?;
                out.insert(attribute(&tag, "Id")?, (kind, target));
            }
        }
        Ok(())
    })?;
    Ok(out)
}

struct Book {
    sheets: Vec<Listed>,
    /// Where each sheet is.
    paths: Vec<String>,
    is_1904: bool,
    /// What [`TABLE`] refers to.
    table: Option<String>,
    strings: Option<String>,
    styles: Option<String>,
}

fn book(package: &mut Package) -> Result<Book> {
    let mut main = "xl/workbook.xml".to_string();
    for (kind, target) in relations(package, "")?.into_values() {
        if kind.ends_with("/officeDocument") {
            main = target;
        }
    }
    let relations = relations(package, &main)?;
    let part = |ending: &str| {
        relations.values().find(|(kind, _)| kind.ends_with(ending)).map(|(_, t)| t.clone())
    };
    let mut book = Book {
        sheets: vec![],
        paths: vec![],
        is_1904: false,
        table: None,
        strings: part("/sharedStrings"),
        styles: part("/styles"),
    };
    let mut table = false;
    let found = package.each_tag(&main, |event, inside| {
        match event {
            Event::Start(tag) => match tag.local() {
                "workbookPr" => {
                    let set = tag.attribute("date1904")?;
                    book.is_1904 = matches!(set.as_deref(), Some("1" | "true"));
                }
                "sheet" => {
                    let id = tag.attributes().find(|(n, _)| n.ends_with(":id"));
                    let id = id.map(|(_, v)| xml::decode(v)).transpose()?;
                    let Some((kind, path)) = id.and_then(|id| relations.get(&*id)) else {
                        return Err(damaged("a sheet is not where the workbook says"));
                    };
                    let state = tag.attribute("state")?;
                    book.sheets.push(Listed {
                        name: attribute(&tag, "name")?,
                        visible: !matches!(state.as_deref(), Some("hidden" | "veryHidden")),
                        worksheet: kind.ends_with("/worksheet"),
                    });
                    book.paths.push(path.clone());
                }
                "definedName" => table = tag.attribute("name")?.as_deref() == Some(TABLE),
                _ => {}
            },
            Event::Text(text) if inside == "definedName" && table => {
                book.table = Some(text.into_owned());
                table = false;
            }
            _ => {}
        }
        Ok(())
    })?;
    if !found {
        return Err(bad_data("not a readable Excel workbook: it has no workbook part".into()));
    }
    Ok(book)
}

/// The area of a reference like `'Sheet 1'!$A$1:$C$5`, if it is in this sheet.
fn area(reference: &str, sheet: &str) -> Option<Area> {
    let (name, range) = reference.rsplit_once('!')?;
    let quoted = name.strip_prefix('\'').and_then(|n| n.strip_suffix('\''));
    if quoted.map_or_else(|| name.to_string(), |n| n.replace("''", "'")) != sheet {
        return None;
    }
    let (from, to) = range.split_once(':')?;
    let corner = |at: &str| {
        let at = at.replace('$', "");
        let (column, letters) = column(&at)?;
        let row: u32 = at[letters..].parse().ok()?;
        Some((row.checked_sub(1)?, column))
    };
    let (from, to) = (corner(from)?, corner(to)?);
    let inside = from.0 <= to.0 && from.1 <= to.1;
    (inside && to.0 < 1 << 20 && to.1 < 1 << 14)
        .then_some(Area { rows: (from.0, to.0), columns: (from.1, to.1) })
}

/// The column of a cell name like `AB12`, and how many letters it has.
pub fn column(name: &str) -> Option<(u32, usize)> {
    let letters = name.bytes().take_while(u8::is_ascii_uppercase).count();
    if letters == 0 || letters > 3 {
        return None;
    }
    let add = |all, c: u8| all * 26 + u32::from(c - b'A') + 1;
    Some((name.bytes().take(letters).fold(0, add) - 1, letters))
}

/// What each cell style shows numbers as.
fn styles(package: &mut Package, part: &str) -> Result<Vec<Shown>> {
    let mut codes = HashMap::new();
    let mut styles = vec![];
    let mut cells = false;
    let found = package.each_tag(part, |event, _| {
        match event {
            Event::Start(tag) => match tag.local() {
                "numFmt" => {
                    let code = attribute(&tag, "formatCode")?;
                    codes.insert(attribute(&tag, "numFmtId")?, Shown::of(&code));
                }
                "cellXfs" => cells = true,
                "xf" if cells => {
                    let id = tag.attribute("numFmtId")?.unwrap_or(Cow::Borrowed("0"));
                    let shown = codes.get(&*id).copied();
                    styles.push(shown.unwrap_or_else(|| Shown::builtin(&id)));
                }
                _ => {}
            },
            Event::End(name) if xml::local(name) == "cellXfs" => cells = false,
            _ => {}
        }
        Ok(())
    })?;
    // Without them dates would be numbers.
    if !found {
        return Err(damaged("its styles are missing"));
    }
    Ok(styles)
}

/// The texts that cells refer to by number, in one buffer.
#[derive(Default)]
struct Strings {
    text: String,
    ends: Vec<usize>,
}

impl Strings {
    fn read(package: &mut Package, part: &str) -> Result<Self> {
        let mut out = Self::default();
        let Some(index) = package.find(part) else { return Ok(out) };
        package.charge(index, part)?;
        let Some(mut xml) = package.kept(part)? else { return Ok(out) };
        let mut one = String::new();
        loop {
            match xml.next()? {
                Event::Start(tag) if tag.local() == "si" => {
                    one.clear();
                    rich_text(&mut xml, &mut one)?;
                    unescape(&one, &mut out.text);
                    out.ends.push(out.text.len());
                }
                Event::Eof => return Ok(out),
                _ => {}
            }
        }
    }

    fn get(&self, index: usize) -> Option<&str> {
        let start = index.checked_sub(1).map_or(Some(0), |i| self.ends.get(i).copied())?;
        Some(&self.text[start..*self.ends.get(index)?])
    }
}

/// The text of an `si` or `is` element, which may be in several pieces. Phonetic guides are not
/// part of it.
fn rich_text<R: Read>(xml: &mut Xml<R>, out: &mut String) -> Result<()> {
    let (mut depth, mut text) = (0usize, false);
    loop {
        match xml.next()? {
            Event::Start(tag) if tag.local() == "rPh" => xml.skip()?,
            Event::Start(tag) => {
                text = tag.local() == "t";
                depth += 1;
            }
            Event::End(_) if depth == 0 => return Ok(()),
            Event::End(_) => {
                text = false;
                depth -= 1;
            }
            Event::Text(part) if text => {
                if out.len() + part.len() > 16 << 20 {
                    return Err(damaged("a text of more than 16 MB"));
                }
                out.push_str(&part);
            }
            Event::Text(_) => {}
            Event::Eof => return Err(damaged("it ends in the middle")),
        }
    }
}

/// Excel writes the characters that XML cannot hold as `_x0001_`.
pub fn unescape(text: &str, out: &mut String) {
    let unit = |at: &str| {
        let hex = at.strip_prefix("_x")?.get(..4)?;
        let ok = hex.bytes().all(|b| b.is_ascii_hexdigit()) && at[6..].starts_with('_');
        ok.then(|| u16::from_str_radix(hex, 16).ok()).flatten()
    };
    let mut rest = text;
    while let Some(at) = rest.find("_x") {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let Some(first) = unit(rest) else {
            out.push('_');
            rest = &rest[1..];
            continue;
        };
        rest = &rest[7..];
        let mut units = vec![first];
        if (0xD800..0xDC00).contains(&first) {
            if let Some(second) = unit(rest) {
                units.push(second);
                rest = &rest[7..];
            }
        }
        out.extend(char::decode_utf16(units).map(|c| c.unwrap_or('\u{fffd}')));
    }
    out.push_str(rest);
}

/// The formulas of a sheet, by row and column.
fn formulas(bytes: &[u8], sheet: &str) -> Result<HashMap<(u32, u32), String>> {
    let mut book: Xlsx<_> = Xlsx::new(Cursor::new(bytes)).map_err(unreadable)?;
    let mut cells = book.worksheet_cells_reader(sheet).map_err(unreadable)?;
    let mut out = HashMap::new();
    while let Some(cell) = cells.next_formula().map_err(unreadable)? {
        if !cell.get_value().is_empty() {
            out.insert(cell.get_position(), cell.get_value().clone());
        }
    }
    Ok(out)
}

/// What is between the tags of one cell.
#[derive(Default)]
struct Parts {
    value: String,
    inline: String,
    plain: String,
    formula: bool,
    valued: bool,
}

pub fn walk(bytes: &[u8], walk: &mut Walk) -> Result<Option<Area>> {
    if bytes.starts_with(&COMPOUND) {
        // Encrypted, or an old workbook under a new name.
        return Err(match Xlsx::new(Cursor::new(bytes)) {
            Err(e) => unreadable(e),
            Ok(_) => unreadable("it is not a zip"),
        });
    }
    let mut package = Package::open(bytes, "Excel")?;
    let book = book(&mut package)?;
    let chosen = choose(&book.sheets, walk.config.sheet.as_deref())?;
    let (name, path) = (&book.sheets[chosen].name, &book.paths[chosen]);
    let styles = match &book.styles {
        Some(part) => styles(&mut package, part)?,
        None => vec![],
    };
    let strings = match &book.strings {
        Some(part) => Strings::read(&mut package, part)?,
        None => Strings::default(),
    };
    let formulas = if walk.formulas() { formulas(bytes, name)? } else { HashMap::new() };
    let area = book.table.as_deref().and_then(|t| area(t, name));

    let Some(part) = package.stream(path)? else { return Err(damaged("a sheet is missing")) };
    let shared = Shared { styles, strings, formulas, is_1904: book.is_1904 };
    ahead(part, |part| cells(Xml::new(part), &shared, walk))?;
    Ok(area)
}

/// What the cells of a sheet refer to.
struct Shared {
    styles: Vec<Shown>,
    strings: Strings,
    formulas: HashMap<(u32, u32), String>,
    is_1904: bool,
}

/// The rows of a sheet.
fn cells(mut xml: Xml<impl Read>, shared: &Shared, walk: &mut Walk) -> Result<()> {
    let mut parts = Parts::default();
    let (mut inside, mut next_row, mut next_column) = (false, 0u32, 0u32);
    loop {
        match xml.next()? {
            Event::Start(tag) if !inside => inside = tag.local() == "sheetData",
            Event::Start(tag) if tag.local() == "row" => {
                if let Some(number) = tag.attribute("r")? {
                    let number: u32 = number.parse().map_err(|_| damaged("a row number"))?;
                    next_row = number.checked_sub(1).ok_or_else(|| damaged("a row number"))?;
                }
                next_column = 0;
                walk.row.clear();
            }
            Event::Start(tag) if tag.local() == "c" => {
                let (mut at, mut style, mut kind) = (next_column, 0, Kind::Number);
                for (name, value) in tag.attributes() {
                    match name {
                        "r" => at = column(value).ok_or_else(|| damaged("a cell name"))?.0,
                        "s" => style = value.parse().map_err(|_| damaged("a cell style"))?,
                        "t" => kind = Kind::of(value)?,
                        _ => {}
                    }
                }
                next_column = at + 1;
                read_cell(&mut xml, &mut parts)?;
                let shown = shared.styles.get::<usize>(style).copied().unwrap_or(Shown::Number);
                let formula = shared.formulas.get(&(next_row, at)).filter(|_| kind != Kind::Error);
                let cell = match formula {
                    Some(formula) => walk.row.formula(formula)?,
                    None => value(&parts, kind, shown, shared, walk)?,
                };
                walk.row.push(at, cell)?;
            }
            Event::End(name) if inside && xml::local(name) == "row" => {
                walk.emit(next_row)?;
                walk.row.clear();
                next_row += 1;
            }
            // The rest is read as well: only at its end is a part known to be undamaged.
            Event::End(name) if inside && xml::local(name) == "sheetData" => break,
            Event::Eof if inside => return Err(damaged("the sheet ends in the middle")),
            Event::Eof => return Err(damaged("the sheet has no cells part")),
            _ => {}
        }
    }
    while !matches!(xml.next()?, Event::Eof) {}
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Number,
    Shared,
    Inline,
    Text,
    Bool,
    Error,
    Date,
}

impl Kind {
    fn of(t: &str) -> Result<Self> {
        Ok(match t {
            "n" => Self::Number,
            "s" => Self::Shared,
            "inlineStr" => Self::Inline,
            "str" => Self::Text,
            "b" => Self::Bool,
            "e" => Self::Error,
            "d" => Self::Date,
            _ => return Err(damaged("a cell of an unknown type")),
        })
    }
}

/// Takes the elements of a cell, up to its end.
fn read_cell<R: Read>(xml: &mut Xml<R>, parts: &mut Parts) -> Result<()> {
    parts.value.clear();
    parts.inline.clear();
    (parts.formula, parts.valued) = (false, false);
    loop {
        match xml.next()? {
            Event::Start(tag) => match local_of(tag) {
                Child::Value => {
                    parts.valued = true;
                    loop {
                        match xml.next()? {
                            Event::Text(text) => {
                                if parts.value.len() + text.len() > 16 << 20 {
                                    return Err(damaged("a text of more than 16 MB"));
                                }
                                parts.value.push_str(&text);
                            }
                            Event::End(_) => break,
                            _ => return Err(damaged("a value")),
                        }
                    }
                }
                Child::Inline => {
                    parts.valued = true;
                    parts.plain.clear();
                    rich_text(xml, &mut parts.plain)?;
                    unescape(&parts.plain, &mut parts.inline);
                }
                Child::Formula => {
                    parts.formula = true;
                    xml.skip()?;
                }
                Child::Other => xml.skip()?,
            },
            Event::End(_) => return Ok(()),
            Event::Text(_) => {}
            Event::Eof => return Err(damaged("the sheet ends in the middle")),
        }
    }
}

enum Child {
    Value,
    Inline,
    Formula,
    Other,
}

fn local_of(tag: Tag<'_>) -> Child {
    match tag.local() {
        "v" => Child::Value,
        "is" => Child::Inline,
        "f" => Child::Formula,
        _ => Child::Other,
    }
}

fn value(
    parts: &Parts,
    kind: Kind,
    shown: Shown,
    shared: &Shared,
    walk: &mut Walk,
) -> Result<Stored> {
    let text = |walk: &mut Walk, text: &str| {
        let (start, end) = walk.row.keep(text)?;
        Ok::<_, Error>(Stored::Text(start, end))
    };
    // A cell without a value is blank, unless a formula should have given it one. Text can be
    // empty; a number cannot.
    let none = !parts.valued || (parts.value.is_empty() && !matches!(kind, Kind::Text));
    if kind == Kind::Inline {
        return if parts.valued { text(walk, &parts.inline) } else { Ok(Stored::Empty) };
    }
    if none {
        let calculated = parts.formula && !walk.formulas();
        return Ok(if calculated { Stored::Bad(NO_RESULT) } else { Stored::Empty });
    }
    if !walk.values {
        return Ok(Stored::Blank);
    }
    let value = parts.value.as_str();
    Ok(match kind {
        Kind::Number => cell::number(value, shown, shared.is_1904),
        Kind::Shared => {
            let index = value.trim().parse().ok().and_then(|i| shared.strings.get(i));
            text(walk, index.ok_or_else(|| damaged("a text is missing"))?)?
        }
        Kind::Text => {
            let mut plain = String::new();
            unescape(value, &mut plain);
            text(walk, &plain)?
        }
        Kind::Bool => match value.trim() {
            "1" | "true" => Stored::Bool(true),
            "0" | "false" => Stored::Bool(false),
            _ => return Err(damaged("a true or false cell")),
        },
        Kind::Error => walk.row.error(value, walk.config)?,
        Kind::Date => cell::iso_moment(value).map_or_else(Stored::Bad, Stored::Moment),
        Kind::Inline => unreachable!("handled above"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn references() {
        assert_eq!(column("A1"), Some((0, 1)));
        assert_eq!(column("XFD1048576"), Some((16_383, 3)));
        assert_eq!(column("1"), None);
        assert_eq!(column("AAAA1"), None);
        let got = area("'it''s'!$B$2:$C$9", "it's").unwrap();
        assert_eq!(got, Area { rows: (1, 8), columns: (1, 2) });
        assert_eq!(area("Sheet1!$A$1:$B$2", "Other"), None);
        assert_eq!(area("Sheet1!$B$2:$A$1", "Sheet1"), None);
        assert_eq!(resolve("xl/workbook.xml", "worksheets/s.xml"), "xl/worksheets/s.xml");
        assert_eq!(resolve("xl/workbook.xml", "/xl/s.xml"), "xl/s.xml");
        assert_eq!(resolve("xl/a/b.xml", "../s.xml"), "xl/s.xml");
    }

    #[test]
    fn escaped_characters() {
        let read = |text| {
            let mut out = String::new();
            unescape(text, &mut out);
            out
        };
        assert_eq!(read("a_x0001_b_x005F_x0041_"), "a\u{1}b_x0041_");
        assert_eq!(read("_xD83D__xDE00_ _xD83D_ _x41_ _xzzzz_"), "😀 \u{fffd} _x41_ _xzzzz_");
    }
}
