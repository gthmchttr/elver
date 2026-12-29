//! OpenDocument workbooks, `.ods`: reading and writing.
//!
//! An `.ods` file is a zip with `content.xml`, which has all sheets. Where Excel holds a date or
//! time as a serial number with a format, OpenDocument holds the ISO date or duration itself, so
//! a date before 1900 and a timestamp's microsecond are held exactly. Numbers are doubles in
//! both. Text is spelled as OpenDocument spells it: spaces as `text:s`, a tab as `text:tab`, a
//! line ending as `text:line-break`, so that leading, trailing and repeated spaces survive.

use crate::cell::{self, Shown};
use crate::config::{MAX_COLUMNS, MAX_ROWS};
use crate::package::{ahead, attribute, Ahead, Package};
use crate::sheet::{bad_data, choose, password, Area, Listed, Stored, Walk, NO_RESULT};
use crate::sink::Value;
use crate::xlsx::{column, TABLE};
use crate::xml::{self, Event, Tag, Xml};
use elver_files::value::{civil, DAY};
use elver_sdk::{Error, Result};
use std::collections::HashSet;
use std::io::{Read, Write as _};

fn damaged(what: &str) -> Error {
    bad_data(format!("the workbook is damaged: {what}"))
}

/// The styles of sheets that are not shown.
#[derive(Default)]
struct Hidden {
    styles: HashSet<String>,
    style: String,
}

impl Hidden {
    fn see(&mut self, tag: &Tag<'_>) -> Result<()> {
        match tag.local() {
            "style" => self.style = tag.attribute("style:name")?.unwrap_or_default().into(),
            "table-properties" if tag.attribute("table:display")?.as_deref() == Some("false") => {
                self.styles.insert(self.style.clone());
            }
            _ => {}
        }
        Ok(())
    }

    fn sheet(&self, tag: &Tag<'_>) -> Result<Listed> {
        let style = tag.attribute("table:style-name")?;
        Ok(Listed {
            name: attribute(tag, "table:name")?,
            visible: !style.is_some_and(|s| self.styles.contains(&*s)),
            worksheet: true,
        })
    }
}

/// Calls `then` with the sheets of the workbook.
fn content<T>(package: &mut Package, then: impl FnOnce(Xml<Ahead>) -> Result<T>) -> Result<T> {
    let part = package.stream("content.xml")?;
    let part = part.ok_or_else(|| {
        bad_data("not a readable OpenDocument workbook: it has no content.xml".into())
    })?;
    ahead(part, |part| then(Xml::new(part)))
}

/// All sheets, without reading them.
fn sheets(package: &mut Package) -> Result<Vec<Listed>> {
    content(package, |mut xml| {
        let (mut hidden, mut out) = (Hidden::default(), vec![]);
        loop {
            match xml.next()? {
                Event::Start(tag) if tag.name == "table:table" => {
                    out.push(hidden.sheet(&tag)?);
                    xml.skip()?;
                }
                Event::Start(tag) => hidden.see(&tag)?,
                Event::Eof => return Ok(out),
                _ => {}
            }
        }
    })
}

pub fn walk(bytes: &[u8], walk: &mut Walk) -> Result<Option<Area>> {
    let mut package = Package::open(bytes, "OpenDocument")?;
    let mut encrypted = false;
    package.each_tag("META-INF/manifest.xml", |event, _| {
        if let Event::Start(tag) = event {
            encrypted |= tag.local() == "encryption-data";
        }
        Ok(())
    })?;
    if encrypted {
        return Err(password());
    }
    // The first visible sheet is read as soon as it is met. A name, or a workbook with all
    // sheets hidden, takes a look at all of them first.
    let wanted = walk.config.sheet.clone();
    let wanted = match wanted {
        Some(name) => {
            let all = sheets(&mut package)?;
            choose(&all, Some(&name))?;
            Some(name)
        }
        None => None,
    };
    if let Some(area) = sheet(&mut package, wanted.as_deref(), walk)? {
        return Ok(area);
    }
    let all = sheets(&mut package)?;
    let first = all[choose(&all, None)?].name.clone();
    sheet(&mut package, Some(&first), walk)?.ok_or_else(|| damaged("a sheet is missing"))
}

/// Reads the sheet of this name, or the first visible one. `None` if there is none such. The
/// marked area of the table comes after the sheets.
fn sheet(
    package: &mut Package,
    wanted: Option<&str>,
    walk: &mut Walk,
) -> Result<Option<Option<Area>>> {
    content(package, |mut xml| {
        let mut hidden = Hidden::default();
        let mut found = None;
        let mut area = None;
        loop {
            match xml.next()? {
                Event::Start(tag) if tag.name == "table:table" => {
                    let listed = hidden.sheet(&tag)?;
                    let it = found.is_none()
                        && wanted.map_or(listed.visible, |wanted| wanted == listed.name);
                    if it {
                        found = Some(listed.name);
                        rows(&mut xml, walk)?;
                    } else {
                        xml.skip()?;
                    }
                }
                Event::Start(tag) if tag.name == "table:named-range" => {
                    if tag.attribute("table:name")?.as_deref() == Some(TABLE) {
                        let range = tag.attribute("table:cell-range-address")?;
                        area =
                            range.as_deref().zip(found.as_deref()).and_then(|(r, s)| marked(r, s));
                    }
                }
                Event::Start(tag) => hidden.see(&tag)?,
                Event::Eof => return Ok(found.map(|_| area)),
                _ => {}
            }
        }
    })
}

/// The area of an address like `$'Sheet 1'.$A$1:.$C$5`, if it is in this sheet.
fn marked(range: &str, sheet: &str) -> Option<Area> {
    let range = range.replace('$', "");
    let (from, to) = range.rsplit_once(':')?;
    let (name, from) = from.rsplit_once('.')?;
    let quoted = name.strip_prefix('\'').and_then(|n| n.strip_suffix('\''));
    if quoted.map_or_else(|| name.to_string(), |n| n.replace("''", "'")) != sheet.replace('$', "") {
        return None;
    }
    let corner = |at: &str| {
        let (column, letters) = column(at)?;
        let row: u32 = at[letters..].parse().ok()?;
        Some((row.checked_sub(1)?, column))
    };
    let (from, to) = (corner(from)?, corner(to.rsplit_once('.')?.1)?);
    let inside = from.0 <= to.0 && from.1 <= to.1;
    (inside && u64::from(to.0) < MAX_ROWS && (to.1 as usize) < MAX_COLUMNS)
        .then_some(Area { rows: (from.0, to.0), columns: (from.1, to.1) })
}

fn repeated(tag: &Tag<'_>, name: &str) -> Result<u32> {
    match tag.attribute(name)? {
        Some(n) => n.parse().map_err(|_| damaged("a repeat count")),
        None => Ok(1),
    }
}

/// The rows of a table, up to its end.
fn rows<R: Read>(xml: &mut Xml<R>, walk: &mut Walk) -> Result<()> {
    // Rows may be inside groups.
    let (mut depth, mut row) = (0usize, 0u32);
    let mut parts = Parts::default();
    loop {
        match xml.next()? {
            Event::Start(tag) if tag.name == "table:table-row" => {
                let times = repeated(&tag, "table:number-rows-repeated")?;
                walk.row.clear();
                cells(xml, walk, &mut parts)?;
                if walk.row.cells.is_empty() {
                    row = row.saturating_add(times);
                } else {
                    for _ in 0..times {
                        walk.emit(row)?;
                        row += 1;
                    }
                }
            }
            Event::Start(_) => depth += 1,
            Event::End(_) if depth == 0 => return Ok(()),
            Event::End(_) => depth -= 1,
            Event::Text(_) => {}
            Event::Eof => return Err(damaged("the sheet ends in the middle")),
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Kind {
    #[default]
    None,
    Number,
    Date,
    Time,
    Bool,
    Text,
}

/// What a cell says it holds. Kept from cell to cell, so that its buffers are.
#[derive(Default)]
struct Parts {
    kind: Kind,
    value: String,
    valued: bool,
    formula: String,
    calculated: bool,
    error: bool,
    /// The paragraphs, and how many.
    text: String,
    paragraphs: usize,
}

impl Parts {
    fn attributes(&mut self, tag: &Tag<'_>) -> Result<u32> {
        (self.kind, self.valued, self.calculated, self.error) = (Kind::None, false, false, false);
        self.value.clear();
        self.formula.clear();
        self.text.clear();
        self.paragraphs = 0;
        let mut times = 1;
        for (name, value) in tag.attributes() {
            match name {
                "office:value-type" => {
                    self.kind = match value {
                        "float" | "percentage" | "currency" => Kind::Number,
                        "date" => Kind::Date,
                        "time" => Kind::Time,
                        "boolean" => Kind::Bool,
                        "string" => Kind::Text,
                        _ => Kind::None,
                    }
                }
                "office:value"
                | "office:date-value"
                | "office:time-value"
                | "office:boolean-value"
                | "office:string-value" => {
                    self.value.push_str(&xml::decode(value)?);
                    self.valued = true;
                }
                "table:formula" => {
                    self.formula.push_str(&xml::decode(value)?);
                    self.calculated = true;
                }
                "calcext:value-type" => self.error = value == "error",
                "table:number-columns-repeated" => {
                    times = value.parse().map_err(|_| damaged("a repeat count"))?;
                }
                _ => {}
            }
        }
        Ok(times)
    }

    /// Whether what is inside the cell matters. `values`: its value is wanted, and not only
    /// that it has one.
    fn needs_text(&self, values: bool) -> bool {
        match self.kind {
            Kind::None => true,
            Kind::Text => self.error || (values && !self.valued),
            _ => self.error,
        }
    }
}

fn cells<R: Read>(xml: &mut Xml<R>, walk: &mut Walk, parts: &mut Parts) -> Result<()> {
    let mut at = 0u32;
    loop {
        match xml.next()? {
            Event::Start(tag) if matches!(tag.local(), "table-cell" | "covered-table-cell") => {
                let times = parts.attributes(&tag)?;
                let covered = tag.local() == "covered-table-cell";
                if parts.needs_text(walk.values) {
                    paragraphs(xml, parts)?;
                } else {
                    // The attributes say all of it, and the text is only how it looks.
                    xml.skip_to(if covered {
                        "</table:covered-table-cell>"
                    } else {
                        "</table:table-cell>"
                    })?;
                }
                if let Some(stored) = stored(parts, walk)? {
                    // A repeated cell has its text kept once.
                    for _ in 0..times {
                        walk.row.push(at, stored)?;
                        at += 1;
                    }
                } else {
                    at = at.saturating_add(times);
                }
            }
            Event::Start(_) => xml.skip()?,
            Event::End(_) => return Ok(()),
            Event::Text(_) => {}
            Event::Eof => return Err(damaged("the sheet ends in the middle")),
        }
    }
}

/// The text of a cell, up to its end.
fn paragraphs<R: Read>(xml: &mut Xml<R>, parts: &mut Parts) -> Result<()> {
    let out = &mut parts.text;
    let mut depth = 0usize;
    loop {
        match xml.next()? {
            Event::Start(tag) => {
                match tag.name {
                    "text:p" if depth == 0 => {
                        if parts.paragraphs > 0 {
                            out.push('\n');
                        }
                        parts.paragraphs += 1;
                    }
                    // Comments and drawings, which are not the value of the cell.
                    _ if depth == 0 => {
                        xml.skip()?;
                        continue;
                    }
                    "text:s" => {
                        let spaces = repeated(&tag, "text:c")? as usize;
                        if spaces > 1 << 20 {
                            return Err(damaged("a text of too many spaces"));
                        }
                        out.extend(std::iter::repeat_n(' ', spaces));
                    }
                    "text:tab" => out.push('\t'),
                    "text:line-break" => out.push('\n'),
                    "office:annotation" => {
                        xml.skip()?;
                        continue;
                    }
                    _ => {}
                }
                depth += 1;
            }
            Event::End(_) if depth == 0 => return Ok(()),
            Event::End(_) => depth -= 1,
            Event::Text(text) if depth > 0 => out.push_str(&text),
            Event::Text(_) => {}
            Event::Eof => return Err(damaged("the sheet ends in the middle")),
        }
        if out.len() > 16 << 20 {
            return Err(damaged("a text of more than 16 MB"));
        }
    }
}

/// `None` for a blank cell.
fn stored(parts: &Parts, walk: &mut Walk) -> Result<Option<Stored>> {
    let formula = parts.calculated.then_some(parts.formula.as_str());
    if let Some(formula) = formula.filter(|_| walk.formulas() && !parts.error) {
        return walk.row.formula(formula).map(Some);
    }
    if parts.error {
        return walk.row.error(&parts.text, walk.config).map(Some);
    }
    // A formula that gave empty text has an empty paragraph and no type.
    let untyped = parts.paragraphs > 0 && (formula.is_some() || !parts.text.is_empty());
    let blank = parts.kind == Kind::None && !untyped && formula.is_none();
    if blank {
        return Ok(None);
    }
    if !walk.values {
        return Ok(Some(Stored::Blank));
    }
    let value = parts.value.as_str();
    let mut keep = |text: &str| walk.row.keep(text).map(|(start, end)| Stored::Text(start, end));
    Ok(Some(match parts.kind {
        Kind::Number => cell::number(value, Shown::Number, false),
        Kind::Date => cell::iso_moment(value).map_or_else(Stored::Bad, Stored::Moment),
        Kind::Time => cell::iso_duration(value).map_or_else(Stored::Bad, Stored::Moment),
        Kind::Bool => match value {
            "true" => Stored::Bool(true),
            "false" => Stored::Bool(false),
            _ => return Err(damaged("a true or false cell")),
        },
        Kind::Text => keep(if parts.valued { value } else { &parts.text })?,
        Kind::None if untyped => keep(&parts.text)?,
        Kind::None => Stored::Bad(NO_RESULT),
    }))
}

/// Whether OpenDocument holds this day as a date cell: the ISO date it spells runs from year
/// 0000 to 9999. Outside that, the sink writes the text that reads back to it.
pub fn holds_date(days: i64) -> bool {
    (0..=9999).contains(&civil(days).0)
}

/// A character XML cannot hold, and so an OpenDocument cell cannot either. Tab and the line
/// endings are held, spelled as elements or as a character reference.
pub fn unholdable(c: char) -> bool {
    (c as u32) < 0x20 && !matches!(c, '\t' | '\n' | '\r') || matches!(c as u32, 0xFFFE | 0xFFFF)
}

/// The parts of a written workbook besides `content.xml`, which the sink writes row by row.
pub const MIMETYPE: &str = "application/vnd.oasis.opendocument.spreadsheet";
pub const MANIFEST: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0" manifest:version="1.2"><manifest:file-entry manifest:full-path="/" manifest:media-type="application/vnd.oasis.opendocument.spreadsheet"/><manifest:file-entry manifest:full-path="content.xml" manifest:media-type="text/xml"/></manifest:manifest>"#;

/// `content.xml` up to the first row. The styles show dates as dates and decimals with their
/// places.
pub fn prologue(sheet: &str) -> String {
    let day = r#"<number:year number:style="long"/><number:text>-</number:text><number:month number:style="long"/><number:text>-</number:text><number:day number:style="long"/>"#;
    let clock = r#"<number:hours number:style="long"/><number:text>:</number:text><number:minutes number:style="long"/><number:text>:</number:text><number:seconds number:style="long" number:decimal-places="3"/>"#;
    let mut out = String::from(concat!(
        r#"<?xml version="1.0" encoding="UTF-8"?><office:document-content"#,
        r#" xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0""#,
        r#" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0""#,
        r#" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0""#,
        r#" xmlns:number="urn:oasis:names:tc:opendocument:xmlns:datastyle:1.0""#,
        r#" xmlns:style="urn:oasis:names:tc:opendocument:xmlns:style:1.0""#,
        r#" office:version="1.2"><office:automatic-styles>"#
    ));
    let mut style = |name: &str, format: String| {
        out += &format;
        out += &format!(
            r#"<style:style style:name="{name}" style:family="table-cell" style:data-style-name="{name}F"/>"#
        );
    };
    style("date", format!(r#"<number:date-style style:name="dateF">{day}</number:date-style>"#));
    style("time", format!(r#"<number:time-style style:name="timeF">{clock}</number:time-style>"#));
    style(
        "stamp",
        format!(
            r#"<number:date-style style:name="stampF">{day}<number:text> </number:text>{clock}</number:date-style>"#
        ),
    );
    for p in 0..=30 {
        style(
            &format!("p{p}"),
            format!(
                r#"<number:number-style style:name="p{p}F"><number:number number:decimal-places="{p}" number:min-integer-digits="1"/></number:number-style>"#
            ),
        );
    }
    out += r#"</office:automatic-styles><office:body><office:spreadsheet>"#;
    out += &format!(r#"<table:table table:name="{}">"#, attribute_text(sheet));
    out
}

/// The rest of `content.xml`. `area` is where the table is, if blank cells are at its edges.
pub fn epilogue(sheet: &str, area: Option<(u64, &str)>) -> String {
    let mut out = String::from("</table:table>");
    if let Some((rows, last_column)) = area {
        let sheet = attribute_text(&sheet.replace('\'', "''"));
        out += &format!(
            r#"<table:named-expressions><table:named-range table:name="{TABLE}" table:base-cell-address="$&apos;{sheet}&apos;.$A$1" table:cell-range-address="$&apos;{sheet}&apos;.$A$1:.${last_column}${rows}"/></table:named-expressions>"#
        );
    }
    out += "</office:spreadsheet></office:body></office:document-content>";
    out
}

pub fn write_cell(out: &mut Vec<u8>, value: &Value<'_>) {
    let typed = |out: &mut Vec<u8>,
                 style: &str,
                 kind: &str,
                 attribute: &str,
                 value: &str,
                 shown: &str| {
        // Writing to a Vec cannot fail.
        _ = write!(
            out,
            r#"<table:table-cell{style} office:value-type="{kind}" office:{attribute}="{value}"><text:p>{shown}</text:p></table:table-cell>"#
        );
    };
    match value {
        Value::Empty => out.extend_from_slice(b"<table:table-cell/>"),
        Value::Bool(v) => {
            let shown = if *v { "TRUE" } else { "FALSE" };
            typed(out, "", "boolean", "boolean-value", &v.to_string(), shown);
        }
        Value::Int(v) => {
            let v = v.to_string();
            typed(out, "", "float", "value", &v, &v);
        }
        Value::Number(v, places) => {
            let v = cell::shown_number(*v);
            let style = places.map_or(String::new(), |p| format!(r#" table:style-name="p{p}""#));
            typed(out, &style, "float", "value", &v, &v);
        }
        Value::Date(days) => {
            let shown = cell::shown_date(*days);
            typed(out, r#" table:style-name="date""#, "date", "date-value", &shown, &shown);
        }
        // Only for `.xlsx`.
        Value::Serial(_) => {}
        Value::Timestamp(micros) => {
            let day = cell::shown_date(micros.div_euclid(DAY));
            let time = cell::shown_time(micros.rem_euclid(DAY));
            let style = r#" table:style-name="stamp""#;
            let (value, shown) = (format!("{day}T{time}"), format!("{day} {time}"));
            typed(out, style, "date", "date-value", &value, &shown);
        }
        Value::Time(micros) => {
            let style = r#" table:style-name="time""#;
            let shown = cell::shown_time(*micros);
            typed(out, style, "time", "time-value", &duration(*micros), &shown);
        }
        Value::Text(v) => {
            out.extend_from_slice(br#"<table:table-cell office:value-type="string"><text:p>"#);
            text_content(v, out);
            out.extend_from_slice(b"</text:p></table:table-cell>");
        }
    }
}

/// Text, spelled so that spaces, tabs and line endings survive.
fn text_content(value: &str, out: &mut Vec<u8>) {
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b' ' => {
                let count = bytes[i..].iter().take_while(|b| **b == b' ').count();
                if count == 1 {
                    out.extend_from_slice(b"<text:s/>");
                } else {
                    _ = write!(out, r#"<text:s text:c="{count}"/>"#);
                }
                i += count;
                continue;
            }
            b'\t' => out.extend_from_slice(b"<text:tab/>"),
            b'\n' => out.extend_from_slice(b"<text:line-break/>"),
            b'\r' => out.extend_from_slice(b"&#13;"),
            b'&' => out.extend_from_slice(b"&amp;"),
            b'<' => out.extend_from_slice(b"&lt;"),
            b'>' => out.extend_from_slice(b"&gt;"),
            b => out.push(b),
        }
        i += 1;
    }
}

/// A time of day as OpenDocument holds it: a duration, like `PT10H30M0.123456S`.
fn duration(micros: i64) -> String {
    let seconds = micros / 1_000_000;
    let part = micros % 1_000_000;
    let fraction = if part > 0 { format!(".{part:06}") } else { String::new() };
    format!("PT{}H{}M{}{fraction}S", seconds / 3600, seconds / 60 % 60, seconds % 60)
}

fn attribute_text(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('"', "&quot;").replace('\'', "&apos;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_and_durations_are_spelled() {
        assert!(holds_date(0));
        assert!(holds_date(-719_528)); // 0000-01-01
        assert!(!holds_date(-719_529)); // the year before
        assert!(holds_date(2_932_896)); // 9999-12-31
        assert!(!holds_date(2_932_897));
        assert_eq!(duration(0), "PT0H0M0S");
        assert_eq!(duration(37_800_123_456), "PT10H30M0.123456S");
        assert_eq!(duration(DAY), "PT24H0M0S");
    }

    #[test]
    fn text_is_spelled_so_it_survives() {
        let spelled = |text| {
            let mut out = vec![];
            text_content(text, &mut out);
            String::from_utf8(out).unwrap()
        };
        assert_eq!(spelled(""), "");
        assert_eq!(spelled("a b"), "a<text:s/>b");
        assert_eq!(spelled("  a  "), "<text:s text:c=\"2\"/>a<text:s text:c=\"2\"/>");
        assert_eq!(spelled("a\tb\nc\rd"), "a<text:tab/>b<text:line-break/>c&#13;d");
        assert_eq!(spelled("é & <b>"), "é<text:s/>&amp;<text:s/>&lt;b&gt;");
        assert!(unholdable('\u{1}'));
        assert!(unholdable('\u{fffe}'));
        assert!(!unholdable('\t'));
        assert!(!unholdable('é'));
    }

    #[test]
    fn marked_areas() {
        let area = marked("$'it''s'.$B$2:.$C$9", "it's").unwrap();
        assert_eq!(area, Area { rows: (1, 8), columns: (1, 2) });
        assert_eq!(marked("$S.$A$1:$S.$B$2", "S").unwrap().rows, (0, 1));
        assert_eq!(marked("$S.$A$1:.$B$2", "T"), None);
    }
}
