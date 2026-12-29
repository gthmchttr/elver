//! Writing OpenDocument workbooks: one sheet, as LibreOffice holds it.
//!
//! An `.ods` file is a zip whose first part is the `mimetype`, stored uncompressed, then
//! `content.xml` with the sheet in it. It is written here, as the Excel workbook is, rather
//! than by a library, because the libraries drop empty text cells, and empty text is not
//! null — and because the `zip` part is already here, so no new dependency comes with it.
//!
//! Where Excel holds a date or time as a serial number with a format, OpenDocument holds the
//! ISO date or duration itself, so a date before 1900 and a timestamp's microsecond are held
//! exactly. Numbers are doubles in both, so what a double cannot hold is text in both, as
//! [`crate::sink`] describes. Text is spelled as OpenDocument spells it: spaces as `text:s`,
//! a tab as `text:tab`, a line ending as `text:line-break`, so that leading, trailing and
//! repeated spaces survive. Control characters other than those have no spelling in XML, and
//! are refused by the sink rather than changed.

use crate::cell;
use crate::config::Write as Settings;
use crate::sink::{number_text, zip_failed, OutCell, Styled};
use elver_files::value::{civil, DAY};
use elver_sdk::{Error, Result};
use std::io::Write as _;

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

/// The workbook itself: a zip of the parts LibreOffice and Excel need.
pub fn workbook(write: &Settings, names: &[String], rows: &[Vec<OutCell>]) -> Result<Vec<u8>> {
    let content = content_xml(write, names, rows);
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(vec![]));
    // The mimetype comes first and uncompressed, so the file can be told from its first bytes.
    let stored =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    zip.start_file("mimetype", stored).map_err(zip_failed)?;
    zip.write_all(b"application/vnd.oasis.opendocument.spreadsheet").map_err(Error::from)?;
    let deflated = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    let mut part = |name: &str, content: &str| -> Result<()> {
        zip.start_file(name, deflated).map_err(zip_failed)?;
        zip.write_all(content.as_bytes()).map_err(Error::from)?;
        Ok(())
    };
    part("META-INF/manifest.xml", MANIFEST)?;
    part("content.xml", &content)?;
    part("styles.xml", STYLES)?;
    part("meta.xml", META)?;
    Ok(zip.finish().map_err(zip_failed)?.into_inner())
}

const MANIFEST: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0" manifest:version="1.2"><manifest:file-entry manifest:full-path="/" manifest:media-type="application/vnd.oasis.opendocument.spreadsheet"/><manifest:file-entry manifest:full-path="content.xml" manifest:media-type="text/xml"/><manifest:file-entry manifest:full-path="styles.xml" manifest:media-type="text/xml"/><manifest:file-entry manifest:full-path="meta.xml" manifest:media-type="text/xml"/></manifest:manifest>"#;

const STYLES: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<office:document-styles xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" office:version="1.2"><office:styles/></office:document-styles>"#;

const META: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<office:document-meta xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" xmlns:meta="urn:oasis:names:tc:opendocument:xmlns:meta:1.0" office:version="1.2"><office:meta><meta:generator>elver</meta:generator></office:meta></office:document-meta>"#;

fn content_xml(write: &Settings, names: &[String], rows: &[Vec<OutCell>]) -> String {
    let mut out = String::with_capacity(2048 + rows.len() * names.len().max(1) * 48);
    out += r#"<?xml version="1.0" encoding="UTF-8"?>"#;
    out += concat!(
        r#"<office:document-content"#,
        r#" xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0""#,
        r#" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0""#,
        r#" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0""#,
        r#" xmlns:number="urn:oasis:names:tc:opendocument:xmlns:datastyle:1.0""#,
        r#" xmlns:style="urn:oasis:names:tc:opendocument:xmlns:style:1.0""#,
        r#" office:version="1.2">"#
    );
    out += &automatic_styles(rows);
    out += r#"<office:body><office:spreadsheet>"#;
    out += &format!(r#"<table:table table:name="{}">"#, escape(&write.sheet));
    if write.header {
        out += "<table:table-row>";
        for name in names {
            out += &text_cell(name);
        }
        out += "</table:table-row>";
    }
    for row in rows {
        out += "<table:table-row>";
        for cell in row {
            out += &cell_xml(cell);
        }
        out += "</table:table-row>";
    }
    out += "</table:table></office:spreadsheet></office:body></office:document-content>";
    out
}

/// The number formats used, as a data style and a cell style that names it, so a date is
/// shown as a date and a decimal with its places. The values are in the cells themselves;
/// these only say how they look.
fn automatic_styles(rows: &[Vec<OutCell>]) -> String {
    let mut places: Vec<u8> = vec![];
    let (mut date, mut time, mut timestamp) = (false, false, false);
    for row in rows {
        for cell in row {
            match cell {
                OutCell::Styled(Styled::Date(_)) => date = true,
                OutCell::Styled(Styled::Time(_)) => time = true,
                OutCell::Styled(Styled::Timestamp(_)) => timestamp = true,
                OutCell::Styled(Styled::Places(_, p)) if !places.contains(p) => places.push(*p),
                _ => {}
            }
        }
    }
    if !date && !time && !timestamp && places.is_empty() {
        return String::new();
    }
    let day = r#"<number:year number:style="long"/><number:text>-</number:text><number:month number:style="long"/><number:text>-</number:text><number:day number:style="long"/>"#;
    let clock = r#"<number:hours number:style="long"/><number:text>:</number:text><number:minutes number:style="long"/><number:text>:</number:text><number:seconds number:style="long" number:decimal-places="6"/>"#;
    let mut out = String::from("<office:automatic-styles>");
    let cell_style = |out: &mut String, name: &str, format: &str| {
        out.push_str(&format!(
            r#"<style:style style:name="{name}" style:family="table-cell" style:data-style-name="{format}"/>"#
        ));
    };
    if date {
        out += &format!(
            r#"<number:date-style style:name="elverDateFormat">{day}</number:date-style>"#
        );
        cell_style(&mut out, "elverDate", "elverDateFormat");
    }
    if time {
        out += &format!(
            r#"<number:time-style style:name="elverTimeFormat">{clock}</number:time-style>"#
        );
        cell_style(&mut out, "elverTime", "elverTimeFormat");
    }
    if timestamp {
        out += &format!(
            r#"<number:date-style style:name="elverTimestampFormat">{day}<number:text> </number:text>{clock}</number:date-style>"#
        );
        cell_style(&mut out, "elverTimestamp", "elverTimestampFormat");
    }
    for p in places {
        out += &format!(
            r#"<number:number-style style:name="elverPlaces{p}Format"><number:number number:decimal-places="{p}" number:min-integer-digits="1"/></number:number-style>"#
        );
        cell_style(&mut out, &format!("elverPlaces{p}"), &format!("elverPlaces{p}Format"));
    }
    out += "</office:automatic-styles>";
    out
}

fn cell_xml(cell: &OutCell) -> String {
    match cell {
        OutCell::Empty => "<table:table-cell/>".into(),
        OutCell::Bool(v) => format!(
            r#"<table:table-cell office:value-type="boolean" office:boolean-value="{v}"><text:p>{}</text:p></table:table-cell>"#,
            if *v { "TRUE" } else { "FALSE" }
        ),
        OutCell::Number(v) => number_cell(*v, None),
        OutCell::Styled(Styled::Places(v, places)) => {
            number_cell(*v, Some(&format!("elverPlaces{places}")))
        }
        OutCell::Styled(Styled::Date(days)) => {
            let shown = cell::shown_date(*days);
            format!(
                r#"<table:table-cell table:style-name="elverDate" office:value-type="date" office:date-value="{shown}"><text:p>{shown}</text:p></table:table-cell>"#
            )
        }
        OutCell::Styled(Styled::Timestamp(micros)) => {
            let days = micros.div_euclid(DAY);
            let clock = micros.rem_euclid(DAY);
            let value = format!("{}T{}", cell::shown_date(days), cell::shown_time(clock));
            let shown = format!("{} {}", cell::shown_date(days), cell::shown_time(clock));
            format!(
                r#"<table:table-cell table:style-name="elverTimestamp" office:value-type="date" office:date-value="{value}"><text:p>{shown}</text:p></table:table-cell>"#
            )
        }
        OutCell::Styled(Styled::Time(micros)) => {
            format!(
                r#"<table:table-cell table:style-name="elverTime" office:value-type="time" office:time-value="{}"><text:p>{}</text:p></table:table-cell>"#,
                duration(*micros),
                if *micros < 0 {
                    format!("-{}", cell::shown_time(-micros))
                } else {
                    cell::shown_time(*micros)
                }
            )
        }
        OutCell::Text(v) => text_cell(v),
    }
}

fn number_cell(v: f64, style: Option<&str>) -> String {
    let style = style.map_or(String::new(), |s| format!(r#" table:style-name="{s}""#));
    format!(
        r#"<table:table-cell{style} office:value-type="float" office:value="{}"><text:p>{}</text:p></table:table-cell>"#,
        number_text(v),
        cell::shown_number(v)
    )
}

/// A text cell. Its content is the value, spelled so that spaces, tabs and line endings
/// survive: a space is `text:s`, a tab `text:tab`, a line ending `text:line-break`. Empty
/// text is a cell with an empty paragraph, which is not an empty cell.
fn text_cell(value: &str) -> String {
    format!(
        r#"<table:table-cell office:value-type="string"><text:p>{}</text:p></table:table-cell>"#,
        text_content(value)
    )
}

fn text_content(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            ' ' => {
                let mut count = 1;
                while chars.peek() == Some(&' ') {
                    chars.next();
                    count += 1;
                }
                if count == 1 {
                    out += "<text:s/>";
                } else {
                    out += &format!(r#"<text:s text:c="{count}"/>"#);
                }
            }
            '\t' => out += "<text:tab/>",
            '\n' => out += "<text:line-break/>",
            '\r' => out += "&#13;",
            '&' => out += "&amp;",
            '<' => out += "&lt;",
            '>' => out += "&gt;",
            c => out.push(c),
        }
    }
    out
}

/// A time of day as OpenDocument holds it: a duration, like `PT10H30M0.123456S`.
fn duration(micros: i64) -> String {
    let (sign, micros) = if micros < 0 { ("-", -micros) } else { ("", micros) };
    let seconds = micros / 1_000_000;
    let part = micros % 1_000_000;
    let fraction = if part > 0 { format!(".{part:06}") } else { String::new() };
    format!("{sign}PT{}H{}M{}{fraction}S", seconds / 3600, seconds / 60 % 60, seconds % 60)
}

/// XML attribute text.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out += "&amp;",
            '<' => out += "&lt;",
            '>' => out += "&gt;",
            '"' => out += "&quot;",
            '\'' => out += "&apos;",
            c => out.push(c),
        }
    }
    out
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
        assert_eq!(duration(-5_400_000_000), "-PT1H30M0S");
    }

    #[test]
    fn text_is_spelled_so_it_survives() {
        assert_eq!(text_content(""), "");
        assert_eq!(text_content("a b"), "a<text:s/>b");
        assert_eq!(text_content("  a  "), "<text:s text:c=\"2\"/>a<text:s text:c=\"2\"/>");
        assert_eq!(text_content("a\tb\nc\rd"), "a<text:tab/>b<text:line-break/>c&#13;d");
        assert_eq!(text_content("a & <b>"), "a<text:s/>&amp;<text:s/>&lt;b&gt;");
        assert!(unholdable('\u{1}'));
        assert!(unholdable('\u{fffe}'));
        assert!(!unholdable('\t'));
        assert!(!unholdable('\n'));
        assert!(!unholdable('é'));
    }
}
