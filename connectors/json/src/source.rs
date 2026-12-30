//! Reading JSON: which columns there are, and values as exactly what they say.

use crate::config::{Read, ENDINGS};
use crate::input::{geojson_records, records, Place, Record, Wrong};
use elver_files::cursor::Key;
use elver_files::escape::unescape;
use elver_files::input::{bad, preamble, Head, Part};
use elver_files::json::parse::{usual, Issue, Kind};
use elver_files::json::Seen;
use elver_files::keys::Keys;
use elver_files::lines;
use elver_files::source::{self, At, Format, Looked, Opened};
use elver_files::value::{Bad, Reader};
use elver_sdk::protocol::Field;
use elver_sdk::rows::Column;
use elver_sdk::{Cancel, Result};
use std::ops::ControlFlow::{Break, Continue};
use std::ops::Range;

#[derive(Clone)]
pub struct Json {
    pub config: Read,
}

impl source::Row for Record<'_> {
    #[inline]
    fn wrong(&self, all: bool) -> Option<String> {
        Some(match self.wrong.as_ref()? {
            Wrong::Syntax(why) => format!("not valid JSON: {why}"),
            Wrong::Issue(Issue::NotAnObject) => "not an object, so it has no columns".into(),
            Wrong::Issue(Issue::Twice(key)) => format!("the key {key:?} is there twice"),
            Wrong::Issue(Issue::Unknown(key)) if all => format!(
                "the key {key:?} was not in the first rows, so there is no column for it; set its \
                 type in types, or a higher sample_rows"
            ),
            Wrong::Issue(Issue::Unknown(_)) => return None,
            Wrong::Geo(why) => why.clone(),
        })
    }

    fn place(&self, part: &Part) -> Result<At> {
        let (unit, n) = match self.place {
            Place::Line(line) => ("line", part.line(line)?),
            Place::Record(n) => ("record", n),
        };
        Ok(At { unit, first: n, last: n })
    }

    fn raw(&self) -> &[u8] {
        self.raw
    }

    fn pick(&self, columns: &[(usize, &str)]) -> Vec<u8> {
        let mut out = b"{".to_vec();
        for (i, name) in columns {
            let value = &self.values[*i];
            if value.kind == Kind::Missing {
                continue;
            }
            if out.len() > 1 {
                out.push(b',');
            }
            out.extend(serde_json::Value::from(*name).to_string().bytes());
            out.push(b':');
            let quote = usize::from(matches!(value.kind, Kind::Text { .. }));
            out.extend(&self.doc.buf[value.start as usize - quote..value.end as usize + quote]);
        }
        out.push(b'}');
        out
    }

    #[inline]
    fn read(
        &self,
        column: usize,
        reader: &Reader,
        scratch: &mut Vec<u8>,
        out: &mut Column,
    ) -> Result<(), Bad> {
        self.doc.read(&self.values[column], reader, scratch, out)
    }

    fn key<'a>(
        &'a self,
        column: usize,
        reader: &Reader,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<Key<'a>>, Bad> {
        let value = &self.values[column];
        let bytes = &self.doc.buf[value.start as usize..value.end as usize];
        let bytes = match value.kind {
            Kind::Missing | Kind::Null => return Ok(None),
            Kind::Text { escaped: true } => {
                unescape(bytes, scratch)?;
                scratch
            }
            _ => bytes,
        };
        Key::parse(reader, bytes).map(Some)
    }
}

impl Json {
    fn keys(&self, columns: &[Field]) -> Keys {
        let mut keys = Keys::new(usual);
        for c in columns {
            keys.add(&c.name);
        }
        keys
    }
}

impl Format for Json {
    const NAME: &'static str = "JSON";
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = false;
    const RAW: &'static str = "json";
    type Guess = Seen;
    type Row<'a> = Record<'a>;

    fn look(&self, file: &Opened, sample: u64, cancel: &Cancel) -> Result<Looked<Seen>> {
        let name = &file.entry.name;
        let head = preamble(&file.after(Head::default()), 0).map_err(|e| e.context(name))?;
        let part = file.after(head);
        let mut keys = Keys::growing(usual);
        let mut seen: Vec<Seen> = vec![];
        let (mut rows, mut last, mut counted) = (0, 0, true);
        let (mut first_wrong, mut good) = (None, false);
        let mut scratch = vec![];
        let geojson = self.config.geojson(name);
        if geojson && !self.config.records.is_empty() {
            return Err(elver_sdk::Error::config(
                "records and a .geojson file cannot be set together; GeoJSON features are the \
                 records, or set format: json",
            ));
        }
        let mut look = |record: &Record, _: &Keys| {
            if rows >= sample {
                counted = false;
                return Ok(Break(()));
            }
            rows += 1;
            last = record.until;
            // Wrong rows are reported when they are read.
            if let Some(why) = source::Row::wrong(record, true) {
                if first_wrong.is_none() {
                    first_wrong = Some({
                        let at = source::Row::place(record, &part)?;
                        format!("{} {}: {why}", at.unit, at.first)
                    });
                }
                return Ok(Continue(()));
            }
            good = true;
            seen.resize_with(record.values.len(), Seen::default);
            let values = seen.iter_mut().zip(record.values);
            values.for_each(|(s, v)| s.add(record.doc.buf, v, &mut scratch));
            Ok(Continue(()))
        };
        let whole = if geojson {
            geojson_records(&part, &self.config.geometry, &mut keys, cancel, &mut look)?
        } else {
            records(&part, &self.config.records, self.config.list(), &mut keys, cancel, &mut look)?
        };
        if let Some(why) = first_wrong.filter(|_| !good) {
            let hint = if whole {
                ""
            } else {
                "; a file has one object on each line, or a list of objects. If the list is inside \
                 an object, set records to the keys that lead to it, like data.items"
            };
            return Err(bad(format!("{name}, {why}{hint}")));
        }
        if !counted {
            rows = file.estimate(rows, last);
        }
        let mut names = keys.names().to_vec();
        names.truncate(seen.len());
        let columns = (rows > 0).then(|| names.into_iter().zip(seen).collect());
        Ok(Looked { head, columns, rows, whole })
    }

    fn split(
        &self,
        file: &Opened,
        range: Range<u64>,
        pieces: u64,
        cancel: &Cancel,
    ) -> Result<Vec<Range<u64>>> {
        if self.config.geojson(&file.entry.name) {
            // A collection is read from start to end, as a list is.
            return Ok(vec![range]);
        }
        lines::cut(&file.after(Head { bytes: range.start, lines: 0 }), pieces, cancel)
    }

    fn rows(
        &self,
        part: &Part,
        _: usize,
        columns: &[Field],
        cancel: &Cancel,
        mut each: impl FnMut(&Record<'_>) -> Result<()>,
    ) -> Result<()> {
        let mut keys = self.keys(columns);
        if self.config.geojson(&part.name) {
            geojson_records(part, &self.config.geometry, &mut keys, cancel, |record, _| {
                each(record)?;
                Ok(Continue(()))
            })?;
        } else {
            records(
                part,
                &self.config.records,
                self.config.list(),
                &mut keys,
                cancel,
                |record, _| {
                    each(record)?;
                    Ok(Continue(()))
                },
            )?;
        }
        Ok(())
    }
}
