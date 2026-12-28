//! The command as a source.
//!
//! Opening a read runs each stream's command once and holds its whole output. That is what makes
//! the view consistent: partitions, retries and the cursor bounds all see the same bytes, and a
//! change made while the read is open is for the next read. It also means the output is held in
//! memory, so this is for commands whose output fits there. Discover runs the command too, since
//! only its output says what the columns are; check never does.
//!
//! Resuming is the program's own affair, with the connector carrying the position: it is given
//! as `{position}` and `ELVER_POSITION`, and the program writes the new one to the file named by
//! `ELVER_POSITION_OUT`. A program that writes no position leaves it where it was, so the same
//! rows are read again. Changes are rows carrying `_elver_deleted` and `_elver_seq` columns.

use crate::config::{stream_names, Read};
use crate::format::{parse, Table};
use crate::process::{check_program, run_source};
use elver_files::cursor::{self, Filter, Key};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::rows::Column;
use elver_sdk::{
    ByStream, Cancel, Error, ErrorClass, LaneWriter, Reject, Result, Snapshot, Source,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

pub struct CommandSource {
    reads: ByStream<Read>,
    /// Stream names from the shared settings, and from streams with settings of their own.
    names: Vec<String>,
}

impl CommandSource {
    pub fn new(reads: ByStream<Read>, names: Vec<String>) -> Self {
        Self { reads, names }
    }

    fn read_for(&self, stream: &StreamId) -> Result<&Read> {
        self.reads.of(stream)
    }

    fn all_reads(&self) -> Vec<&Read> {
        self.reads.iter().map(|(_, read)| read).collect()
    }
}

/// Runs one stream's command and parses its output.
fn run_stream(
    read: &Read,
    stream: &StreamId,
    position: &str,
    lower: &str,
    upper: &str,
    max_rows: Option<u64>,
    cancel: &Cancel,
) -> Result<(Table, Option<String>)> {
    let values: BTreeMap<&str, String> = [
        ("stream", stream.name.clone()),
        ("position", position.into()),
        ("lower", lower.into()),
        ("upper", upper.into()),
        ("max_rows", max_rows.map(|n| n.to_string()).unwrap_or_default()),
        ("mode", String::new()),
        ("run_id", String::new()),
        ("chunk", String::new()),
        ("rows", String::new()),
    ]
    .into_iter()
    .collect();
    let position_out = temp_path("position");
    let extra = [
        ("ELVER_POSITION_OUT", position_out.to_string_lossy().into_owned()),
        ("ELVER_FORMAT", read.program.format.name().into()),
    ];
    let outcome = run_source(&read.program, &values, &extra, cancel)?;
    let new_position = std::fs::read_to_string(&position_out).ok();
    let _ = std::fs::remove_file(&position_out);
    if !outcome.succeeded() {
        // A program that has lost the position says so, rather than quietly starting again.
        if outcome.diagnostics.lines().any(|line| line.trim() == "ELVER_POSITION_LOST") {
            let why = "the command says the saved position is lost; load everything again";
            return Err(Error::new(ErrorClass::PositionLost, why));
        }
        return Err(outcome.failure(&format!("the command for stream {:?}", stream.name)));
    }
    let table = parse(&outcome.stdout, read, &stream.name)?;
    Ok((table, new_position.map(|p| p.trim_end_matches(['\n', '\r']).to_string())))
}

fn temp_path(what: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Relaxed);
    std::env::temp_dir().join(format!("elver-command-{what}-{}-{n}", std::process::id()))
}

impl Source for CommandSource {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        // Validates the program is there and executable. It is not run: check has no side
        // effects, and running a command is all side effects.
        for read in self.all_reads() {
            check_program(&read.program)?;
        }
        Ok(())
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let mut out = Vec::with_capacity(self.names.len());
        for name in &self.names {
            let stream = StreamId { namespace: None, name: name.clone() };
            let read = self.read_for(&stream)?;
            // Only the output says what the columns are, so discover runs the command. It is
            // given no position: what it prints then is the whole stream, or its first page.
            let (table, _) = run_stream(read, &stream, "", "", "", None, cancel)?;
            out.push(StreamInfo {
                id: stream,
                est_rows: Some(table.rows.len() as u64),
                schema: table.schema,
                primary_key: table.key,
                est_bytes: None,
                filter: None,
            });
        }
        Ok(out)
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let (position, max_rows) = match &spec.mode {
            ReadMode::Table => (String::new(), None),
            ReadMode::Resume { position, max_rows } => {
                let position = match position {
                    None => String::new(),
                    Some(Value::String(text)) => text.clone(),
                    Some(_) => {
                        let why = "the saved position is not one this command wrote; load \
                                   everything again";
                        return Err(Error::new(ErrorClass::PositionLost, why));
                    }
                };
                (position, *max_rows)
            }
        };
        let mut streams = Vec::with_capacity(spec.streams.len());
        for open in &spec.streams {
            let read = self.read_for(&open.stream)?.clone();
            let (mut table, new_position) =
                run_stream(&read, &open.stream, &position, "", "", max_rows, cancel)?;
            let bounds = match &open.cursor {
                Some(cursor) => Some(bounds(&table, cursor)?),
                None => None,
            };
            // A command that ignored max_rows is cut here, and the position stays where it was:
            // advancing it would skip the rows that were cut. Such a command cannot make
            // progress in bounded steps, which is why max_rows is given to it.
            let mut more = false;
            let mut position_after = new_position;
            if let Some(max) = max_rows {
                if table.rows.len() as u64 > max {
                    table.rows.truncate(max as usize);
                    more = true;
                    position_after = None;
                } else if table.rows.len() as u64 == max && max > 0 {
                    more = true;
                }
            }
            streams.push(Open {
                id: open.stream.clone(),
                read,
                table: Mutex::new(table),
                bounds,
                position_before: position.clone(),
                position_after,
                more,
                planned: Mutex::new(None),
            });
        }
        Ok(Box::new(CommandSnapshot {
            streams,
            resumed: matches!(spec.mode, ReadMode::Resume { .. }),
        }))
    }
}

fn bounds(table: &Table, cursor: &str) -> Result<CursorBounds> {
    let at = table
        .schema
        .fields
        .iter()
        .position(|f| f.name == cursor)
        .ok_or_else(|| Error::config(format!("cursor column {cursor:?} does not exist")))?;
    let reader = &table.readers[at];
    cursor::usable(&reader.ty)?;
    let mut max = None;
    let mut has_nulls = false;
    for row in &table.rows {
        if row.bad.is_some() {
            continue;
        }
        match &row.cells[at] {
            None => has_nulls = true,
            Some(text) => {
                if let Ok(key) = Key::parse(reader, text.as_bytes()) {
                    key.raise(&mut max, &reader.ty);
                }
            }
        }
    }
    // A command's output is not a constraint, so uniqueness is never claimed.
    Ok(CursorBounds { max, unique: false, has_nulls })
}

struct Open {
    id: StreamId,
    read: Read,
    table: Mutex<Table>,
    bounds: Option<CursorBounds>,
    position_before: String,
    position_after: Option<String>,
    more: bool,
    planned: Mutex<Option<Planned>>,
}

struct Planned {
    /// Row indexes that are inside the window, in output order.
    rows: Vec<usize>,
    /// Column indexes being read, in schema order.
    columns: Vec<usize>,
}

struct CommandSnapshot {
    streams: Vec<Open>,
    resumed: bool,
}

impl Snapshot for CommandSnapshot {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        self.streams[stream].bounds.clone()
    }

    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let open = &self.streams[stream];
        // A command that takes the window itself is run again with it, so it need not print
        // everything for the connector to throw most of it away. Without the placeholders the
        // output already held is filtered here, which is always correct.
        if let Some(window) = &spec.window {
            if open.read.program.uses("lower") || open.read.program.uses("upper") {
                let lower = window.lower.as_ref().map(|b| bound_text(&b.value)).unwrap_or_default();
                let upper = window.upper.as_ref().map(|b| bound_text(&b.value)).unwrap_or_default();
                let (table, _) = run_stream(
                    &open.read,
                    &open.id,
                    &open.position_before,
                    &lower,
                    &upper,
                    None,
                    &Cancel::default(),
                )?;
                *open.table.lock().unwrap() = table;
            }
        }
        let table = open.table.lock().unwrap();
        let columns: Vec<usize> = match &spec.columns {
            None => (0..table.schema.fields.len()).collect(),
            Some(names) => {
                let mut at = vec![];
                for name in names {
                    let i = table.schema.fields.iter().position(|f| &f.name == name);
                    match i {
                        Some(i) => at.push(i),
                        None => {
                            return Err(Error::config(format!(
                                "column {name:?} does not exist in stream {:?}",
                                open.id.name
                            )))
                        }
                    }
                }
                at
            }
        };
        let rows: Vec<usize> = match &spec.window {
            None => (0..table.rows.len()).collect(),
            Some(window) => {
                let at = table
                    .schema
                    .fields
                    .iter()
                    .position(|f| f.name == window.cursor)
                    .ok_or_else(|| {
                        Error::config(format!("cursor column {:?} does not exist", window.cursor))
                    })?;
                let filter = Filter::new(window, at, &table.readers[at])?;
                table
                    .rows
                    .iter()
                    .enumerate()
                    .filter(|(_, row)| {
                        // A bad row is kept so it can be rejected where it belongs, unless its
                        // cursor value alone puts it outside the window.
                        let key = row.cells[at]
                            .as_ref()
                            .and_then(|text| Key::parse(&table.readers[at], text.as_bytes()).ok());
                        match &row.cells[at] {
                            None => filter.keeps(None),
                            Some(_) => key.is_none() || filter.keeps(key),
                        }
                    })
                    .map(|(i, _)| i)
                    .collect()
            }
        };
        let schema =
            Schema { fields: columns.iter().map(|&i| table.schema.fields[i].clone()).collect() };
        let key: Vec<String> = table
            .key
            .iter()
            .filter(|k| schema.fields.iter().any(|f| &f.name == *k))
            .cloned()
            .collect();
        let partitions = partition(rows.len(), spec.target_partitions.max(1));
        *open.planned.lock().unwrap() = Some(Planned { rows, columns });
        Ok(StreamPlan { schema, changes: table.changes, key, partitions })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        _schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let open = &self.streams[stream];
        let planned = open.planned.lock().unwrap();
        let planned = planned.as_ref().expect("plan is called before read");
        let start = partition.descriptor["start"].as_u64().unwrap_or(0) as usize;
        let end = partition.descriptor["end"].as_u64().unwrap_or(0) as usize;
        let table = open.table.lock().unwrap();
        let mut rows = out.rows();
        for &at in &planned.rows[start.min(planned.rows.len())..end.min(planned.rows.len())] {
            cancel.check()?;
            let row = &table.rows[at];
            if let Some((column, why)) = &row.bad {
                let mut reject = Reject::new(why.clone())
                    .of(format!("stream {:?}", open.id.name))
                    .at("line", row.line);
                if let Some(column) = column {
                    reject = reject.column(column.clone());
                }
                if rows.keeps_rejected() {
                    reject = reject.raw(elver_sdk::Raw {
                        format: open.read.program.format.name(),
                        bytes: row.raw.clone().into(),
                        header: table.header.as_deref(),
                    });
                }
                rows.reject_row(reject)?;
                continue;
            }
            let mut bad: Option<(String, &'static str)> = None;
            {
                let columns = rows.columns();
                let mut scratch = vec![];
                for (out_at, &col) in planned.columns.iter().enumerate() {
                    let reader = &table.readers[col];
                    match &row.cells[col] {
                        None => {
                            if !reader.nullable && bad.is_none() {
                                bad = Some((
                                    table.schema.fields[col].name.clone(),
                                    elver_files::value::NULL_KEY,
                                ));
                            }
                            columns[out_at].append_null();
                        }
                        Some(text) => {
                            // A value that does not fit appends nothing, so the null that
                            // stands in for it is appended here and the row is rejected below.
                            if let Err(why) =
                                reader.read(text.as_bytes(), &mut scratch, &mut columns[out_at])
                            {
                                if bad.is_none() {
                                    bad = Some((table.schema.fields[col].name.clone(), why));
                                }
                                columns[out_at].append_null();
                            }
                        }
                    }
                }
                if table.changes {
                    let base = planned.columns.len();
                    if let Column::Bool(deleted) = &mut columns[base] {
                        deleted.append_value(row.deleted);
                    }
                    if let Column::Int64(sequence) = &mut columns[base + 1] {
                        sequence.append_value(row.sequence);
                    }
                }
            }
            match bad {
                None => rows.end_row()?,
                Some((column, why)) => {
                    let mut reject = Reject::new(why)
                        .of(format!("stream {:?}", open.id.name))
                        .at("line", row.line)
                        .column(column);
                    if rows.keeps_rejected() {
                        reject = reject.raw(elver_sdk::Raw {
                            format: open.read.program.format.name(),
                            bytes: row.raw.clone().into(),
                            header: table.header.as_deref(),
                        });
                    }
                    rows.reject_row(reject)?;
                }
            }
        }
        rows.finish()
    }

    fn finish(&self) -> Result<ReadEnd> {
        if !self.resumed {
            return Ok(ReadEnd::default());
        }
        // One position for the read. Several streams share it, so a program reading more than
        // one must write the same position for each, or they are loaded separately.
        let mut position = None;
        let mut more = false;
        for open in &self.streams {
            more |= open.more;
            if let Some(after) = &open.position_after {
                match &position {
                    None => position = Some(after.clone()),
                    Some(existing) if existing != after => {
                        let why = "the commands wrote different positions for one read; load \
                                   these streams separately, or write one position";
                        return Err(Error::new(ErrorClass::BadData, why));
                    }
                    _ => {}
                }
            }
        }
        let position = position
            .or_else(|| self.streams.first().map(|open| open.position_before.clone()))
            .unwrap_or_default();
        Ok(ReadEnd { position: Some(Value::String(position)), more })
    }
}

fn partition(rows: usize, target: u32) -> Vec<Partition> {
    let count = (target as usize).clamp(1, rows.max(1));
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let start = rows * i / count;
        let end = rows * (i + 1) / count;
        out.push(Partition {
            index: i as u32,
            descriptor: serde_json::json!({ "start": start, "end": end }),
        });
    }
    out
}

/// A cursor bound as the text a command would print for it.
fn bound_text(value: &CursorValue) -> String {
    match value {
        CursorValue::Int(v) => v.to_string(),
        CursorValue::Decimal(v) => v.clone(),
        CursorValue::Text(v) => v.clone(),
        CursorValue::Date(days) => date_text(i64::from(*days)),
        CursorValue::TimestampMicros { micros, utc } => {
            let day = micros.div_euclid(elver_files::value::DAY);
            let rest = micros.rem_euclid(elver_files::value::DAY);
            let (h, m, s, part) = (
                rest / 3_600_000_000,
                rest / 60_000_000 % 60,
                rest / 1_000_000 % 60,
                rest % 1_000_000,
            );
            let fraction = if part > 0 { format!(".{part:06}") } else { String::new() };
            let zone = if *utc { "Z" } else { "" };
            format!("{}T{h:02}:{m:02}:{s:02}{fraction}{zone}", date_text(day))
        }
    }
}

fn date_text(days: i64) -> String {
    let (year, month, day) = elver_files::value::civil(days);
    if (0..=9999).contains(&year) {
        format!("{year:04}-{month:02}-{day:02}")
    } else {
        format!("{year:+05}-{month:02}-{day:02}")
    }
}

/// The stream names to discover: those named in the shared settings, plus any stream with
/// settings of its own.
pub fn names(config: &serde_json::Value, own: &[StreamId]) -> Result<Vec<String>> {
    let mut names = stream_names(config)?;
    for stream in own {
        if !stream.name.ends_with('*') && !names.contains(&stream.name) {
            names.push(stream.name.clone());
        }
    }
    Ok(names)
}
