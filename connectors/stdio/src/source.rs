//! Stdin as a source: one stream, read whole, with cursor bounds and windows over
//! the spooled input. There is no resume: a pipe has no position to continue from.

use crate::config::Read;
use crate::fifo;
use crate::input::{self, Input, Row, Value};
use elver_files::value::{date, exact_float, integer, timestamp, Number, Reader};
use elver_sdk::protocol::*;
use elver_sdk::rows::Column;
use elver_sdk::stdio::{Mode, UserStream};
use elver_sdk::{ByStream, Cancel, Error, LaneWriter, Raw, Reject, Result, Snapshot, Source};
use std::cmp::Ordering;
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

pub struct Stdin {
    configs: ByStream<Read>,
    stream: String,
    /// The user's stdin, unless `path` names a named pipe instead.
    user: Option<UserStream>,
    path: Option<PathBuf>,
    parsed: Mutex<Option<Arc<Input>>>,
}

impl Stdin {
    pub fn new(configs: ByStream<Read>, stream: String) -> Result<Self> {
        let path = configs
            .of(&StreamId { namespace: None, name: stream.clone() })?
            .path
            .clone()
            .map(PathBuf::from);
        let user = match &path {
            Some(_) => None,
            None => Some(elver_sdk::stdio::stdin()?),
        };
        Ok(Self { configs, stream, user, path, parsed: Mutex::default() })
    }

    /// What the input is called in messages.
    fn label(&self) -> String {
        match &self.path {
            Some(path) => path.display().to_string(),
            None => "stdin".into(),
        }
    }

    fn config(&self) -> Result<&Read> {
        self.configs.of(&StreamId { namespace: None, name: self.stream.clone() })
    }

    fn input(&self, cancel: &Cancel) -> Result<Arc<Input>> {
        let mut parsed = self.parsed.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(input) = &*parsed {
            return Ok(input.clone());
        }
        let bytes = match (&self.path, &self.user) {
            (Some(path), _) => {
                if elver_sdk::stdio::mode() == Mode::Check {
                    return Err(Error::config(
                        "the named pipe is only being checked, so it cannot be used yet; \
                         run the pipeline to use it",
                    ));
                }
                fifo::read_all(path, cancel)?
            }
            (None, Some(user)) => {
                user.data("stdin")?;
                if user.is_terminal() {
                    return Err(Error::config(
                        "stdin is a terminal, so there is no data to load. Pipe or redirect it, \
                         as in `cat orders.csv | elver run import.yaml`",
                    ));
                }
                let mut file = user.file.try_clone()?;
                use std::io::{Seek, SeekFrom};
                file.seek(SeekFrom::Start(0))?;
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)
                    .map_err(|e| Error::fatal(format!("cannot read stdin: {e}")))?;
                bytes
            }
            (None, None) => unreachable!("path or stdin"),
        };
        let input = Arc::new(input::parse(self.config()?, &bytes)?);
        *parsed = Some(input.clone());
        Ok(input)
    }
}

impl Source for Stdin {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        if let Some(path) = &self.path {
            // Looking is all check does: opening would wait for a writer and
            // then consume its session.
            fifo::check(path)?;
            if elver_sdk::stdio::mode() == Mode::Data {
                self.input(cancel)?;
            }
            return Ok(());
        }
        let user = self.user.as_ref().expect("stdin without path");
        if user.is_terminal() {
            return Err(Error::config(
                "stdin is a terminal, so there is no data to load. Pipe or redirect it, \
                 as in `cat orders.csv | elver run import.yaml`",
            ));
        }
        // In data mode the input is parsed now, so a format error is found before
        // anything is planned. In check mode stdin is not touched at all.
        if user.mode == Mode::Data {
            self.input(cancel)?;
        }
        Ok(())
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let input = self.input(cancel)?;
        Ok(vec![StreamInfo {
            id: StreamId { namespace: None, name: self.stream.clone() },
            schema: input.schema.clone(),
            primary_key: input.key.clone(),
            est_rows: Some(input.rows.len() as u64),
            est_bytes: Some(input.bytes),
            filter: None,
        }])
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        if let ReadMode::Resume { .. } = spec.mode {
            return Err(Error::config(
                "cannot continue from a saved position: stdin and a named pipe are read whole \
                 each time. Pipe the new rows and read them in full, or use a cursor column",
            ));
        }
        if spec.streams.len() != 1 {
            return Err(Error::config(
                "stdin and a named pipe hold one stream, so one stream can be read",
            ));
        }
        let wanted = &spec.streams[0].stream;
        if wanted.name != self.stream || wanted.namespace.is_some() {
            return Err(Error::config(format!(
                "the input holds the stream {:?}, not {:?}",
                self.stream, wanted.name
            )));
        }
        let input = self.input(cancel)?;
        let bounds = match &spec.streams[0].cursor {
            Some(column) => Some(bounds(&input, column)?),
            None => None,
        };
        Ok(Box::new(View {
            input,
            bounds,
            format: self.config()?.format,
            label: self.label(),
            window: Mutex::default(),
        }))
    }
}

struct View {
    input: Arc<Input>,
    bounds: Option<CursorBounds>,
    format: crate::config::Format,
    label: String,
    window: Mutex<Option<Window>>,
}

impl Snapshot for View {
    fn bounds(&self, _stream: usize) -> Option<CursorBounds> {
        self.bounds.clone()
    }

    fn plan(&self, _stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        *self.window.lock().unwrap_or_else(PoisonError::into_inner) = spec.window.clone();
        let schema = select(&self.input.schema, spec.columns.as_deref())?;
        let key = self
            .input
            .key
            .iter()
            .filter(|k| schema.fields.iter().any(|f| &f.name == *k))
            .cloned()
            .collect::<Vec<_>>();
        let key = if key.len() == self.input.key.len() { key } else { vec![] };
        Ok(StreamPlan {
            schema,
            changes: false,
            key,
            partitions: vec![Partition { index: 0, descriptor: serde_json::Value::Null }],
        })
    }

    fn read(
        &self,
        _stream: usize,
        _partition: &Partition,
        schema: elver_sdk::arrow::datatypes::SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        // The lane schema is the planned schema; its columns are a selection of the
        // input's, in the order they were asked for.
        let selected: Vec<usize> =
            schema
                .fields()
                .iter()
                .map(|f| {
                    self.input.schema.fields.iter().position(|g| g.name == *f.name()).ok_or_else(
                        || Error::fatal(format!("column {:?} is not in stdin", f.name())),
                    )
                })
                .collect::<Result<_>>()?;
        let window = self.window.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let mut rows = out.rows();
        for row in &self.input.rows {
            cancel.check()?;
            match row {
                Row::Bad { reason, column, line, raw } => {
                    // A bad row with an unknown key is only bad if its columns were
                    // asked for; choosing columns ignores the rest.
                    let unknown_key =
                        column.is_some() && reason.contains("is not among the columns");
                    if unknown_key && selected.len() < self.input.schema.fields.len() {
                        continue;
                    }
                    let reject = self.reject(reason.clone(), *line, raw, column.clone());
                    rows.reject_row(reject)?;
                }
                Row::Good { values, line, raw } => {
                    if let Some(window) = &window {
                        match inside(&self.input, values, window) {
                            Ok(true) => {}
                            Ok(false) => continue,
                            Err(why) => {
                                let reject =
                                    self.reject(why, *line, raw, Some(window.cursor.clone()));
                                rows.reject_row(reject)?;
                                continue;
                            }
                        }
                    }
                    match append(&self.input, values, &selected, rows.columns()) {
                        Ok(()) => rows.end_row()?,
                        Err((column, why)) => {
                            let reject = self.reject(why, *line, raw, Some(column));
                            rows.reject_row(reject)?;
                        }
                    }
                }
            }
        }
        rows.finish()
    }
}

impl View {
    fn reject<'a>(
        &'a self,
        reason: String,
        line: u64,
        raw: &'a [u8],
        column: Option<String>,
    ) -> Reject<'a> {
        let mut reject = Reject::new(reason).of(&self.label).at("line", line);
        if let Some(column) = column {
            reject = reject.column(column);
        }
        if !raw.is_empty() {
            reject = reject.raw(Raw {
                format: self.format.name(),
                bytes: raw.into(),
                header: self.input.header.as_deref(),
            });
        }
        reject
    }
}

fn select(schema: &Schema, columns: Option<&[String]>) -> Result<Schema> {
    let Some(columns) = columns else { return Ok(schema.clone()) };
    let fields = columns
        .iter()
        .map(|name| {
            schema
                .fields
                .iter()
                .find(|f| &f.name == name)
                .cloned()
                .ok_or_else(|| Error::config(format!("stdin has no column {name:?}")))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Schema { fields })
}

/// Appends one row's selected values. On a bad value nothing is appended for that
/// column, and the caller rejects the row, which fills the rest with nulls to drop.
fn append(
    input: &Input,
    values: &[Option<Value>],
    selected: &[usize],
    columns: &mut [Column],
) -> std::result::Result<(), (String, String)> {
    for (out, &at) in columns.iter_mut().zip(selected) {
        let field = &input.schema.fields[at];
        let bad = |why: &str| (field.name.clone(), why.to_string());
        let Some(value) = &values[at] else {
            if input.key.contains(&field.name) {
                return Err(bad("null, but it is part of the key"));
            }
            out.append_null();
            continue;
        };
        let Some(text) = value.text(&field.ty) else {
            if input.key.contains(&field.name) {
                return Err(bad("null, but it is part of the key"));
            }
            out.append_null();
            continue;
        };
        let reader = Reader { ty: field.ty.clone(), strict: !input.declared[at], nullable: true };
        let mut scratch = Vec::new();
        // A set type takes what it can hold: 7.0 is 7 in a bigint column, and
        // anything is text in a text column.
        let text = if input.declared[at] {
            match (&field.ty, value) {
                (ColumnType::Text, Value::Bool(v)) => v.to_string(),
                (ColumnType::Text, Value::Number(v)) => v.clone(),
                (
                    ColumnType::Int16
                    | ColumnType::Int32
                    | ColumnType::Int64
                    | ColumnType::Decimal { .. }
                    | ColumnType::NumericText,
                    Value::Number(v),
                ) => Number::parse(v.as_bytes()).map_or(text.clone(), |n| n.plain()),
                _ => text,
            }
        } else {
            text
        };
        // A JSON number is a number however it is written: 1e2 is exactly 100 in a
        // double column, where the same text in CSV would be a code, not a number.
        if !input.declared[at]
            && field.ty == ColumnType::Float64
            && matches!(value, Value::Number(_))
        {
            let Column::Float64(out) = out else { unreachable!("double is double") };
            out.append_value(exact_float(text.as_bytes()).map_err(bad)?);
            continue;
        }
        reader.read(text.as_bytes(), &mut scratch, out).map_err(bad)?;
    }
    Ok(())
}

/// The cursor value of one cell, or why it has none that can be ordered.
fn cursor_value(
    input: &Input,
    values: &[Option<Value>],
    column: &str,
) -> Result<Option<CursorValue>> {
    let at = input
        .schema
        .fields
        .iter()
        .position(|f| f.name == column)
        .ok_or_else(|| Error::config(format!("stdin has no column {column:?}")))?;
    let field = &input.schema.fields[at];
    let Some(value) = &values[at] else { return Ok(None) };
    let Some(text) = value.text(&field.ty) else { return Ok(None) };
    let bad = |why: &str| Error::new(ErrorClass::BadData, why.to_string());
    let value = match &field.ty {
        ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => {
            CursorValue::Int(integer(text.as_bytes(), false).map_err(bad)?)
        }
        ColumnType::Decimal { .. } | ColumnType::NumericText => {
            let plain = Number::parse(text.as_bytes()).map(|n| n.plain()).unwrap_or(text);
            CursorValue::Decimal(plain)
        }
        ColumnType::Date => CursorValue::Date(date(text.as_bytes()).map_err(bad)?),
        ColumnType::Timestamp { utc } => {
            let micros = timestamp(text.as_bytes(), *utc, false).map_err(bad)?;
            CursorValue::TimestampMicros { micros, utc: *utc }
        }
        ColumnType::Text => CursorValue::Text(text),
        ty => {
            return Err(Error::config(format!(
                "column {column:?} cannot be a cursor: {ty:?} values do not grow over time"
            )));
        }
    };
    Ok(Some(value))
}

fn compare(a: &CursorValue, b: &CursorValue) -> Ordering {
    match (a, b) {
        (CursorValue::Int(a), CursorValue::Int(b)) => a.cmp(b),
        (CursorValue::Date(a), CursorValue::Date(b)) => a.cmp(b),
        (
            CursorValue::TimestampMicros { micros: a, .. },
            CursorValue::TimestampMicros { micros: b, .. },
        ) => a.cmp(b),
        (CursorValue::Decimal(a), CursorValue::Decimal(b)) => {
            match (Number::parse(a.as_bytes()), Number::parse(b.as_bytes())) {
                (Some(a), Some(b)) => a.compare(&b),
                _ => a.cmp(b),
            }
        }
        (CursorValue::Text(a), CursorValue::Text(b)) => a.cmp(b),
        // Bounds and windows are made for this column's type, so kinds agree.
        _ => Ordering::Equal,
    }
}

fn bounds(input: &Input, column: &str) -> Result<CursorBounds> {
    let mut max: Option<CursorValue> = None;
    let mut has_nulls = false;
    let mut seen: Vec<CursorValue> = vec![];
    let mut unique = true;
    for row in &input.rows {
        let Row::Good { values, .. } = row else { continue };
        match cursor_value(input, values, column)? {
            None => has_nulls = true,
            Some(value) => {
                if seen.iter().any(|v| compare(v, &value) == Ordering::Equal) {
                    unique = false;
                } else if seen.len() < 100_000 {
                    seen.push(value.clone());
                } else {
                    unique = false;
                }
                if max.as_ref().is_none_or(|m| compare(&value, m) == Ordering::Greater) {
                    max = Some(value);
                }
            }
        }
    }
    Ok(CursorBounds { max, unique, has_nulls })
}

fn inside(
    input: &Input,
    values: &[Option<Value>],
    window: &Window,
) -> std::result::Result<bool, String> {
    let value = cursor_value(input, values, &window.cursor).map_err(|e| e.message)?;
    let Some(value) = value else { return Ok(window.include_nulls) };
    let above = window.lower.as_ref().is_none_or(|bound| {
        let order = compare(&value, &bound.value);
        order == Ordering::Greater || (bound.inclusive && order == Ordering::Equal)
    });
    let below = window.upper.as_ref().is_none_or(|bound| {
        let order = compare(&value, &bound.value);
        order == Ordering::Less || (bound.inclusive && order == Ordering::Equal)
    });
    Ok(above && below)
}
