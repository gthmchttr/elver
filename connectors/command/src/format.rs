//! What crosses the pipe, in both directions.
//!
//! A source command's whole output is parsed into rows of text, one `Option<String>` per column,
//! and each column's [`Reader`] turns that text into the column's type. That is the same bargain
//! the file connectors make, so numbers stay exact (JSON numbers keep their raw token), a value
//! that does not fit its column is a bad row with its raw content, and CSV, JSON and Arrow all
//! share one reading path. Arrow values are written as the exact text that reads back to them.

use crate::config::{Format, Read, Shape, Write as WriteConfig};
use elver_files::value::{Reader, TextGuess};
use elver_files::write::{Cells, Target};
use elver_sdk::arrow::ipc::reader::StreamReader;
use elver_sdk::arrow::ipc::writer::StreamWriter;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::from_arrow;
use elver_sdk::protocol::{ColumnType, Field, Schema, DELETED, SEQUENCE};
use elver_sdk::{Error, ErrorClass, Result};
use serde_json::Value;
use std::io::{Cursor, Write as IoWrite};

/// One row of command output, before its columns are typed.
#[derive(Debug, Clone)]
pub struct Row {
    pub cells: Vec<Option<String>>,
    /// Columns where JSON null appeared: a value in a `json` column, SQL null in any other.
    pub json_nulls: Vec<bool>,
    pub deleted: bool,
    pub sequence: i64,
    /// The row as the command wrote it, for rejected rows.
    pub raw: Vec<u8>,
    pub line: u64,
    /// Already known to be bad, and why: a torn CSV record, a JSON line that is not an object.
    pub bad: Option<(Option<String>, String)>,
}

/// A stream's output, parsed and typed.
#[derive(Debug)]
pub struct Table {
    pub schema: Schema,
    pub key: Vec<String>,
    pub changes: bool,
    pub readers: Vec<Reader>,
    pub rows: Vec<Row>,
    /// What comes before the first row, so rejected rows can be made a file again.
    pub header: Option<Vec<u8>>,
}

struct Parsed {
    columns: Vec<String>,
    rows: Vec<Row>,
    inferred: Vec<ColumnType>,
    header: Option<Vec<u8>>,
}

/// Parses one stream's whole output. `stream` picks the `types` and `key` meant for it.
pub fn parse(bytes: &[u8], read: &Read, stream: &str) -> Result<Table> {
    let mut parsed = match read.program.format {
        Format::Csv => parse_csv(bytes, read)?,
        Format::Json => parse_json(bytes, read)?,
        Format::Arrow => parse_arrow(bytes)?,
    };
    finish(&mut parsed, read, stream)
}

fn finish(parsed: &mut Parsed, read: &Read, stream: &str) -> Result<Table> {
    // Columns the user declared are part of the schema even when this run's output has none of
    // them: an empty output still has a schema, and a column that is always null is still a
    // column.
    let declared: Vec<(String, ColumnType)> =
        read.types.of(stream).map(|(name, ty)| (name.clone(), ty.clone())).collect();
    for (name, _) in &declared {
        if !parsed.columns.contains(name) {
            parsed.columns.push(name.clone());
            parsed.inferred.push(ColumnType::Text);
            for row in &mut parsed.rows {
                row.cells.push(None);
            }
        }
    }
    if parsed.columns.is_empty() {
        if let Some((_, why)) = parsed.rows.iter().find_map(|row| row.bad.as_ref()) {
            let why = format!("the command produced no readable rows: {why}");
            return Err(Error::new(ErrorClass::BadData, why));
        }
        let why = "the command produced no columns; if it can produce nothing, say what its \
                   columns are with types (or columns for csv)";
        return Err(Error::new(ErrorClass::BadData, why));
    }
    for (i, name) in parsed.columns.iter().enumerate() {
        if parsed.columns[..i].contains(name) {
            return Err(Error::new(
                ErrorClass::Schema,
                format!("the command produced column {name:?} twice"),
            ));
        }
        if name.starts_with("_elver_") && name != DELETED && name != SEQUENCE {
            return Err(Error::new(
                ErrorClass::Schema,
                format!("column {name:?}: names starting with _elver_ are reserved"),
            ));
        }
    }
    let deleted_at = parsed.columns.iter().position(|c| c == DELETED);
    let sequence_at = parsed.columns.iter().position(|c| c == SEQUENCE);
    let changes = match (deleted_at, sequence_at) {
        (Some(_), Some(_)) => true,
        (None, None) => false,
        _ => {
            let why = format!(
                "the command produced only one of {DELETED} and {SEQUENCE}; changes need both, \
                 or neither"
            );
            return Err(Error::new(ErrorClass::Schema, why));
        }
    };
    if changes {
        let (d, s) = (deleted_at.unwrap(), sequence_at.unwrap());
        for row in &mut parsed.rows {
            let deleted = row.cells[d].as_deref();
            let sequence = row.cells[s].as_deref();
            match (deleted, sequence) {
                (Some("true"), Some(seq)) | (Some("false"), Some(seq)) => {
                    row.deleted = deleted == Some("true");
                    match seq.parse::<i64>() {
                        Ok(seq) => row.sequence = seq,
                        Err(_) => {
                            row.bad = Some((Some(SEQUENCE.into()), "not a whole number".into()));
                        }
                    }
                }
                _ => {
                    row.bad = Some((
                        Some(DELETED.into()),
                        format!("{DELETED} must be true or false and {SEQUENCE} a whole number"),
                    ));
                }
            }
        }
        for at in [d.max(s), d.min(s)] {
            parsed.columns.remove(at);
            parsed.inferred.remove(at);
            for row in &mut parsed.rows {
                row.cells.remove(at);
                row.json_nulls.remove(at);
            }
        }
    }
    if parsed.columns.is_empty() {
        return Err(Error::new(ErrorClass::Schema, "the command produced no data columns"));
    }
    let mut key: Vec<String> = vec![];
    for (name, _) in read.key.of(stream) {
        if parsed.columns.contains(name) {
            if !key.contains(name) {
                key.push(name.clone());
            }
        } else if read.own_key {
            return Err(Error::config(format!(
                "key names column {name:?}, which the command does not produce"
            )));
        }
    }
    if changes && key.is_empty() {
        let why = "the command produces changes, so key must name the columns that identify a row";
        return Err(Error::config(why));
    }
    let mut fields = Vec::with_capacity(parsed.columns.len());
    let mut readers = Vec::with_capacity(parsed.columns.len());
    for (i, name) in parsed.columns.iter().enumerate() {
        let declared_ty = declared.iter().find(|(n, _)| n == name).map(|(_, ty)| ty.clone());
        let ty = match (&declared_ty, read.infer_types) {
            (Some(ty), _) => ty.clone(),
            (None, true) => parsed.inferred[i].clone(),
            (None, false) => ColumnType::Text,
        };
        // A type worked out from a sample may not change a value to make it fit. A declared type
        // is the user's word, so the usual spellings are accepted.
        let strict =
            declared_ty.is_none() && read.infer_types && read.program.format != Format::Arrow;
        fields.push(Field::new(name, ty.clone(), !key.contains(name)));
        readers.push(Reader { ty, strict, nullable: !key.contains(name) });
    }
    for row in &mut parsed.rows {
        for (i, field) in fields.iter().enumerate() {
            if row.json_nulls[i] && field.ty == ColumnType::Json {
                row.cells[i] = Some("null".into());
            }
        }
    }
    Ok(Table {
        schema: Schema { fields },
        key,
        changes,
        readers,
        rows: std::mem::take(&mut parsed.rows),
        header: parsed.header.take(),
    })
}

// ---- CSV ----

struct Record {
    fields: Vec<(Vec<u8>, bool)>,
    raw: Vec<u8>,
    line: u64,
    torn: bool,
}

/// Splits CSV output into records. A quoted field may hold line breaks; a record that never
/// closes its quote is torn, and is a bad row rather than a guess.
fn csv_records(bytes: &[u8], delimiter: u8, quote: Option<u8>) -> Vec<Record> {
    let mut records = vec![];
    let mut fields: Vec<(Vec<u8>, bool)> = vec![];
    let mut field: Vec<u8> = vec![];
    let mut quoted = false;
    let mut in_quotes = false;
    let mut started = false;
    let mut line = 1u64;
    let mut record_line = 1u64;
    let mut raw_start = 0usize;
    let mut i = 0usize;
    let end_field = |fields: &mut Vec<(Vec<u8>, bool)>, field: &mut Vec<u8>, quoted: &mut bool| {
        fields.push((std::mem::take(field), *quoted));
        *quoted = false;
    };
    while i < bytes.len() {
        let b = bytes[i];
        if in_quotes {
            if Some(b) == quote {
                if bytes.get(i + 1) == quote.as_ref() {
                    field.push(b);
                    i += 2;
                } else {
                    in_quotes = false;
                    i += 1;
                }
            } else {
                if b == b'\n' {
                    line += 1;
                }
                field.push(b);
                i += 1;
            }
            continue;
        }
        match b {
            b if Some(b) == quote && field.is_empty() && !started => {
                in_quotes = true;
                quoted = true;
                started = true;
                i += 1;
            }
            b if b == delimiter => {
                end_field(&mut fields, &mut field, &mut quoted);
                started = false;
                i += 1;
            }
            b'\n' | b'\r' => {
                let raw = bytes[raw_start..i].to_vec();
                if b == b'\r' && bytes.get(i + 1) == Some(&b'\n') {
                    i += 1;
                }
                i += 1;
                line += 1;
                if !raw.is_empty() || !fields.is_empty() || started {
                    end_field(&mut fields, &mut field, &mut quoted);
                    records.push(Record {
                        fields: std::mem::take(&mut fields),
                        raw,
                        line: record_line,
                        torn: false,
                    });
                }
                started = false;
                record_line = line;
                raw_start = i;
            }
            _ => {
                field.push(b);
                started = true;
                i += 1;
            }
        }
    }
    if in_quotes || started || !fields.is_empty() || !field.is_empty() {
        end_field(&mut fields, &mut field, &mut quoted);
        records.push(Record {
            fields,
            raw: bytes[raw_start..].to_vec(),
            line: record_line,
            torn: in_quotes,
        });
    }
    records
}

fn parse_csv(bytes: &[u8], read: &Read) -> Result<Parsed> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    // skip_rows counts lines, whatever is on them.
    let mut rest = bytes;
    for _ in 0..read.skip_rows {
        match rest.iter().position(|b| *b == b'\n') {
            Some(at) => rest = &rest[at + 1..],
            None => {
                rest = &[];
                break;
            }
        }
    }
    let mut records = csv_records(rest, read.delimiter, read.quote).into_iter();
    let mut header = None;
    let columns: Vec<String> = if read.header {
        match records.next() {
            Some(record) => {
                header = Some(record.raw.clone());
                record
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(i, (name, _))| {
                        let name = String::from_utf8_lossy(name).into_owned();
                        if name.is_empty() {
                            format!("column_{}", i + 1)
                        } else {
                            name
                        }
                    })
                    .collect()
            }
            None => vec![],
        }
    } else {
        read.columns.clone().unwrap_or_default()
    };
    let records: Vec<Record> = records.collect();
    let columns = if columns.is_empty() && !records.is_empty() {
        (0..records[0].fields.len()).map(|i| format!("column_{}", i + 1)).collect()
    } else {
        columns
    };
    let mut rows = Vec::with_capacity(records.len());
    for record in records {
        let mut bad = record.torn.then(|| (None, "a quoted field never closes".to_string()));
        if record.fields.len() > columns.len() && bad.is_none() {
            bad = Some((
                None,
                format!("{} fields, but {} columns", record.fields.len(), columns.len()),
            ));
        }
        if record.fields.len() < columns.len() && !read.short_rows_null && bad.is_none() {
            bad = Some((
                None,
                format!("{} fields, but {} columns", record.fields.len(), columns.len()),
            ));
        }
        let mut cells = Vec::with_capacity(columns.len());
        for (i, column) in columns.iter().enumerate() {
            let cell = match record.fields.get(i) {
                None => None,
                Some((value, quoted)) => {
                    let is_null = read.nulls.iter().any(|null| null == value)
                        && (!quoted || read.quoted_null);
                    if is_null {
                        None
                    } else {
                        match String::from_utf8(value.clone()) {
                            Ok(text) => Some(text),
                            Err(_) => {
                                if bad.is_none() {
                                    bad = Some((Some(column.clone()), "not valid UTF-8".into()));
                                }
                                None
                            }
                        }
                    }
                }
            };
            cells.push(cell);
        }
        rows.push(Row {
            json_nulls: vec![false; cells.len()],
            cells,
            deleted: false,
            sequence: 0,
            raw: record.raw,
            line: record.line,
            bad,
        });
    }
    let inferred = infer_text(&columns, &rows, read.sample_rows);
    Ok(Parsed { columns, rows, inferred, header })
}

fn infer_text(columns: &[String], rows: &[Row], sample_rows: u64) -> Vec<ColumnType> {
    let mut guesses: Vec<TextGuess> = columns.iter().map(|_| TextGuess::default()).collect();
    for row in rows.iter().take(sample_rows as usize) {
        if row.bad.is_some() {
            continue;
        }
        for (guess, cell) in guesses.iter_mut().zip(&row.cells) {
            if let Some(text) = cell {
                guess.add(text.as_bytes());
            }
        }
    }
    guesses.iter().map(TextGuess::ty).collect()
}

// ---- JSON ----

#[derive(Default, Clone, Copy)]
struct Seen {
    boolean: bool,
    number: bool,
    whole: bool,
    exact_float: bool,
    special: bool,
    text: bool,
    nested: bool,
    any: bool,
}

impl Seen {
    fn ty(self, dates: &TextGuess) -> ColumnType {
        match (self.boolean, self.number, self.text, self.nested, self.special) {
            (true, false, false, false, false) => ColumnType::Bool,
            (false, true, false, false, false) if self.whole => ColumnType::Int64,
            (false, true, false, false, false) if self.exact_float => ColumnType::Float64,
            (false, true, false, false, false) => ColumnType::NumericText,
            (false, true, false, false, true) => ColumnType::Float64,
            (false, false, false, true, false) => ColumnType::Json,
            (false, false, true, false, _) => match dates.ty() {
                ty @ (ColumnType::Date | ColumnType::Timestamp { .. }) => ty,
                _ => ColumnType::Text,
            },
            _ => ColumnType::Text,
        }
    }
}

fn json_cell(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::Bool(b) => Some(b.to_string()),
        // With arbitrary_precision this is the token as written, so no digit is ever lost.
        Value::Number(n) => Some(n.to_string()),
        Value::String(text) => Some(text.clone()),
        Value::Array(_) | Value::Object(_) => Some(value.to_string()),
    }
}

fn parse_json(bytes: &[u8], read: &Read) -> Result<Parsed> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorClass::BadData, "the command's json output is not UTF-8"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Parsed { columns: vec![], rows: vec![], inferred: vec![], header: None });
    }
    // One document when a records path is given or the output is an array; otherwise one object
    // per line, so a bad line is a bad row and the rest still load.
    type Object = (Option<Value>, Vec<u8>, u64, Option<String>);
    let mut objects: Vec<Object> = vec![];
    if !read.records.is_empty() || trimmed.starts_with('[') {
        let doc: Value = serde_json::from_str(trimmed).map_err(|e| {
            Error::new(
                ErrorClass::BadData,
                format!("the command's json output does not parse: {e}"),
            )
        })?;
        let mut at = &doc;
        for key in &read.records {
            at = at.get(key).ok_or_else(|| {
                Error::new(
                    ErrorClass::BadData,
                    format!(
                        "the command's json output has no {:?} for records to lead to",
                        read.records.join(".")
                    ),
                )
            })?;
        }
        let list = at.as_array().ok_or_else(|| {
            Error::new(ErrorClass::BadData, "records must lead to a list of objects")
        })?;
        for (i, item) in list.iter().enumerate() {
            let raw = item.to_string().into_bytes();
            let bad = (!item.is_object()).then(|| "not an object".to_string());
            objects.push((Some(item.clone()), raw, i as u64 + 1, bad));
        }
    } else {
        for (i, line) in text.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let raw = line.as_bytes().to_vec();
            match serde_json::from_str::<Value>(line) {
                Ok(value) => {
                    let bad = (!value.is_object()).then(|| "not an object".to_string());
                    objects.push((Some(value), raw, i as u64 + 1, bad));
                }
                Err(_) => objects.push((None, raw, i as u64 + 1, Some("not json".into()))),
            }
        }
    }
    // Columns are the keys of the sampled rows, in the order they first appear. A key that only
    // turns up later is left out; sample_rows: 0 looks at everything.
    let mut columns: Vec<String> = vec![];
    for (value, _, _, bad) in objects.iter().take(read.sample_rows as usize) {
        if bad.is_some() {
            continue;
        }
        if let Some(Value::Object(map)) = value {
            for key in map.keys() {
                if !columns.contains(key) {
                    columns.push(key.clone());
                }
            }
        }
    }
    let mut seen = vec![Seen { whole: true, exact_float: true, ..Seen::default() }; columns.len()];
    let mut dates: Vec<TextGuess> = columns.iter().map(|_| TextGuess::dates()).collect();
    let mut rows = Vec::with_capacity(objects.len());
    for (index, (value, raw, line, bad)) in objects.into_iter().enumerate() {
        let mut cells = vec![None; columns.len()];
        let mut json_nulls = vec![false; columns.len()];
        if let Some(Value::Object(map)) = &value {
            for (i, column) in columns.iter().enumerate() {
                if let Some(cell) = map.get(column) {
                    cells[i] = json_cell(cell);
                    json_nulls[i] = cell.is_null();
                    if index < read.sample_rows as usize && bad.is_none() {
                        let seen = &mut seen[i];
                        seen.any = true;
                        match cell {
                            Value::Null => {}
                            Value::Bool(_) => seen.boolean = true,
                            Value::Number(n) => {
                                seen.number = true;
                                let token = n.to_string();
                                if token.parse::<i64>().is_err() {
                                    seen.whole = false;
                                }
                                if elver_files::value::exact_float(token.as_bytes()).is_err() {
                                    seen.exact_float = false;
                                }
                            }
                            Value::String(text) => {
                                if matches!(
                                    text.as_str(),
                                    "NaN" | "inf" | "-inf" | "Infinity" | "-Infinity"
                                ) {
                                    seen.special = true;
                                } else {
                                    seen.text = true;
                                    dates[i].add(text.as_bytes());
                                }
                            }
                            Value::Array(_) | Value::Object(_) => seen.nested = true,
                        }
                    }
                }
            }
        }
        rows.push(Row {
            cells,
            json_nulls,
            deleted: false,
            sequence: 0,
            raw,
            line,
            bad: bad.map(|why| (None, why)),
        });
    }
    let inferred = seen.iter().zip(&dates).map(|(seen, dates)| seen.ty(dates)).collect();
    Ok(Parsed { columns, rows, inferred, header: None })
}

// ---- Arrow ----

fn parse_arrow(bytes: &[u8]) -> Result<Parsed> {
    if bytes.is_empty() {
        return Ok(Parsed { columns: vec![], rows: vec![], inferred: vec![], header: None });
    }
    let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(|e| {
        Error::new(
            ErrorClass::BadData,
            format!("the command's output is not an Arrow IPC stream: {e}"),
        )
    })?;
    let schema = from_arrow(&reader.schema())?;
    let columns: Vec<String> = schema.fields.iter().map(|f| f.name.clone()).collect();
    let inferred: Vec<ColumnType> = schema.fields.iter().map(|f| f.ty.clone()).collect();
    let mut rows = vec![];
    for batch in reader {
        let batch = batch.map_err(|e| {
            Error::new(ErrorClass::BadData, format!("the Arrow IPC stream is broken: {e}"))
        })?;
        if from_arrow(&batch.schema())? != schema {
            let why = "the Arrow IPC stream changes its schema part way through";
            return Err(Error::new(ErrorClass::Schema, why));
        }
        let targets: Vec<Target> = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| Target { from: Some(i), ty: f.ty.clone() })
            .collect();
        let cells: Vec<Cells> = targets.iter().map(|t| Cells::of(t, &batch)).collect();
        for r in 0..batch.num_rows() {
            let mut row_cells = Vec::with_capacity(columns.len());
            for cell in &cells {
                if cell.is_null(r) {
                    row_cells.push(None);
                } else {
                    let mut shown = vec![];
                    cell.show(r, b'T', &mut shown)?;
                    row_cells.push(Some(String::from_utf8(shown).map_err(|_| {
                        Error::new(ErrorClass::BadData, "an Arrow text value is not UTF-8")
                    })?));
                }
            }
            let names = columns.iter().map(String::as_str);
            let raw = elver_sdk::reject::json_row(names.zip(batch.columns()), r);
            rows.push(Row {
                json_nulls: vec![false; row_cells.len()],
                cells: row_cells,
                deleted: false,
                sequence: 0,
                raw,
                line: rows.len() as u64 + 1,
                bad: None,
            });
        }
    }
    Ok(Parsed { columns, rows, inferred, header: None })
}

// ---- Writing to a sink command ----

/// Writes staged batches to the command's stdin in the configured format. Returns the row count.
pub fn write_rows(
    write: &WriteConfig,
    schema: &Schema,
    arrow_schema: &elver_sdk::arrow::datatypes::SchemaRef,
    batches: &[RecordBatch],
    out: &mut dyn IoWrite,
) -> Result<u64> {
    let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    match write.program.format {
        Format::Arrow => {
            let mut writer = StreamWriter::try_new(&mut *out, arrow_schema)
                .map_err(|e| Error::fatal(format!("writing Arrow IPC: {e}")))?;
            for batch in batches {
                writer.write(batch).map_err(|e| Error::fatal(format!("writing Arrow IPC: {e}")))?;
            }
            writer.finish().map_err(|e| Error::fatal(format!("writing Arrow IPC: {e}")))?;
        }
        Format::Csv => write_csv(write, schema, batches, out)?,
        Format::Json => write_json(write, schema, batches, out)?,
    }
    out.flush()?;
    Ok(rows)
}

fn targets(schema: &Schema) -> Vec<Target> {
    schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| Target { from: Some(i), ty: f.ty.clone() })
        .collect()
}

fn shown(cells: &Cells, row: usize, between: u8) -> Result<Vec<u8>> {
    let mut out = vec![];
    cells.show(row, between, &mut out)?;
    Ok(out)
}

fn write_csv(
    write: &WriteConfig,
    schema: &Schema,
    batches: &[RecordBatch],
    out: &mut dyn IoWrite,
) -> Result<()> {
    let quote = |value: &[u8], out: &mut Vec<u8>| {
        let needs = value.is_empty() && write.null.is_empty()
            || value == write.null.as_bytes()
            || value.iter().any(|b| [write.delimiter, write.quote, b'\n', b'\r'].contains(b));
        if !needs {
            out.extend_from_slice(value);
            return;
        }
        out.push(write.quote);
        for b in value {
            if *b == write.quote {
                out.push(write.quote);
            }
            out.push(*b);
        }
        out.push(write.quote);
    };
    let mut line: Vec<u8> = vec![];
    if write.header {
        for (i, field) in schema.fields.iter().enumerate() {
            if i > 0 {
                line.push(write.delimiter);
            }
            quote(field.name.as_bytes(), &mut line);
        }
        line.push(b'\n');
        out.write_all(&line)?;
    }
    let targets = targets(schema);
    for batch in batches {
        let cells: Vec<Cells> = targets.iter().map(|t| Cells::of(t, batch)).collect();
        for r in 0..batch.num_rows() {
            line.clear();
            for (i, cell) in cells.iter().enumerate() {
                if i > 0 {
                    line.push(write.delimiter);
                }
                if cell.is_null(r) {
                    line.extend_from_slice(write.null.as_bytes());
                } else {
                    quote(&shown(cell, r, b' ')?, &mut line);
                }
            }
            line.push(b'\n');
            out.write_all(&line)?;
        }
    }
    Ok(())
}

fn write_json(
    write: &WriteConfig,
    schema: &Schema,
    batches: &[RecordBatch],
    out: &mut dyn IoWrite,
) -> Result<()> {
    let targets = targets(schema);
    let mut first = true;
    if write.json_format == Shape::Array {
        out.write_all(b"[")?;
    }
    for batch in batches {
        let cells: Vec<Cells> = targets.iter().map(|t| Cells::of(t, batch)).collect();
        for r in 0..batch.num_rows() {
            let mut object: Vec<u8> = vec![b'{'];
            let mut written = 0;
            for (field, cell) in schema.fields.iter().zip(&cells) {
                // A json column with no value has no key: an explicit null there is the JSON
                // value null, which is a value.
                if cell.is_null(r) && field.ty == ColumnType::Json {
                    continue;
                }
                if written > 0 {
                    object.push(b',');
                }
                written += 1;
                object.extend_from_slice(serde_json::to_string(&field.name).unwrap().as_bytes());
                object.push(b':');
                if cell.is_null(r) {
                    object.extend_from_slice(b"null");
                    continue;
                }
                let value = shown(cell, r, b'T')?;
                match &field.ty {
                    ColumnType::Bool
                    | ColumnType::Int16
                    | ColumnType::Int32
                    | ColumnType::Int64 => {
                        object.extend_from_slice(&value);
                    }
                    ColumnType::Float32
                    | ColumnType::Float64
                    | ColumnType::Decimal { .. }
                    | ColumnType::NumericText => {
                        // NaN and the infinities are not JSON numbers; they travel as text, as
                        // the json connector writes them.
                        if matches!(
                            value.as_slice(),
                            b"NaN" | b"inf" | b"-inf" | b"Infinity" | b"-Infinity"
                        ) {
                            object.extend_from_slice(
                                serde_json::to_string(&String::from_utf8_lossy(&value))
                                    .unwrap()
                                    .as_bytes(),
                            );
                        } else {
                            object.extend_from_slice(&value);
                        }
                    }
                    ColumnType::Json => object.extend_from_slice(&value),
                    _ => {
                        object.extend_from_slice(
                            serde_json::to_string(&String::from_utf8_lossy(&value))
                                .unwrap()
                                .as_bytes(),
                        );
                    }
                }
            }
            object.push(b'}');
            match write.json_format {
                Shape::Lines => {
                    object.push(b'\n');
                    out.write_all(&object)?;
                }
                Shape::Array => {
                    if !first {
                        out.write_all(b",")?;
                    }
                    out.write_all(b"\n")?;
                    out.write_all(&object)?;
                }
            }
            first = false;
        }
    }
    if write.json_format == Shape::Array {
        out.write_all(if first { b"]\n" } else { b"\n]\n" })?;
    }
    Ok(())
}
