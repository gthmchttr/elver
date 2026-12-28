//! What stdin holds, parsed once into rows that can be read again. The runner has
//! already spooled stdin to a temporary file; this reads that file whole, so the
//! input and its parsed rows are in memory while a load runs. That is the price of
//! one stream with no seeking back into a pipe, and the README says so.

use crate::config::{Format, Read};
use elver_files::value::{exact_float, TextGuess};
use elver_sdk::protocol::{ColumnType, Error, ErrorClass, Field, Result, Schema};
use std::collections::BTreeMap;

/// One value as it arrived. Text formats keep their text; JSON keeps its kind, so a
/// number is never rounded by being turned into a float on the way in.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    /// A JSON number, exactly as written.
    Number(String),
    Text(String),
    /// A JSON object or list, exactly as written.
    Json(String),
}

impl Value {
    /// The text a column of `ty` is read from, or `None` for null. A missing JSON key
    /// is not a `Value` at all, which is how a `json` column tells it from `null`.
    pub fn text(&self, ty: &ColumnType) -> Option<String> {
        match self {
            Self::Null => (*ty == ColumnType::Json).then(|| "null".into()),
            Self::Bool(v) => Some(v.to_string()),
            Self::Number(v) | Self::Text(v) | Self::Json(v) => Some(v.clone()),
        }
    }
    fn is_null(&self) -> bool {
        *self == Self::Null
    }
}

#[derive(Debug, Clone)]
pub enum Row {
    /// One entry per column of the schema; `None` is a missing key or a CSV null.
    Good {
        values: Vec<Option<Value>>,
        line: u64,
        raw: Vec<u8>,
    },
    Bad {
        reason: String,
        column: Option<String>,
        line: u64,
        raw: Vec<u8>,
    },
}

#[derive(Debug)]
pub struct Input {
    pub schema: Schema,
    pub key: Vec<String>,
    /// Which columns had their type set, rather than worked out. A set type takes
    /// every value it can hold; a worked-out one takes only values written exactly.
    pub declared: Vec<bool>,
    pub rows: Vec<Row>,
    /// What comes before the first row, so rejected CSV rows can be made a file again.
    pub header: Option<Vec<u8>>,
    pub bytes: u64,
}

fn bad_data(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::BadData, why)
}

fn schema_error(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::Schema, why)
}

pub fn parse(config: &Read, bytes: &[u8]) -> Result<Input> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let bytes = skip_lines(bytes, config.skip_rows);
    match config.format {
        Format::Csv => csv(config, bytes),
        Format::Json => json(config, bytes),
        Format::Arrow => arrow(config, bytes),
    }
}

fn skip_lines(mut bytes: &[u8], lines: u64) -> &[u8] {
    for _ in 0..lines {
        match bytes.iter().position(|b| *b == b'\n') {
            Some(at) => bytes = &bytes[at + 1..],
            None => return &[],
        }
    }
    bytes
}

fn finish(
    config: &Read,
    names: Vec<String>,
    types: Vec<ColumnType>,
    declared: Vec<bool>,
    rows: Vec<Row>,
    header: Option<Vec<u8>>,
    bytes: u64,
) -> Result<Input> {
    let mut seen = std::collections::HashSet::new();
    for name in &names {
        if name.is_empty() {
            return Err(schema_error("a column has no name"));
        }
        if !seen.insert(name) {
            return Err(schema_error(format!("column {name:?} appears twice")));
        }
    }
    if let Some(column) = config.key.iter().find(|k| !names.contains(k)) {
        return Err(Error::config(format!(
            "key column {column:?} does not exist; the columns are {}",
            names.join(", ")
        )));
    }
    let fields = names
        .into_iter()
        .zip(types)
        .map(|(name, ty)| Field::new(name.clone(), ty, !config.key.contains(&name)))
        .collect();
    Ok(Input { schema: Schema { fields }, key: config.key.clone(), declared, rows, header, bytes })
}

// ---- CSV ----

struct FieldText {
    text: String,
    quoted: bool,
}

struct CsvRow {
    fields: Vec<FieldText>,
    line: u64,
    raw: Vec<u8>,
    /// Text after a closing quote, and the like.
    bad: Option<String>,
}

/// Splits CSV into rows. A quote that is never closed fails the whole input, as
/// everything after it would be lost; anything else wrong is one bad row.
fn csv_rows(config: &Read, bytes: &[u8]) -> Result<Vec<CsvRow>> {
    let (delimiter, quote) = (config.delimiter, config.quote);
    let mut rows = vec![];
    let (mut i, mut line) = (0usize, 1u64 + config.skip_rows);
    while i < bytes.len() {
        // A final line break ends the last row; it does not begin another.
        if bytes[i..] == *b"\n" || bytes[i..] == *b"\r\n" {
            break;
        }
        let (start, start_line) = (i, line);
        let mut fields = vec![];
        let mut bad = None;
        loop {
            let mut text = Vec::new();
            let quoted = quote.is_some_and(|q| bytes.get(i) == Some(&q));
            if quoted {
                let q = quote.expect("quoted");
                i += 1;
                loop {
                    match bytes.get(i) {
                        None => {
                            return Err(bad_data(format!(
                                "stdin line {start_line}: a quote is never closed, so the \
                                 rest of the input cannot be understood"
                            )));
                        }
                        Some(&b) if b == q && bytes.get(i + 1) == Some(&q) => {
                            text.push(q);
                            i += 2;
                        }
                        Some(&b) if b == q => {
                            i += 1;
                            break;
                        }
                        Some(&b) => {
                            if b == b'\n' {
                                line += 1;
                            }
                            text.push(b);
                            i += 1;
                        }
                    }
                }
                // Only a delimiter or the end of the row may follow a closing quote.
                match bytes.get(i) {
                    None | Some(b'\n') => {}
                    Some(b'\r') if bytes.get(i + 1) == Some(&b'\n') => {}
                    Some(&b) if b == delimiter => {}
                    Some(_) => {
                        bad.get_or_insert_with(|| "text after a closing quote".to_string());
                        while let Some(&b) = bytes.get(i) {
                            if b == delimiter || b == b'\n' {
                                break;
                            }
                            text.push(b);
                            i += 1;
                        }
                    }
                }
            } else {
                while let Some(&b) = bytes.get(i) {
                    if b == delimiter || b == b'\n' {
                        break;
                    }
                    if b == b'\r' && bytes.get(i + 1) == Some(&b'\n') {
                        break;
                    }
                    text.push(b);
                    i += 1;
                }
            }
            let text = match String::from_utf8(text) {
                Ok(text) => text,
                Err(_) => {
                    bad.get_or_insert_with(|| "not valid UTF-8".to_string());
                    String::new()
                }
            };
            fields.push(FieldText { text, quoted });
            match bytes.get(i) {
                Some(&b) if b == delimiter => i += 1,
                Some(b'\r') => {
                    i += 2;
                    line += 1;
                    break;
                }
                Some(b'\n') => {
                    i += 1;
                    line += 1;
                    break;
                }
                _ => break,
            }
            // A trailing delimiter means one more, empty, field.
            if i >= bytes.len() {
                fields.push(FieldText { text: String::new(), quoted: false });
                break;
            }
        }
        let raw = bytes[start..i].to_vec();
        rows.push(CsvRow { fields, line: start_line, raw, bad });
    }
    Ok(rows)
}

fn csv(config: &Read, bytes: &[u8]) -> Result<Input> {
    let mut rows = csv_rows(config, bytes)?.into_iter();
    let (names, header) = if config.header {
        match rows.next() {
            Some(head) => {
                if let Some(why) = head.bad {
                    return Err(bad_data(format!("stdin line {}: {why}", head.line)));
                }
                (head.fields.into_iter().map(|f| f.text).collect::<Vec<_>>(), Some(head.raw))
            }
            None => {
                return Err(bad_data(
                    "stdin is empty, so there is no header row to take column names from. \
                     Pipe CSV with a header, or set header: false and columns",
                ));
            }
        }
    } else {
        (config.columns.clone().unwrap_or_default(), None)
    };
    let data: Vec<CsvRow> = rows.collect();
    let names = if names.is_empty() {
        let width = data.first().map_or(0, |r| r.fields.len());
        if width == 0 {
            return Err(bad_data(
                "stdin is empty, so there are no columns. Set columns to name them",
            ));
        }
        (1..=width).map(|n| format!("column{n}")).collect()
    } else {
        names
    };
    if let Some(column) = config.types.keys().find(|c| !names.contains(c)) {
        return Err(Error::config(format!(
            "types sets {column:?}, which is not a column; the columns are {}",
            names.join(", ")
        )));
    }
    let value = |f: &FieldText| -> Option<Value> {
        let null = config.nulls.iter().any(|n| n == f.text.as_bytes());
        if null && (!f.quoted || config.quoted_null) {
            None
        } else {
            Some(Value::Text(f.text.clone()))
        }
    };
    // Work out types from the sample, as the csv connector does.
    let mut guesses: Vec<TextGuess> = names.iter().map(|_| TextGuess::default()).collect();
    for row in data.iter().filter(|r| r.bad.is_none()).take(config.sample_rows as usize) {
        for (guess, field) in guesses.iter_mut().zip(&row.fields) {
            if let Some(Value::Text(text)) = value(field) {
                guess.add(text.as_bytes());
            }
        }
    }
    let (mut types, mut declared) = (vec![], vec![]);
    for (name, guess) in names.iter().zip(&guesses) {
        match config.types.get(name) {
            Some(ty) => {
                types.push(ty.clone());
                declared.push(true);
            }
            None => {
                types.push(if config.infer_types { guess.ty() } else { ColumnType::Text });
                declared.push(false);
            }
        }
    }
    let rows = data
        .into_iter()
        .map(|row| {
            let bad = row.bad.clone().or_else(|| {
                let wrong = row.fields.len() > names.len()
                    || (row.fields.len() < names.len() && !config.short_rows_null);
                wrong.then(|| {
                    format!("{} fields, but there are {} columns", row.fields.len(), names.len())
                })
            });
            match bad {
                Some(reason) => Row::Bad { reason, column: None, line: row.line, raw: row.raw },
                None => {
                    let mut values: Vec<Option<Value>> = row.fields.iter().map(value).collect();
                    values.resize(names.len(), None);
                    Row::Good { values, line: row.line, raw: row.raw }
                }
            }
        })
        .collect();
    finish(config, names, types, declared, rows, header, bytes.len() as u64)
}

// ---- JSON ----

/// A JSON value with its text kept, so numbers and nested values lose nothing.
#[derive(Debug, Clone)]
enum Node {
    Null,
    Bool(bool),
    Number(String),
    Text(String),
    /// Items, and the whole value as written for a json column.
    Array(Vec<Node>, String),
    Object(Vec<(String, Node)>, String),
}

struct Parser<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Parser<'_> {
    fn ws(&mut self) {
        while self.bytes.get(self.at).is_some_and(u8::is_ascii_whitespace) {
            self.at += 1;
        }
    }
    fn peek(&mut self) -> Option<u8> {
        self.ws();
        self.bytes.get(self.at).copied()
    }
    fn expect(&mut self, byte: u8) -> std::result::Result<(), String> {
        if self.peek() == Some(byte) {
            self.at += 1;
            Ok(())
        } else {
            Err(format!("expected {:?}", char::from(byte)))
        }
    }
    fn literal(&mut self, word: &str) -> std::result::Result<(), String> {
        self.ws();
        if self.bytes[self.at..].starts_with(word.as_bytes()) {
            self.at += word.len();
            Ok(())
        } else {
            Err("not valid JSON".into())
        }
    }
    fn string(&mut self) -> std::result::Result<String, String> {
        self.ws();
        let start = self.at;
        if self.bytes.get(self.at) != Some(&b'"') {
            return Err("expected a string".into());
        }
        self.at += 1;
        loop {
            match self.bytes.get(self.at) {
                None => return Err("a string is never closed".into()),
                Some(b'\\') => self.at += 2,
                Some(b'"') => {
                    self.at += 1;
                    break;
                }
                Some(_) => self.at += 1,
            }
        }
        let token =
            std::str::from_utf8(&self.bytes[start..self.at]).map_err(|_| "not valid UTF-8")?;
        serde_json::from_str(token).map_err(|_| "not a valid JSON string".to_string())
    }
    fn number(&mut self) -> std::result::Result<String, String> {
        self.ws();
        let start = self.at;
        let digit = |p: &Parser| p.bytes.get(p.at).is_some_and(u8::is_ascii_digit);
        if self.bytes.get(self.at) == Some(&b'-') {
            self.at += 1;
        }
        match self.bytes.get(self.at) {
            Some(b'0') => self.at += 1,
            Some(b'1'..=b'9') => {
                while digit(self) {
                    self.at += 1;
                }
            }
            _ => return Err("not a valid JSON number".into()),
        }
        if self.bytes.get(self.at) == Some(&b'.') {
            self.at += 1;
            if !digit(self) {
                return Err("not a valid JSON number".into());
            }
            while digit(self) {
                self.at += 1;
            }
        }
        if matches!(self.bytes.get(self.at), Some(b'e' | b'E')) {
            self.at += 1;
            if matches!(self.bytes.get(self.at), Some(b'+' | b'-')) {
                self.at += 1;
            }
            if !digit(self) {
                return Err("not a valid JSON number".into());
            }
            while digit(self) {
                self.at += 1;
            }
        }
        Ok(String::from_utf8_lossy(&self.bytes[start..self.at]).into_owned())
    }
    fn value(&mut self, depth: usize) -> std::result::Result<Node, String> {
        if depth > 128 {
            return Err("JSON nested more than 128 deep".into());
        }
        self.ws();
        let start = self.at;
        let node = match self.peek() {
            Some(b'{') => {
                self.at += 1;
                let mut pairs = vec![];
                if self.peek() == Some(b'}') {
                    self.at += 1;
                } else {
                    loop {
                        let key = self.string()?;
                        self.expect(b':')?;
                        let value = self.value(depth + 1)?;
                        pairs.push((key, value));
                        match self.peek() {
                            Some(b',') => self.at += 1,
                            Some(b'}') => {
                                self.at += 1;
                                break;
                            }
                            _ => return Err("expected , or } in an object".into()),
                        }
                    }
                }
                let raw = String::from_utf8_lossy(&self.bytes[start..self.at]).into_owned();
                Node::Object(pairs, raw)
            }
            Some(b'[') => {
                self.at += 1;
                let mut items = vec![];
                if self.peek() == Some(b']') {
                    self.at += 1;
                } else {
                    loop {
                        items.push(self.value(depth + 1)?);
                        match self.peek() {
                            Some(b',') => self.at += 1,
                            Some(b']') => {
                                self.at += 1;
                                break;
                            }
                            _ => return Err("expected , or ] in a list".into()),
                        }
                    }
                }
                let raw = String::from_utf8_lossy(&self.bytes[start..self.at]).into_owned();
                Node::Array(items, raw)
            }
            Some(b'"') => Node::Text(self.string()?),
            Some(b't') => {
                self.literal("true")?;
                Node::Bool(true)
            }
            Some(b'f') => {
                self.literal("false")?;
                Node::Bool(false)
            }
            Some(b'n') => {
                self.literal("null")?;
                Node::Null
            }
            Some(b'-' | b'0'..=b'9') => Node::Number(self.number()?),
            _ => return Err("not valid JSON".into()),
        };
        Ok(node)
    }
    fn done(&mut self) -> bool {
        self.peek().is_none()
    }
}

/// One record before its columns are known.
struct Record {
    pairs: Vec<(String, Value)>,
    line: u64,
    raw: Vec<u8>,
    bad: Option<String>,
}

fn record(node: Node, line: u64, raw: Vec<u8>) -> Record {
    match node {
        Node::Object(pairs, _) => {
            let mut seen = std::collections::HashSet::new();
            let mut bad = None;
            let pairs = pairs
                .into_iter()
                .map(|(key, value)| {
                    if !seen.insert(key.clone()) {
                        bad = Some(format!("key {key:?} is there twice"));
                    }
                    let value = match value {
                        Node::Null => Value::Null,
                        Node::Bool(v) => Value::Bool(v),
                        Node::Number(v) => Value::Number(v),
                        Node::Text(v) => Value::Text(v),
                        Node::Array(_, raw) | Node::Object(_, raw) => Value::Json(raw),
                    };
                    (key, value)
                })
                .collect();
            Record { pairs, line, raw, bad }
        }
        _ => Record { pairs: vec![], line, raw, bad: Some("a record is not a JSON object".into()) },
    }
}

fn json_records(config: &Read, bytes: &[u8]) -> Result<Vec<Record>> {
    let text = std::str::from_utf8(bytes).map_err(|_| bad_data("stdin is not valid UTF-8"))?;
    let trimmed = text.trim_start();
    if !config.records.is_empty() {
        // One or more objects, each holding the list at the records path.
        let mut parser = Parser { bytes, at: 0 };
        let mut out = vec![];
        let mut line = 1u64;
        while !parser.done() {
            let start = parser.at;
            let node = parser
                .value(0)
                .map_err(|why| bad_data(format!("stdin: {why}, so the records cannot be found")))?;
            let raw = bytes[start..parser.at].to_vec();
            let mut node = node;
            for key in &config.records {
                node = match node {
                    Node::Object(pairs, _) => {
                        pairs.into_iter().find(|(k, _)| k == key).map(|(_, v)| v).ok_or_else(
                            || {
                                bad_data(format!(
                                    "stdin has no list at records path {:?}",
                                    config.records.join(".")
                                ))
                            },
                        )?
                    }
                    _ => {
                        return Err(bad_data(format!(
                            "stdin has no list at records path {:?}",
                            config.records.join(".")
                        )));
                    }
                };
            }
            match node {
                Node::Array(items, _) => {
                    for item in items {
                        out.push(record(item, line, raw.clone()));
                        line += 1;
                    }
                }
                _ => {
                    return Err(bad_data(format!(
                        "records path {:?} does not lead to a list",
                        config.records.join(".")
                    )));
                }
            }
        }
        return Ok(out);
    }
    if trimmed.starts_with('[') {
        let mut parser = Parser { bytes, at: 0 };
        let node = parser
            .value(0)
            .map_err(|why| bad_data(format!("stdin: {why}, so the list cannot be understood")))?;
        if !parser.done() {
            return Err(bad_data("stdin: text after the list of records"));
        }
        return match node {
            Node::Array(items, _) => Ok(items
                .into_iter()
                .enumerate()
                .map(|(i, item)| {
                    let raw = match &item {
                        Node::Object(_, raw) | Node::Array(_, raw) => raw.as_bytes().to_vec(),
                        _ => vec![],
                    };
                    record(item, i as u64 + 1, raw)
                })
                .collect()),
            _ => unreachable!("starts with ["),
        };
    }
    // One object on each line. A line that is not valid JSON is one bad row.
    let mut out = vec![];
    for (i, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let mut parser = Parser { bytes: line.as_bytes(), at: 0 };
        let parsed = parser.value(0).and_then(|node| {
            if parser.done() {
                Ok(node)
            } else {
                Err("text after the record".into())
            }
        });
        let raw = line.as_bytes().to_vec();
        out.push(match parsed {
            Ok(node) => record(node, i as u64 + 1 + config.skip_rows, raw),
            Err(why) => {
                Record { pairs: vec![], line: i as u64 + 1 + config.skip_rows, raw, bad: Some(why) }
            }
        });
    }
    Ok(out)
}

/// What the sample says a JSON column holds, as the json connector works it out.
#[derive(Default)]
struct JsonGuess {
    kinds: u8,
    dates: TextGuess,
    /// Every number so far is a whole number that fits 64 bits.
    whole: bool,
    /// Every number so far is held exactly by a double.
    exact: bool,
    any: bool,
}

const BOOL: u8 = 1;
const NUMBER: u8 = 2;
const TEXT: u8 = 4;
const JSON: u8 = 8;

impl JsonGuess {
    fn add(&mut self, value: &Value) {
        if value.is_null() {
            return;
        }
        if !self.any {
            self.whole = true;
            self.exact = true;
            self.dates = TextGuess::dates();
        }
        self.any = true;
        match value {
            Value::Bool(_) => self.kinds |= BOOL,
            Value::Number(n) => {
                self.kinds |= NUMBER;
                self.whole &= n.parse::<i64>().is_ok();
                self.exact &= exact_float(n.as_bytes()).is_ok();
            }
            Value::Text(t) => {
                // "NaN" and friends among numbers are numbers.
                if matches!(t.as_str(), "NaN" | "Infinity" | "-Infinity") {
                    self.kinds |= NUMBER;
                    self.whole = false;
                } else {
                    self.kinds |= TEXT;
                    self.dates.add(t.as_bytes());
                }
            }
            Value::Json(_) => self.kinds |= JSON,
            Value::Null => unreachable!("returned above"),
        }
    }
    fn ty(&self) -> ColumnType {
        match (self.any, self.kinds) {
            (false, _) => ColumnType::Json,
            (true, BOOL) => ColumnType::Bool,
            (true, NUMBER) if self.whole => ColumnType::Int64,
            (true, NUMBER) if self.exact => ColumnType::Float64,
            (true, NUMBER) => ColumnType::NumericText,
            (true, TEXT) => match self.dates.ty() {
                ColumnType::Text => ColumnType::Text,
                ty => ty,
            },
            _ => ColumnType::Json,
        }
    }
}

fn json(config: &Read, bytes: &[u8]) -> Result<Input> {
    let records = json_records(config, bytes)?;
    // Columns in the order the sample first shows them, then any only types names.
    let mut names: Vec<String> = vec![];
    let mut guesses: BTreeMap<String, JsonGuess> = BTreeMap::new();
    for record in records.iter().filter(|r| r.bad.is_none()).take(config.sample_rows as usize) {
        for (key, value) in &record.pairs {
            if !names.contains(key) {
                names.push(key.clone());
            }
            guesses.entry(key.clone()).or_default().add(value);
        }
    }
    for column in config.types.keys() {
        if !names.contains(column) {
            names.push(column.clone());
        }
    }
    if names.is_empty() {
        return Err(bad_data(
            "stdin holds no JSON records, so there are no columns. Pipe records, or set \
             types to name the columns of an empty stream",
        ));
    }
    let (mut types, mut declared) = (vec![], vec![]);
    for name in &names {
        match config.types.get(name) {
            Some(ty) => {
                types.push(ty.clone());
                declared.push(true);
            }
            None => {
                types.push(guesses.get(name).map_or(ColumnType::Json, JsonGuess::ty));
                declared.push(false);
            }
        }
    }
    let rows = records
        .into_iter()
        .map(|record| {
            if let Some(reason) = record.bad {
                return Row::Bad { reason, column: None, line: record.line, raw: record.raw };
            }
            let mut values: Vec<Option<Value>> = vec![None; names.len()];
            for (key, value) in record.pairs {
                match names.iter().position(|n| n == &key) {
                    Some(at) => values[at] = Some(value),
                    // Kept, so the read can reject it unless columns were chosen.
                    None => {
                        return Row::Bad {
                            reason: format!(
                                "key {key:?} is not among the columns; set its type in \
                                 types, or sample_rows: 0"
                            ),
                            column: Some(key),
                            line: record.line,
                            raw: record.raw,
                        };
                    }
                }
            }
            Row::Good { values, line: record.line, raw: record.raw }
        })
        .collect();
    finish(config, names, types, declared, rows, None, bytes.len() as u64)
}

// ---- Arrow ----

fn arrow(config: &Read, bytes: &[u8]) -> Result<Input> {
    use elver_sdk::arrow::ipc::reader::StreamReader;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Err(bad_data("stdin is empty, so there is no Arrow stream to read"));
    }
    let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|e| bad_data(format!("stdin is not an Arrow IPC stream: {e}")))?;
    let arrow_schema = reader.schema();
    let schema = elver_sdk::convert::from_arrow(&arrow_schema)?;
    let names: Vec<String> = schema.fields.iter().map(|f| f.name.clone()).collect();
    for (column, ty) in &config.types {
        match schema.fields.iter().find(|f| &f.name == column) {
            Some(field) if &field.ty == ty => {}
            Some(field) => {
                return Err(Error::config(format!(
                    "types sets {column:?} to {ty:?}, but the Arrow stream holds {:?}; \
                     Arrow carries its own types",
                    field.ty
                )));
            }
            None => {
                return Err(Error::config(format!(
                    "types sets {column:?}, which is not a column; the columns are {}",
                    names.join(", ")
                )));
            }
        }
    }
    // Batches are turned into rows of text, so every format reads the same way after
    // this. The values are exact: see write.rs for how each type is shown.
    let mut rows = vec![];
    let mut line = 0u64;
    for batch in reader {
        let batch = batch.map_err(|e| bad_data(format!("stdin Arrow stream is broken: {e}")))?;
        let targets: Vec<crate::write::Target> = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| crate::write::Target { from: Some(i), ty: f.ty.clone() })
            .collect();
        for r in 0..batch.num_rows() {
            line += 1;
            let values = targets
                .iter()
                .map(|target| {
                    let cells = elver_files::write::Cells::of(target, &batch);
                    if cells.is_null(r) {
                        None
                    } else {
                        let mut out = Vec::new();
                        cells.show(r, b'T', &mut out).ok()?;
                        Some(Value::Text(String::from_utf8(out).ok()?))
                    }
                })
                .collect();
            rows.push(Row::Good { values, line, raw: vec![] });
        }
    }
    let types = schema.fields.iter().map(|f| f.ty.clone()).collect();
    let declared = vec![true; names.len()];
    finish(config, names, types, declared, rows, None, bytes.len() as u64)
}
