//! Rows a source cannot represent: what is wrong with them, and keeping them until they are sent.

use crate::lane::LaneWriter;
use crate::protocol::{Error, Result};
use crate::rows::Column;
use arrow::array::{make_array, Array, ArrayRef};
use arrow::datatypes::DataType;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Seek, Write};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

/// How much is held in memory for each stream. The rest goes to a file.
const MEMORY: usize = 4 << 20;
/// A longer row is saved without its content.
const MAX_RAW: usize = 1 << 20;

/// Why a row cannot be loaded, and which one it is. None of it may contain values of the row,
/// except [`raw`](Self::raw).
#[derive(Debug, Clone, Default)]
pub struct Reject<'a> {
    reason: String,
    source: Option<String>,
    line: Option<(&'static str, u64)>,
    until: Option<u64>,
    column: Option<String>,
    raw: Option<Raw<'a>>,
}

/// A row as it was before it was read.
#[derive(Debug, Clone)]
pub struct Raw<'a> {
    /// What it is written in, such as `csv` or `json`.
    pub format: &'static str,
    pub bytes: std::borrow::Cow<'a, [u8]>,
    /// What comes before the first row of its file, so that rows can be made a file again.
    pub header: Option<&'a [u8]>,
}

impl<'a> Reject<'a> {
    pub fn new(reason: impl Into<String>) -> Self {
        Self { reason: reason.into(), ..Self::default() }
    }
    /// A null in a column that [`LaneWriter::required`] names.
    pub fn missing(column: impl Into<String>) -> Self {
        Self::new("null, but this column needs a value").column(column)
    }
    /// For rows that are read as columns. `why` is `None` for a null where a value is needed, and
    /// `row` is the row as a JSON object, which is only made if `out` keeps it.
    pub fn value<W: Write>(
        out: &LaneWriter<W>,
        column: &str,
        why: Option<&str>,
        row: impl FnOnce() -> Vec<u8>,
    ) -> Self {
        let reject = match why {
            Some(why) => Self::new(why).column(column),
            None => Self::missing(column),
        };
        match out.keeps_rejected() {
            true => reject.raw(Raw { format: "json", bytes: row().into(), header: None }),
            false => reject,
        }
    }
    /// The file or table it comes from.
    pub fn of(mut self, source: impl Into<String>) -> Self {
        self.source = Some(source.into());
        self
    }
    /// `unit` is what is counted, such as `line` or `row`. The first is number 1.
    pub fn at(mut self, unit: &'static str, number: u64) -> Self {
        self.line = Some((unit, number));
        self
    }
    /// The row goes on up to this line.
    pub fn until(mut self, number: u64) -> Self {
        self.until = Some(number);
        self
    }
    pub fn column(mut self, name: impl Into<String>) -> Self {
        self.column = Some(name.into());
        self
    }
    /// Only needed if [`LaneWriter::keeps_rejected`].
    pub fn raw(mut self, raw: Raw<'a>) -> Self {
        self.raw = Some(raw);
        self
    }

    pub(crate) fn message(&self) -> String {
        let mut out = String::new();
        let comma = |out: &mut String| {
            if !out.is_empty() {
                out.push_str(", ");
            }
        };
        if let Some(source) = &self.source {
            out.push_str(source);
        }
        if let Some((unit, n)) = &self.line {
            comma(&mut out);
            let _ = match self.until.filter(|last| last > n) {
                Some(last) => write!(out, "{unit}s {n} to {last}"),
                None => write!(out, "{unit} {n}"),
            };
        }
        if let Some(column) = &self.column {
            comma(&mut out);
            let _ = write!(out, "column {column:?}");
        }
        if !out.is_empty() {
            out.push_str(": ");
        }
        out + &self.reason
    }
}

impl From<String> for Reject<'_> {
    fn from(reason: String) -> Self {
        Self::new(reason)
    }
}
impl From<&str> for Reject<'_> {
    fn from(reason: &str) -> Self {
        Self::new(reason)
    }
}

/// A row of Arrow columns as a JSON object, for sources that never had it as text. Whole numbers
/// and booleans stay what they are; everything else becomes text, so that no digit is lost.
pub fn json_row<'n>(
    columns: impl IntoIterator<Item = (&'n str, &'n ArrayRef)>,
    row: usize,
) -> Vec<u8> {
    json_object(columns.into_iter().map(|(name, array)| (name, json_value(array, row))))
}

fn temporal(array: &ArrayRef) -> bool {
    use DataType::*;
    matches!(array.data_type(), Date32 | Date64 | Time32(_) | Time64(_) | Timestamp(..))
}

/// One value of [`json_row`].
pub fn json_value(array: &ArrayRef, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    let text = |array: &ArrayRef, row| -> Option<String> {
        let options = FormatOptions::default();
        // Arrow knows zones by name only with a large table of them. What it holds is always UTC.
        if let DataType::Timestamp(unit, Some(_)) = array.data_type() {
            let plain = array.to_data().into_builder().data_type(DataType::Timestamp(*unit, None));
            let plain = make_array(plain.build().ok()?);
            let shown = ArrayFormatter::try_new(&plain, &options).ok()?.value(row).try_to_string();
            return Some(shown.ok()? + "Z");
        }
        ArrayFormatter::try_new(array, &options).ok()?.value(row).try_to_string().ok()
    };
    // Dates and times that no calendar has are shown as the number they are stored as.
    // Arrow's `cast` could do this too, but would double the size of small connectors.
    let number = || match array.data_type().primitive_width().filter(|_| temporal(array))? {
        4 => Some(array.to_data().buffer::<i32>(0)[row].to_string()),
        8 => Some(array.to_data().buffer::<i64>(0)[row].to_string()),
        _ => None,
    };
    let Some(shown) = text(array, row).or_else(number) else {
        return Value::String(format!("(a {} that cannot be shown)", array.data_type()));
    };
    let plain = array.data_type().is_integer() || *array.data_type() == DataType::Boolean;
    match plain.then(|| serde_json::from_str(&shown).ok()).flatten() {
        Some(plain) => plain,
        None => Value::String(shown),
    }
}

/// A JSON object with its fields in this order, which `serde_json` does not keep.
pub fn json_object<'n>(fields: impl IntoIterator<Item = (&'n str, Value)>) -> Vec<u8> {
    let mut out = String::from("{");
    for (i, (name, value)) in fields.into_iter().enumerate() {
        let (comma, name) = (if i > 0 { "," } else { "" }, Value::from(name));
        let _ = write!(out, "{comma}{name}:{value}");
    }
    out.push('}');
    out.into_bytes()
}

#[derive(Serialize, Deserialize)]
struct Record {
    id: String,
    source: Option<String>,
    line: Option<u64>,
    column: Option<String>,
    reason: String,
    raw: Option<String>,
    format: Option<String>,
    header: Option<String>,
}

/// Rejected rows of one stream, until they are asked for.
pub(crate) struct Kept {
    stream: String,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    /// One JSON object on each line.
    memory: Vec<u8>,
    file: Option<File>,
}

fn text(bytes: &[u8]) -> Option<&str> {
    // Many databases cannot store a zero byte in text.
    std::str::from_utf8(bytes).ok().filter(|t| !t.contains('\0'))
}

fn base64(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for part in bytes.chunks(3) {
        let n = part.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - part.len()));
        for i in 0..4 {
            let digit = DIGITS[(n >> (18 - 6 * i)) as usize & 63];
            out.push(if i <= part.len() { digit as char } else { '=' });
        }
    }
    out
}

/// A file nobody else can open, which is gone when it is closed.
fn hidden_file() -> Result<File> {
    static COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let at = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let name = format!("elver-rejected-{}-{n}-{at:x}", std::process::id());
    let path = std::env::temp_dir().join(name);
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let failed = |e: std::io::Error| Error::from(e).context(path.display());
    let file = options.open(&path).map_err(failed)?;
    std::fs::remove_file(&path).map_err(failed)?;
    Ok(file)
}

impl Kept {
    pub fn new(stream: String) -> Self {
        Self { stream, inner: Mutex::default() }
    }

    pub fn add(&self, r: Reject<'_>) -> Result<()> {
        let mut hash = DefaultHasher::new();
        let raw = r.raw.as_ref();
        (&self.stream, &r.source, r.line, &r.column, raw.map(|r| &r.bytes)).hash(&mut hash);
        let id = hash.finish();
        // Both halves see all of it, in another order.
        (id, &r.reason, raw.map(|r| &r.bytes)).hash(&mut hash);
        let id = format!("{id:016x}{:016x}", hash.finish());

        let (mut raw_text, mut format, mut header, mut reason) = (None, None, None, r.reason);
        match raw {
            Some(raw) if raw.bytes.len() > MAX_RAW => reason += " (too long to be saved)",
            Some(raw) => {
                let head = raw.header.map_or(Some(None), |h| text(h).map(Some));
                if let (Some(row), Some(head)) = (text(&raw.bytes), head) {
                    (raw_text, header) = (Some(row.into()), head.map(String::from));
                    format = Some(raw.format.into());
                } else {
                    raw_text = Some(base64(&raw.bytes));
                    header = raw.header.map(base64);
                    format = Some(format!("{} base64", raw.format));
                }
            }
            None => {}
        }
        let record = Record {
            id,
            source: r.source.map(|s| s.replace('\0', "")),
            line: r.line.map(|l| l.1),
            column: r.column.map(|s| s.replace('\0', "")),
            reason: reason.replace('\0', ""),
            raw: raw_text,
            format,
            header,
        };
        let mut line = serde_json::to_vec(&record).expect("serializable");
        line.push(b'\n');
        let mut inner = self.inner.lock().unwrap();
        inner.memory.extend_from_slice(&line);
        if inner.memory.len() > MEMORY {
            if inner.file.is_none() {
                inner.file = Some(hidden_file()?);
            }
            let Inner { memory, file } = &mut *inner;
            file.as_mut().expect("just made").write_all(memory)?;
            memory.clear();
        }
        Ok(())
    }

    /// Sends all of them, and forgets them.
    pub fn send<W: Write>(&self, out: &mut LaneWriter<W>, run_id: &str) -> Result<()> {
        let Inner { memory, file } = std::mem::take(&mut *self.inner.lock().unwrap());
        let at = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_micros()) as i64;
        let mut rows = out.rows();
        let mut each = |line: &[u8]| -> Result<()> {
            let r: Record = serde_json::from_slice(line)
                .map_err(|e| Error::fatal(format!("a saved bad row cannot be read: {e}")))?;
            let text = |c: &mut Column, v: Option<&str>| match (c, v) {
                (Column::Text(c), v) => c.append_option(v),
                _ => unreachable!("the schema says text"),
            };
            let [id, run, when, source, number, column, reason, raw, format, header] =
                rows.columns()
            else {
                return Err(Error::fatal("not a lane for rejected rows"));
            };
            text(id, Some(&r.id));
            text(run, Some(run_id));
            if let Column::Timestamp(when) = when {
                when.append_value(at);
            }
            text(source, r.source.as_deref());
            if let Column::Int64(number) = number {
                number.append_option(r.line.and_then(|n| i64::try_from(n).ok()));
            }
            text(column, r.column.as_deref());
            text(reason, Some(&r.reason));
            text(raw, r.raw.as_deref());
            text(format, r.format.as_deref());
            text(header, r.header.as_deref());
            rows.end_row()
        };
        if let Some(mut file) = file {
            file.rewind()?;
            for line in BufReader::new(file).split(b'\n') {
                each(&line?)?;
            }
        }
        for line in memory.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            each(line)?;
        }
        rows.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::convert::to_arrow;
    use crate::protocol::errors_schema;
    use arrow::array::{AsArray, Int64Array, StringArray, TimestampSecondArray};
    use arrow::ipc::reader::StreamReader;
    use std::sync::Arc;

    #[test]
    fn messages_say_where() {
        let r = Reject::new("not a number").of("a.csv").at("line", 3).column("x");
        assert_eq!(r.message(), "a.csv, line 3, column \"x\": not a number");
        assert_eq!(r.until(5).message(), "a.csv, lines 3 to 5, column \"x\": not a number");
        assert_eq!(Reject::from("why".to_string()).message(), "why");
    }

    #[test]
    fn base64_is_what_others_read() {
        for (plain, coded) in [("", ""), ("f", "Zg=="), ("fo", "Zm8="), ("foo", "Zm9v")] {
            assert_eq!(base64(plain.as_bytes()), coded);
        }
        assert_eq!(base64(&[0xff, 0xfe, 0xfd, 0xfc]), "//79/A==");
    }

    #[test]
    fn a_row_becomes_json_without_losing_digits() {
        let n: ArrayRef = Arc::new(Int64Array::from(vec![Some(9_007_199_254_740_993), None]));
        let t: ArrayRef = Arc::new(StringArray::from(vec!["a\"b", "c"]));
        let row = |i| String::from_utf8(json_row([("n", &n), ("t", &t)], i)).unwrap();
        assert_eq!(row(0), r#"{"n":9007199254740993,"t":"a\"b"}"#);
        assert_eq!(row(1), r#"{"n":null,"t":"c"}"#);
        let odd: ArrayRef = Arc::new(TimestampSecondArray::from(vec![i64::MAX]));
        assert_eq!(json_value(&odd, 0), i64::MAX.to_string());
        let odd: ArrayRef = Arc::new(TimestampSecondArray::from(vec![0, i64::MAX]).slice(1, 1));
        assert_eq!(json_value(&odd, 0), i64::MAX.to_string());
    }

    /// More than fits in memory, with every kind of content.
    #[test]
    fn what_is_kept_comes_back_once() {
        let kept = Kept::new("t".into());
        let long = vec![b'x'; 700_000];
        for i in 0..20u64 {
            let bytes = match i {
                0 => vec![0xff, b'a'],
                1 => vec![b'y'; MAX_RAW + 1],
                2 => b"a\nb\0".to_vec(),
                _ => long.clone(),
            };
            let raw = Raw { format: "csv", bytes: bytes.into(), header: Some(b"id\n") };
            kept.add(Reject::new("bad").of("f").at("line", i).raw(raw)).unwrap();
        }
        assert!(kept.inner.lock().unwrap().file.is_some());
        let schema = to_arrow(&errors_schema());
        let read = || {
            let mut bytes = vec![];
            let mut out =
                LaneWriter::start(&mut bytes, "t", schema.clone(), 0, vec![], None).unwrap();
            kept.send(&mut out, "r1").unwrap();
            let (rows, _) = out.finish().unwrap();
            let mut input = &bytes[..];
            crate::protocol::lane::read_header(&mut input, "t").unwrap();
            let batches: Vec<_> =
                StreamReader::try_new(input, None).unwrap().map(Result::unwrap).collect();
            (rows, batches)
        };
        let (rows, batches) = read();
        assert_eq!(rows, 20);
        let column = |name: &str| -> Vec<Option<String>> {
            let each = batches.iter().flat_map(|b| b[name].as_string::<i32>().iter());
            each.map(|v| v.map(String::from)).collect()
        };
        let (raw, format) = (column("raw"), column("format"));
        assert_eq!((raw[0].as_deref(), format[0].as_deref()), (Some("/2E="), Some("csv base64")));
        assert_eq!((&raw[1], &format[1]), (&None, &None));
        assert_eq!(raw[2].as_deref(), Some("YQpiAA=="));
        assert!(raw[3..].iter().all(|r| r.as_ref().is_some_and(|r| r.len() == long.len())));
        assert_eq!(column("header")[3].as_deref(), Some("id\n"));
        assert_eq!(column("id").iter().collect::<std::collections::HashSet<_>>().len(), 20);
        assert_eq!(read().0, 0);
    }
}
