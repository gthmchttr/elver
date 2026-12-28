//! The conformance suite, with a small Python program as the system on both sides.
//!
//! The sandbox seeds a JSON state file per stream; the source command prints it as JSON lines
//! (current rows, or changes since the position it is given), and the sink command appends or
//! replaces a JSON-lines file, atomically and only once it has every row it was promised. The
//! connector never grades itself: seeding, applying changes and reading targets all happen here.

use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::text;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-command");

const SOURCE_PY: &str = r#"
import json, os, sys

base, position = sys.argv[1], sys.argv[2]
stream = os.environ["ELVER_STREAM"]
path = os.path.join(base, "source", stream + ".json")
if not os.path.exists(path):
    sys.exit(0)
with open(path) as f:
    state = json.load(f)

def emit(row, extra=None):
    parts = []
    for name, value in row.items():
        if isinstance(value, dict) and "$raw" in value:
            parts.append(json.dumps(name) + ":" + value["$raw"])
        else:
            parts.append(json.dumps(name) + ":" + json.dumps(value))
    if extra:
        for name, value in extra.items():
            parts.append(json.dumps(name) + ":" + json.dumps(value))
    sys.stdout.write("{" + ",".join(parts) + "}\n")

def write_position(value):
    out = os.environ.get("ELVER_POSITION_OUT")
    if out:
        with open(out, "w") as f:
            f.write(str(value))

if position == "":
    for row in state["rows"]:
        emit(row)
    if state.get("corrupt"):
        sys.stdout.write('{"id":"not-a-number","v":"x"}\n')
    write_position(state["seq"])
    sys.exit(0)

position = int(position)
if position < state.get("lost_before", 0):
    sys.stderr.write("ELVER_POSITION_LOST\n")
    sys.exit(3)
max_rows = os.environ.get("ELVER_MAX_ROWS") or ""
limit = int(max_rows) if max_rows else None
emitted = 0
last = position
for change in state["changes"]:
    if change["seq"] <= position:
        continue
    if limit is not None and emitted >= limit:
        break
    row = change["row"]
    if change["deleted"]:
        row = {name: (value if name in state["key"] else None) for name, value in row.items()}
    emit(row, {"_elver_deleted": change["deleted"], "_elver_seq": change["seq"]})
    emitted += 1
    last = change["seq"]
write_position(last if emitted else state["seq"])
"#;

const SINK_PY: &str = r#"
import os, sys

base = sys.argv[1]
stream = os.environ["ELVER_STREAM"]
mode = os.environ["ELVER_MODE"]
promised = int(os.environ["ELVER_ROWS"])
data = sys.stdin.read()
lines = [line for line in data.splitlines() if line.strip()]
if len(lines) != promised:
    sys.stderr.write("promised %d rows, got %d\n" % (promised, len(lines)))
    sys.exit(1)
folder = os.path.join(base, "target")
os.makedirs(folder, exist_ok=True)
path = os.path.join(folder, stream + ".jsonl")
old = []
if mode == "append" and os.path.exists(path):
    with open(path) as f:
        old = [line for line in f.read().splitlines() if line.strip()]
parent = int(os.environ.get("ELVER_CONNECTOR_PID") or 0)
if parent:
    try:
        os.kill(parent, 0)
    except OSError:
        sys.exit(1)
temp = path + ".tmp-" + str(os.getpid())
with open(temp, "w") as f:
    for line in old + lines:
        f.write(line + "\n")
    f.flush()
    os.fsync(f.fileno())
os.replace(temp, path)
marker = os.environ.get("ELVER_RECEIPT_OUT")
if marker:
    with open(marker, "a") as f:
        f.write(os.environ.get("ELVER_TARGET", stream) + "\n")
"#;

struct CommandHarness;

impl Harness for CommandHarness {
    fn command(&self) -> Command {
        Command::new(PROGRAM)
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        std::fs::create_dir_all(dir.join("source"))?;
        std::fs::create_dir_all(dir.join("target"))?;
        std::fs::write(dir.join("source.py"), SOURCE_PY)?;
        std::fs::write(dir.join("sink.py"), SINK_PY)?;
        Ok(Box::new(CommandSandbox { dir: dir.to_path_buf(), seeded: Mutex::new(BTreeMap::new()) }))
    }
}

struct CommandSandbox {
    dir: PathBuf,
    seeded: Mutex<BTreeMap<String, TableDef>>,
}

fn type_name(ty: &T) -> String {
    match ty {
        T::Bool => "bool".into(),
        T::Int16 => "smallint".into(),
        T::Int32 => "int".into(),
        T::Int64 => "bigint".into(),
        T::Float32 => "real".into(),
        T::Float64 => "double".into(),
        T::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        T::NumericText => "numeric".into(),
        T::Text => "text".into(),
        T::Binary => "binary".into(),
        T::Date => "date".into(),
        T::Time => "time".into(),
        T::Timestamp { utc: false } => "timestamp".into(),
        T::Timestamp { utc: true } => "timestamptz".into(),
        T::Uuid => "uuid".into(),
        T::Json => "json".into(),
    }
}

fn encode(ty: &T, cell: &Cell) -> Value {
    match (ty, cell) {
        (_, Cell::Null) => Value::Null,
        (_, Cell::Bool(b)) => json!(b),
        (T::Date, Cell::Int(days)) => json!(text::date(*days)),
        (T::Time, Cell::Int(micros)) => json!(text::time(*micros)),
        (T::Timestamp { utc }, Cell::Int(micros)) => {
            json!(text::timestamp(*micros, 'T', *utc).replace("+00:00", "Z"))
        }
        (_, Cell::Int(v)) => json!(v),
        (_, Cell::Float(bits)) => {
            let v = f64::from_bits(*bits);
            if v.is_nan() {
                json!("NaN")
            } else if v.is_infinite() {
                json!(if v > 0.0 { "inf" } else { "-inf" })
            } else {
                json!(v)
            }
        }
        (T::Decimal { scale, .. }, Cell::Decimal(unscaled)) => {
            json!({ "$raw": text::decimal(unscaled, *scale) })
        }
        (T::NumericText, Cell::Text(v)) => json!({ "$raw": v }),
        (T::Json, Cell::Text(v)) => json!({ "$raw": v }),
        (_, Cell::Text(v)) => json!(v),
        (T::Uuid, Cell::Bytes(bytes)) => json!(text::uuid(bytes)),
        (_, Cell::Bytes(bytes)) => json!(format!("\\x{}", text::hex(bytes))),
        _ => panic!("cannot encode {cell:?} as {ty:?}"),
    }
}

fn encode_row(table: &TableDef, row: &Row) -> Value {
    let mut map = Map::new();
    for (field, cell) in table.schema.fields.iter().zip(row) {
        if field.ty == T::Json && *cell == Cell::Null {
            continue;
        }
        map.insert(field.name.clone(), encode(&field.ty, cell));
    }
    Value::Object(map)
}

fn decode(ty: &T, value: &Value) -> Result<Cell> {
    let bad = |what: &str| Error::fatal(format!("target holds {value} for a {ty:?}: {what}"));
    Ok(match (ty, value) {
        (T::Json, Value::Null) => Cell::text("null"),
        (_, Value::Null) => Cell::Null,
        (_, Value::Bool(b)) => Cell::Bool(*b),
        (T::Float32, Value::Number(n)) => {
            Cell::float(n.to_string().parse::<f32>().map_err(|_| bad("not a real"))?.into())
        }
        (T::Float64, Value::Number(n)) => {
            Cell::float(n.to_string().parse::<f64>().map_err(|_| bad("not a double"))?)
        }
        (T::Float32 | T::Float64, Value::String(s)) => Cell::float(match s.as_str() {
            "NaN" => f64::NAN,
            "inf" => f64::INFINITY,
            "-inf" => f64::NEG_INFINITY,
            _ => return Err(bad("not a float")),
        }),
        (T::Decimal { scale, .. }, Value::Number(n)) => {
            text::parse_decimal(&n.to_string(), *scale).ok_or_else(|| bad("not a decimal"))?
        }
        (T::NumericText, Value::Number(n)) => Cell::text(n.to_string()),
        (T::NumericText, Value::String(s)) => Cell::text(s.clone()),
        (_, Value::Number(n)) => {
            Cell::Int(n.to_string().parse().map_err(|_| bad("not a whole number"))?)
        }
        (T::Date, Value::String(s)) => text::parse_date(s).ok_or_else(|| bad("not a date"))?,
        (T::Time, Value::String(s)) => text::parse_time(s).ok_or_else(|| bad("not a time"))?,
        (T::Timestamp { utc }, Value::String(s)) => {
            text::parse_timestamp(s, 'T', *utc).ok_or_else(|| bad("not a timestamp"))?
        }
        (T::Binary, Value::String(s)) => {
            let hex = s.strip_prefix("\\x").ok_or_else(|| bad("not hex binary"))?;
            Cell::Bytes(text::unhex(hex).ok_or_else(|| bad("not hex binary"))?)
        }
        (T::Uuid, Value::String(s)) => {
            Cell::Bytes(text::unhex(&s.replace('-', "")).ok_or_else(|| bad("not a uuid"))?)
        }
        (_, Value::String(s)) => Cell::text(s.clone()),
        (T::Json, other) => Cell::text(other.to_string()),
        _ => return Err(bad("unexpected shape")),
    })
}

impl CommandSandbox {
    fn state_path(&self, table: &TableDef) -> PathBuf {
        self.dir.join("source").join(format!("{}.json", table.name))
    }
    fn load(&self, table: &TableDef) -> Result<Value> {
        let bytes = std::fs::read(self.state_path(table))?;
        Ok(serde_json::from_slice(&bytes).expect("sandbox state"))
    }
    fn save(&self, table: &TableDef, state: &Value) -> Result<()> {
        std::fs::write(self.state_path(table), serde_json::to_vec(state).unwrap())?;
        Ok(())
    }
}

impl Sandbox for CommandSandbox {
    fn source_settings(&self) -> Value {
        let seeded = self.seeded.lock().unwrap();
        let streams: Vec<&String> = seeded.keys().collect();
        let mut types = Map::new();
        let mut key = Map::new();
        for (name, table) in seeded.iter() {
            let columns: Map<String, Value> = table
                .schema
                .fields
                .iter()
                .map(|f| (f.name.clone(), json!(type_name(&f.ty))))
                .collect();
            types.insert(name.clone(), Value::Object(columns));
            key.insert(name.clone(), json!(table.key));
        }
        json!({
            "run": ["python3", self.dir.join("source.py"), self.dir, "{position}"],
            "format": "json",
            "streams": streams,
            "types": types,
            "key": key,
        })
    }

    fn sink_settings(&self) -> Value {
        json!({
            "run": ["python3", self.dir.join("sink.py"), self.dir],
            "format": "json",
            "state": self.dir.join("state.json"),
        })
    }

    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        self.seeded.lock().unwrap().insert(table.name.clone(), table.clone());
        let state = json!({
            "key": table.key,
            "rows": rows.iter().map(|row| encode_row(table, row)).collect::<Vec<_>>(),
            "changes": [],
            "seq": 0,
            "corrupt": false,
            "lost_before": 0,
        });
        self.save(table, &state)
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        let mut state = self.load(table)?;
        let key_at: Vec<usize> = table.key.iter().filter_map(|k| table.column(k)).collect();
        let key_of = |row: &Value| -> Vec<Value> {
            key_at
                .iter()
                .map(|&i| row.get(&table.schema.fields[i].name).cloned().unwrap_or(Value::Null))
                .collect()
        };
        for change in changes {
            let (gone, new) = change.parts();
            if let Some(gone) = gone {
                let gone = encode_row(table, gone);
                let gone_key = key_of(&gone);
                state["rows"].as_array_mut().expect("rows").retain(|row| key_of(row) != gone_key);
                let seq = state["seq"].as_i64().unwrap() + 1;
                state["seq"] = json!(seq);
                state["changes"].as_array_mut().expect("changes").push(json!({
                    "seq": seq, "deleted": true, "row": gone,
                }));
            }
            if let Some(new) = new {
                let new = encode_row(table, new);
                state["rows"].as_array_mut().expect("rows").push(new.clone());
                let seq = state["seq"].as_i64().unwrap() + 1;
                state["seq"] = json!(seq);
                state["changes"].as_array_mut().expect("changes").push(json!({
                    "seq": seq, "deleted": false, "row": new,
                }));
            }
        }
        self.save(table, &state)
    }

    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let path = self.dir.join("target").join(format!("{}.jsonl", table.name));
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut rows = vec![];
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            let value: Value = serde_json::from_str(line)
                .map_err(|e| Error::fatal(format!("target line does not parse: {e}")))?;
            let object =
                value.as_object().ok_or_else(|| Error::fatal("target line is not an object"))?;
            for name in object.keys() {
                if table.column(name).is_none() {
                    return Err(Error::fatal(format!("target has unexpected column {name:?}")));
                }
            }
            let mut row = Vec::with_capacity(table.schema.fields.len());
            for field in &table.schema.fields {
                match object.get(&field.name) {
                    Some(value) => row.push(decode(&field.ty, value)?),
                    None if field.ty == T::Json => row.push(Cell::Null),
                    None => {
                        return Err(Error::fatal(format!("target lacks column {:?}", field.name)))
                    }
                }
            }
            rows.push(row);
        }
        Ok(Some(rows))
    }

    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        let mut state = self.load(table)?;
        state["corrupt"] = json!(true);
        self.save(table, &state)?;
        Ok(Staged::Done)
    }

    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        let mut state = self.load(table)?;
        state["lost_before"] = json!(state["seq"].as_i64().unwrap() + 1);
        self.save(table, &state)?;
        Ok(Staged::Done)
    }
}

#[test]
fn conforms() {
    conformance::run(&CommandHarness, &Options::default()).assert();
}
