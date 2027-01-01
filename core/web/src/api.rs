//! What a description of an API says.
//!
//! `{name}` in a path or a parameter stands for a value: one that `each` gives, `{from}` and `{to}`
//! of `days`, or `{since}`.

use elver_files::value::{date, timestamp, DAY};
use elver_sdk::protocol::ColumnType;
use elver_sdk::{Error, Result};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

pub type Texts = BTreeMap<String, String>;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Api {
    pub url: String,
    #[serde(default)]
    pub login: Option<Login>,
    /// Other addresses whose server may have the login too, for an API that
    /// lives on more than one server. Named connectors set this; a stream
    /// address alone never earns the login.
    #[serde(default)]
    pub login_also: Vec<String>,
    /// Most requests in a time, like `60/min`.
    #[serde(default, deserialize_with = "rate")]
    pub limit: Duration,
    /// Most requests at a time.
    #[serde(default = "four")]
    pub at_once: usize,
    #[serde(default)]
    pub allow_http: bool,
    pub streams: BTreeMap<String, Stream>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Login {
    Bearer(String),
    Basic { user: String, password: String },
    Header(Texts),
    Query(Texts),
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Login")
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stream {
    /// Instead of that of the API.
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub path: String,
    #[serde(default, deserialize_with = "texts")]
    pub params: Texts,
    /// Where the rows are in an answer, like `data.items`.
    #[serde(default)]
    pub rows: String,
    #[serde(default)]
    pub layout: Layout,
    #[serde(default)]
    pub pages: Option<Pages>,
    /// In this order. Without them they are worked out from the rows.
    #[serde(default, deserialize_with = "columns")]
    pub columns: Vec<Column>,
    /// Fields that are not loaded, and not worth a word.
    #[serde(default)]
    pub ignore: Vec<String>,
    #[serde(default)]
    pub key: Key,
    /// One request for each value, or for each combination.
    #[serde(default)]
    pub each: BTreeMap<String, Each>,
    #[serde(default)]
    pub days: Option<Days>,
    #[serde(default)]
    pub since: Option<Since>,
    /// Why such a stream cannot be resumed, if the API gives a reason of its own.
    #[serde(default)]
    pub no_resume: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    /// A list of objects.
    #[default]
    List,
    /// An object with a list for each column.
    Columns,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Pages {
    /// Where the address of the next page is in an answer.
    Link(String),
    /// The address is in the header `Link`.
    Header,
    /// Where a token is in an answer, and the parameter it goes into.
    Token { at: String, param: String },
    /// The parameter for the number of rows to skip. An empty page is the last.
    Offset { param: String },
    /// The parameter for the number of the page. An empty page is the last.
    Number {
        param: String,
        #[serde(default = "one")]
        first: u64,
    },
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
    pub from: From,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum From {
    /// A path in the row.
    Row(String),
    /// The value of `each` with this name.
    Each(String),
    /// The time the read began.
    Now,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(untagged)]
pub enum Key {
    #[default]
    None,
    One(String),
    Many(Vec<String>),
}

impl Key {
    pub fn columns(&self) -> Vec<String> {
        match self {
            Self::None => vec![],
            Self::One(name) => vec![name.clone()],
            Self::Many(names) => names.clone(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Each {
    Values(Vec<Value>),
    /// Each with values of its own, which `{name}` stands for as well.
    Named(BTreeMap<String, BTreeMap<String, Value>>),
}

/// Rows that belong to a day, read in spans of days.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Days {
    /// Where the day or the time is in a row.
    pub field: String,
    #[serde(deserialize_with = "day")]
    pub from: i32,
    #[serde(default, deserialize_with = "maybe_day")]
    pub to: Option<i32>,
    /// Most days of a request.
    #[serde(default = "year")]
    pub span: u16,
    /// A day is read once it is over for this many days, in UTC.
    #[serde(default = "one")]
    pub delay: u64,
    /// Where rows are merged, this many days before the position are read again.
    #[serde(default)]
    pub again: u16,
}

/// Rows with a value that only grows.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Since {
    /// Where the value is in a row.
    pub field: String,
}

fn one() -> u64 {
    1
}
fn four() -> usize {
    4
}
fn year() -> u16 {
    366
}

/// Parses `60/min` as the time between two requests.
fn rate<'de, D: Deserializer<'de>>(from: D) -> Result<Duration, D::Error> {
    let Some(text) = Option::<String>::deserialize(from)? else { return Ok(Duration::ZERO) };
    let parse = || {
        let (count, unit) = text.split_once('/')?;
        let count: u32 = count.trim().parse().ok().filter(|n| *n > 0)?;
        let seconds = match unit.trim() {
            "s" => 1,
            "min" => 60,
            "h" => 3600,
            "day" => 86_400,
            _ => return None,
        };
        Some(Duration::from_secs(seconds) / count)
    };
    parse().ok_or_else(|| serde::de::Error::custom("limit must look like 5/s, 60/min or 1000/h"))
}

fn day<'de, D: Deserializer<'de>>(from: D) -> Result<i32, D::Error> {
    let text = String::deserialize(from)?;
    date(text.as_bytes()).map_err(serde::de::Error::custom)
}

fn maybe_day<'de, D: Deserializer<'de>>(from: D) -> Result<Option<i32>, D::Error> {
    let text = Option::<String>::deserialize(from)?;
    text.map(|t| date(t.as_bytes()).map_err(serde::de::Error::custom)).transpose()
}

/// A parameter as it is written in an address.
pub fn text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        Value::Array(list) => {
            let all: Option<Vec<_>> = list.iter().map(text).collect();
            all.map(|all| all.join(","))
        }
        _ => None,
    }
}

fn texts<'de, D: Deserializer<'de>>(from: D) -> Result<Texts, D::Error> {
    let all = BTreeMap::<String, Value>::deserialize(from)?;
    let one = |(name, value): (String, Value)| match text(&value) {
        Some(text) => Ok((name, text)),
        None => Err(serde::de::Error::custom(format!("{name:?} must be text or a number"))),
    };
    all.into_iter().map(one).collect()
}

fn columns<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<Column>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Written {
        Type(String),
        Full(Full),
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Full {
        #[serde(rename = "type")]
        ty: String,
        at: Option<String>,
        each: Option<String>,
        #[serde(default)]
        now: bool,
    }
    let shape =
        "columns must be a list like [{id: bigint}, {city: {type: text, at: address.city}}]";
    let wrong = |why: String| <D::Error as serde::de::Error>::custom(why);
    let list =
        Vec::<BTreeMap<String, Written>>::deserialize(from).map_err(|_| wrong(shape.into()))?;
    let one = |(name, written): (String, Written)| {
        let full = match written {
            Written::Type(ty) => Full { ty, at: None, each: None, now: false },
            Written::Full(full) => full,
        };
        let ty = ColumnType::parse(&full.ty)
            .map_err(|e| wrong(format!("type of {name:?}: {}", e.message)))?;
        let from = match (full.at, full.each, full.now) {
            (None, None, false) => From::Row(name.clone()),
            (Some(path), None, false) => From::Row(path),
            (None, Some(each), false) => From::Each(each),
            (None, None, true) => From::Now,
            _ => {
                return Err(wrong(format!("column {name:?}: at, each and now exclude each other")))
            }
        };
        Ok(Column { name, ty, from })
    };
    list.into_iter().flatten().map(one).collect()
}

/// Puts values in place of `{name}`. `None` if one of them is not known.
pub fn fill(template: &str, values: &Texts, write: impl Fn(&str) -> String) -> Option<String> {
    let mut out = String::new();
    let mut rest = template;
    while let Some((before, after)) = rest.split_once('{') {
        let (name, after) = after.split_once('}')?;
        out.push_str(before);
        out.push_str(&write(values.get(name)?));
        rest = after;
    }
    out.push_str(rest);
    Some(out)
}

/// The day that a value in a row belongs to, in UTC if it says its zone.
pub fn day_of(value: &str) -> Option<i32> {
    if let Ok(micros) = timestamp(value.as_bytes(), true, false) {
        return i32::try_from(micros.div_euclid(DAY)).ok();
    }
    let end = value.find(['T', ' ']).unwrap_or(value.len());
    date(&value.as_bytes()[..end]).ok()
}

impl Api {
    pub fn read(mut value: Value) -> Result<Self> {
        // Its own errors, as others could show what is in it.
        let login = value.as_object_mut().and_then(|v| v.remove("login")).unwrap_or_default();
        let login = serde_json::from_value::<Option<Login>>(login).map_err(|_| {
            Error::config(
                "login must be one of {bearer: ${TOKEN}}, {basic: {user: me, password: \
                 ${PASSWORD}}}, {header: {X-Api-Key: ${KEY}}} and {query: {api_key: ${KEY}}}",
            )
        })?;
        let mut streams = value.as_object_mut().and_then(|v| v.remove("streams"));
        let mut read = BTreeMap::new();
        for (name, stream) in streams.iter_mut().filter_map(Value::as_object_mut).flatten() {
            let stream: Stream = serde_json::from_value(stream.take())
                .map_err(|e| Error::config(format!("stream {name:?}: {e}")))?;
            stream.check().map_err(|e| e.context(format!("stream {name:?}")))?;
            read.insert(name.clone(), stream);
        }
        if read.is_empty() {
            return Err(Error::config("streams must look like {orders: {path: /orders}}"));
        }
        value["streams"] = Value::Object(<_>::default());
        let api: Self =
            serde_json::from_value(value).map_err(|e| Error::config(format!("the API: {e}")))?;
        if api.at_once == 0 {
            return Err(Error::config("at_once must be 1 or more"));
        }
        Ok(Self { login, streams: read, ..api })
    }
}

impl Stream {
    fn check(&self) -> Result<()> {
        let refuse = |why: String| Err(Error::config(why));
        let known = |name: &str| {
            let named = |e: &Each| match e {
                Each::Values(_) => false,
                Each::Named(all) => all.values().any(|v| v.contains_key(name)),
            };
            (self.days.is_some() && matches!(name, "from" | "to"))
                || (self.since.is_some() && name == "since")
                || self.each.contains_key(name)
                || self.each.values().any(named)
        };
        for template in self.params.values().chain([&self.path]) {
            for name in template.split('{').skip(1).filter_map(|t| Some(t.split_once('}')?.0)) {
                if !known(name) {
                    return refuse(format!("nothing says what {{{name}}} stands for"));
                }
            }
        }
        let uses = |name: &str| {
            let name = format!("{{{name}}}");
            self.path.contains(&name) || self.params.values().any(|p| p.contains(&name))
        };
        if let Some(days) = &self.days {
            if self.since.is_some() {
                return refuse("days and since exclude each other".into());
            }
            if !uses("from") || !uses("to") {
                return refuse("with days, params must have {from} and {to}".into());
            }
            if days.span == 0 {
                return refuse("span must be 1 or more".into());
            }
        }
        if self.since.is_some() && !self.params.values().any(|p| p.contains("{since}")) {
            return refuse("with since, params must have {since}".into());
        }
        if self.path.contains("{since}") {
            return refuse("{since} must be in params, as the first request goes without".into());
        }
        for (name, each) in &self.each {
            let names: Vec<_> = match each {
                Each::Values(all) => all.iter().filter_map(text).collect(),
                Each::Named(all) => all.keys().cloned().collect(),
            };
            let count = match each {
                Each::Values(all) => all.len(),
                Each::Named(all) => all.len(),
            };
            if count == 0 || names.len() < count {
                return refuse(format!("{name} needs a list of texts or numbers"));
            }
            if names.iter().any(|n| n.contains('/') || n.is_empty()) {
                return refuse(format!("a value of {name} is empty or has a / in it"));
            }
        }
        let each = |c: &&Column| matches!(&c.from, From::Each(e) if !self.each.contains_key(e));
        if let Some(column) = self.columns.iter().find(each) {
            return refuse(format!("column {:?} is of an each that is not there", column.name));
        }
        let missing = |k: &&String| !self.columns.iter().any(|c| c.name == **k);
        match self.key.columns().iter().find(missing) {
            Some(key) if !self.columns.is_empty() => {
                refuse(format!("the key {key:?} is not among the columns"))
            }
            _ => Ok(()),
        }
    }

    /// Why it can only be read in full.
    pub fn full_only(&self) -> Option<String> {
        if let Some(why) = &self.no_resume {
            return Some(why.clone());
        }
        if self.days.is_none() && self.since.is_none() {
            return Some("nothing says which rows are new; set days or since for it".into());
        }
        self.columns.is_empty().then(|| {
            "its columns are worked out from the rows, and could differ from one run to the next; \
             set columns for it"
                .into()
        })
    }
}
