//! The tree of a pipeline file to a [`Pipeline`].

use crate::env::{self, Lookup};
use crate::error::{nearest, shown, Pos, Problems};
use crate::yaml::{self, Key, Kind, Node};
use crate::{
    Endpoint, Error, Limit, Options, Own, Pipeline, Problem, Profile, Read, Stream, STREAM_NAME,
};
use elver_protocol::{Storage, StreamId, WriteMode};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;

const TOP: &[&str] = &["name", "from", "to", "streams", "settings", "storage"];
const STREAM: &[&str] =
    &["as", "from", "to", "read", "write", "key", "columns", "max_rejected", "errors"];
/// What applies to the whole load, so that a stream cannot set it.
const LOAD: &[&str] = &["profile", "parallelism", "together"];

impl Pipeline {
    /// Reads a pipeline file, taking `${VAR}` from the environment.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref();
        let file = path.display().to_string();
        let text = std::fs::read_to_string(path).map_err(|e| {
            let message = format!("cannot read the file: {e}");
            let problems = vec![Problem { line: None, column: None, message }];
            Error { file: Some(file.clone()), problems }
        })?;
        let stem = path.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
        let env = |name: &str| std::env::var(name).ok();
        Self::parse(&text, &stem, env).map_err(|e| Error { file: Some(file), ..e })
    }

    /// Like [`Pipeline::load`], touching neither files nor the environment.
    pub fn parse(
        text: &str,
        default_name: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, Error> {
        let mut problems = Problems::default();
        let pipeline = yaml::parse(text, &mut problems)
            .and_then(|root| File { env: &env, problems: &mut problems }.read(root, default_name));
        match pipeline {
            Some(pipeline) if problems.is_empty() => Ok(pipeline),
            _ => Err(problems.into_error()),
        }
    }
}

/// What a stream can set for itself, or `settings` for all of them.
#[derive(Default, Clone)]
struct Choices {
    target: Option<(Pos, StreamId)>,
    read: Option<Read>,
    write: Option<WriteMode>,
    key: Option<Vec<String>>,
    columns: Option<Vec<String>>,
    max_rejected: Option<Limit>,
    errors: Option<Option<StreamId>>,
    own: Own,
}

struct File<'a, 'p> {
    env: Lookup<'a>,
    problems: &'p mut Problems,
}

impl File<'_, '_> {
    fn add(&mut self, pos: Pos, message: impl Into<String>) {
        self.problems.add(pos, message);
    }

    fn read(&mut self, mut root: Node, default_name: &str) -> Option<Pipeline> {
        env::substitute(&mut root, self.env, self.problems);
        let entries = match root.kind {
            Kind::Map(entries) => entries,
            _ => {
                self.add(root.pos, "a pipeline file needs from:, to: and streams:");
                return None;
            }
        };
        let (mut name, mut from, mut to, mut streams) = (None, None, None, None);
        let (mut settings, mut storage) = (None, None);
        for (key, value) in entries {
            match key.text.as_str() {
                "name" => name = Some(value),
                "from" => from = Some(value),
                "to" => to = Some(value),
                "streams" => streams = Some(value),
                "settings" => settings = Some(value),
                "storage" => storage = Some(value),
                _ => self.unknown(&key, "setting", TOP),
            }
        }
        for (key, value) in [("from", &from), ("to", &to), ("streams", &streams)] {
            if value.is_none() {
                self.add(None, format!("missing {key}:"));
            }
        }
        let name = match name {
            Some(node) if !is_null(&node) => self.text(node, "name"),
            _ => Some(default_name.to_owned()),
        };
        let source = from.and_then(|n| self.endpoint(n, "from"));
        let sink = to.and_then(|n| self.endpoint(n, "to"));
        let (shared, options) = settings.map(|n| self.settings(n)).unwrap_or_default();
        let streams = streams.map(|n| self.streams(n, &shared));
        let storage = storage.map(|n| self.storage(n)).unwrap_or_default();
        Some(Pipeline {
            name: name?,
            source: source?,
            sink: sink?,
            storage,
            streams: streams?,
            options,
        })
    }

    /// `storage`: settings by the address of a store.
    fn storage(&mut self, node: Node) -> Storage {
        let mut storage = Storage::default();
        for (key, value) in self.entries(node, "storage").unwrap_or_default() {
            let address = match env::expand(&key.text, self.env) {
                Ok(address) => address,
                Err(whys) => {
                    whys.into_iter().for_each(|why| self.add(key.pos, why));
                    continue;
                }
            };
            let Some(settings) = json(value) else { continue };
            if let Err(e) = storage.add(&address, settings) {
                self.add(key.pos, format!("storage: {}", e.message));
            }
        }
        storage
    }

    fn unknown(&mut self, key: &Key, what: &str, known: &[&str]) {
        // Words people bring from other tools, too far off for spelling to find.
        let meant = match key.text.as_str() {
            "source" => Some("from"),
            "sink" | "target" | "destination" => Some("to"),
            "tables" => Some("streams"),
            "cloud" | "stores" => Some("storage"),
            "mode" => Some("write"),
            text => nearest(text, known),
        };
        let hint = match meant.filter(|m| known.contains(m)) {
            Some(m) => format!("did you mean {m:?}?"),
            None => format!("expected one of: {}", known.join(", ")),
        };
        self.add(key.pos, format!("unknown {what}{}, {hint}", shown(&key.text)));
    }

    /// The text of a name. Numbers and booleans count, as written.
    fn text(&mut self, node: Node, what: &str) -> Option<String> {
        match node.kind {
            Kind::Scalar(s) if !s.value.is_null() && !s.text.is_empty() => return Some(s.text),
            Kind::Bad => {}
            _ => self.add(node.pos, format!("{what} must be a name")),
        }
        None
    }

    fn endpoint(&mut self, node: Node, side: &str) -> Option<Endpoint> {
        let shape = format!(
            "{side}: takes one connector and its settings, as in \
             {side}: {{ duckdb: {{ path: warehouse.db }} }}"
        );
        let (pos, connector, settings) = match node.kind {
            Kind::Scalar(s) if s.value.is_string() => (node.pos, s.text, None),
            Kind::Map(mut entries) if entries.len() == 1 => {
                let (key, settings) = entries.pop().expect("one entry");
                (key.pos, key.text, Some(settings))
            }
            Kind::Bad => return None,
            _ => {
                self.add(node.pos, shape);
                return None;
            }
        };
        // It becomes part of a program name, so nothing that could be a path.
        let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_';
        if !connector.starts_with(|c: char| c.is_ascii_lowercase()) || !connector.chars().all(ok) {
            let why = "is not a connector name (lower case, as in postgres or duckdb)";
            self.add(pos, format!("{side}: {why}"));
            return None;
        }
        let settings = match settings {
            None => Value::Object(Map::new()),
            Some(node) => match node.kind {
                Kind::Map(_) => json(node)?,
                Kind::Bad => return None,
                _ if is_null(&node) => Value::Object(Map::new()),
                _ => {
                    self.add(node.pos, format!("settings of {connector} must be `name: value`"));
                    return None;
                }
            },
        };
        Some(Endpoint { connector, settings })
    }

    fn streams(&mut self, node: Node, shared: &Choices) -> Vec<Stream> {
        let items = match node.kind {
            Kind::List(items) if items.is_empty() => {
                self.add(node.pos, "streams is empty: list at least one, or write streams: all");
                return vec![];
            }
            Kind::List(items) => items,
            Kind::Scalar(ref s) if s.text == "all" || s.text.ends_with('*') => vec![node],
            Kind::Bad => return vec![],
            _ => {
                let why = "streams must be a list, as in [public.orders], or all";
                self.add(node.pos, why);
                return vec![];
            }
        };
        let mut out = vec![];
        let mut targets = HashMap::new();
        for item in items {
            let Some((pos, stream)) = self.stream(item, shared) else { continue };
            match targets.get(&(stream.target.namespace.clone(), stream.target.name.clone())) {
                Some(&Some((line, _))) => {
                    let why = format!(
                        "two streams load into the same target (the other is on line {line}); \
                         give one another name with as:"
                    );
                    self.add(pos, why);
                }
                _ => {
                    targets
                        .insert((stream.target.namespace.clone(), stream.target.name.clone()), pos);
                    out.push(stream);
                }
            }
        }
        out
    }

    /// One entry of `streams`: a name, or `name: {settings}`.
    fn stream(&mut self, node: Node, shared: &Choices) -> Option<(Pos, Stream)> {
        let shape = "a stream is a name, or `name: { settings }`";
        let (pos, name, settings) = match node.kind {
            Kind::Scalar(s) if !s.value.is_null() => (node.pos, s.text, None),
            Kind::Map(mut entries) if !entries.is_empty() => {
                let (key, value) = entries.remove(0);
                if !entries.is_empty() {
                    let dented = is_null(&value)
                        && entries.iter().all(|(k, _)| STREAM.contains(&k.text.as_str()));
                    let why = if dented {
                        "indent the settings further than the stream name"
                    } else {
                        "each stream needs its own `-`"
                    };
                    self.add(key.pos, why);
                    return None;
                }
                match env::expand(&key.text, self.env) {
                    Ok(name) => (key.pos, name, Some(value)),
                    Err(whys) => {
                        whys.into_iter().for_each(|why| self.add(key.pos, why));
                        return None;
                    }
                }
            }
            Kind::Bad => return None,
            _ => {
                self.add(node.pos, shape);
                return None;
            }
        };
        let source = self.stream_id(pos, &name);
        let own = settings.map(|n| self.stream_settings(n)).unwrap_or_default();
        let source = source?;
        if source.name == "*" && own.target.is_some() {
            let at = own.target.as_ref().and_then(|t| t.0);
            self.add(at, "as: cannot rename many streams to one name; list the stream by itself");
        }
        let d = shared.clone();
        let renamed = own.target.is_some();
        let target = own.target.map_or_else(|| source.clone(), |t| t.1);
        let errors = own.errors.or(d.errors).flatten();
        let limit = own.max_rejected.or(d.max_rejected);
        if errors.is_some() && limit == Some(Limit::NONE) {
            let why = "max_rejected: 0 stops at the first bad row, so `errors` could never save \
                       one; leave out one of them";
            self.add(pos, why);
        }
        let limit = limit.unwrap_or(if errors.is_some() { Limit::SAVED } else { Limit::NONE });
        let stream = Stream {
            target,
            renamed,
            errors,
            source,
            read: own.read.or(d.read),
            write: own.write.or(d.write),
            key: own.key.or(d.key),
            columns: own.columns.or(d.columns),
            max_rejected: limit,
            own: own.own,
        };
        Some((pos, stream))
    }

    /// `namespace.name`, split at the first dot outside double quotes.
    fn stream_id(&mut self, pos: Pos, text: &str) -> Option<StreamId> {
        if text == "all" || text == "*" {
            return Some(StreamId { namespace: None, name: "*".into() });
        }
        let parts = part(text, true).and_then(|(first, quoted, rest)| match rest {
            None => Some((None, (first, quoted))),
            Some(rest) => match part(rest, false)? {
                (name, quoted_name, None) => Some((Some((first, quoted)), (name, quoted_name))),
                _ => None,
            },
        });
        let Some((namespace, (name, quoted))) = parts else {
            let why = "this stream name cannot be read: write schema.table, with double quotes \
                       around a part that contains a dot, as in public.\"odd.name\"";
            self.add(pos, why);
            return None;
        };
        let pattern =
            |(part, quoted): &(String, bool)| part.contains('*') && (*quoted || part != "*");
        if namespace.as_ref().is_some_and(|n| n.0.contains('*')) || pattern(&(name.clone(), quoted))
        {
            let why = "the only patterns are all, \"*\" and schema.*";
            self.add(pos, why);
            return None;
        }
        Some(StreamId { namespace: namespace.map(|n| n.0), name })
    }

    /// `settings`: those of every stream that does not set its own, and those of the whole load.
    fn settings(&mut self, node: Node) -> (Choices, Options) {
        let entries = self.entries(node, "settings").unwrap_or_default();
        let (load, shared): (Vec<_>, Vec<_>) =
            entries.into_iter().partition(|(key, _)| LOAD.contains(&key.text.as_str()));
        let known = [&STREAM[3..], LOAD].concat();
        let mut kept = vec![];
        for (key, value) in shared {
            match key.text.as_str() {
                "as" => {
                    let why = "`as` gives one stream another name, so it belongs to a stream";
                    self.add(key.pos, why);
                }
                side @ ("from" | "to") => {
                    let why = "for all streams belong to the connector under";
                    self.add(key.pos, format!("settings {why} `{side}` at the top of the file"));
                }
                text if known.contains(&text) => kept.push((key, value)),
                _ => self.unknown(&key, "setting", &known),
            }
        }
        (self.choices(kept), self.options(load))
    }

    fn stream_settings(&mut self, node: Node) -> Choices {
        let entries = self.entries(node, "stream settings").unwrap_or_default();
        let mut kept = vec![];
        for (key, value) in entries {
            match key.text.as_str() {
                text if STREAM.contains(&text) => kept.push((key, value)),
                text if LOAD.contains(&text) => {
                    let why = "applies to the whole load, so it belongs under `settings`";
                    self.add(key.pos, format!("`{text}` {why}"));
                }
                _ => self.unknown(&key, "stream setting", STREAM),
            }
        }
        self.choices(kept)
    }

    fn choices(&mut self, entries: Vec<(Key, Node)>) -> Choices {
        let mut c = Choices::default();
        for (key, value) in entries {
            // `write:` with nothing after it is the same as leaving it out.
            if is_null(&value) {
                continue;
            }
            let pos = value.pos;
            match key.text.as_str() {
                "as" => {
                    let id = self.text(value, "as:").and_then(|t| self.stream_id(pos, &t));
                    if id.as_ref().is_some_and(|id| id.name == "*") {
                        self.add(pos, "as: must be one name, not a pattern");
                    }
                    c.target = id.map(|id| (pos, id));
                }
                "from" => c.own.from = self.own(value, "from"),
                "to" => c.own.to = self.own(value, "to"),
                "read" => c.read = self.read_mode(value),
                "write" => {
                    let modes = [
                        ("append", WriteMode::Append),
                        ("replace", WriteMode::Replace),
                        ("merge", WriteMode::Merge),
                    ];
                    c.write = self.choice(value, "write", &modes);
                }
                "key" => c.key = self.names(value, "key"),
                "columns" => c.columns = self.names(value, "columns"),
                "errors" => c.errors = self.errors(value),
                _ => c.max_rejected = self.limit(value),
            }
        }
        c
    }

    /// What a stream has in place of a connector's settings. The connector knows which it may.
    fn own(&mut self, node: Node, side: &str) -> Value {
        let pos = node.pos;
        match node.kind {
            Kind::Map(_) => json(node).unwrap_or_default(),
            Kind::Bad => Value::Null,
            _ => {
                let why = "of a stream takes settings of the connector, as in";
                self.add(pos, format!("{side}: {why} {side}: {{ name: value }}"));
                Value::Null
            }
        }
    }

    fn limit(&mut self, node: Node) -> Option<Limit> {
        let text = match &node.kind {
            Kind::Scalar(s) => s.text.trim(),
            Kind::Bad => return None,
            _ => "",
        };
        let limit = match text.strip_suffix('%') {
            _ if text == "all" => Some(Limit::All),
            Some(p) => p.trim().parse().ok().filter(|p| *p > 0.0 && *p < 100.0).map(Limit::Percent),
            None => text.parse().ok().map(Limit::Rows),
        };
        if limit.is_none() {
            self.add(node.pos, "max_rejected must be a number of rows, a percentage or all");
        }
        limit
    }

    /// Whether bad rows are saved, and where.
    fn errors(&mut self, node: Node) -> Option<Option<StreamId>> {
        let pos = node.pos;
        let name = match &node.kind {
            Kind::Scalar(s) if s.value == Value::Bool(false) => return Some(None),
            Kind::Scalar(s) if s.value == Value::Bool(true) => format!("{STREAM_NAME}_errors"),
            Kind::Bad => return None,
            _ => self.text(node, "errors")?,
        };
        let id = self.stream_id(pos, &name)?;
        if id.name == "*" {
            self.add(pos, "errors must be true, false or a name such as {stream}_errors");
            return None;
        }
        Some(Some(id))
    }

    fn read_mode(&mut self, node: Node) -> Option<Read> {
        let why = "read must be full, resume or { cursor: column }";
        match node.kind {
            Kind::Scalar(s) if s.text == "full" => Some(Read::Full),
            Kind::Scalar(s) if s.text == "resume" => Some(Read::Resume),
            Kind::Map(mut entries) if entries.len() == 1 && entries[0].0.text == "cursor" => {
                let (_, column) = entries.pop().expect("one entry");
                self.text(column, "cursor").map(|column| Read::Cursor { column })
            }
            Kind::Bad => None,
            Kind::Scalar(s) => {
                let hint = nearest(&s.text, &["full", "resume"])
                    .map(|m| format!("; did you mean {m:?}?"))
                    .unwrap_or_default();
                self.add(node.pos, format!("{why}{hint}"));
                None
            }
            _ => {
                self.add(node.pos, why);
                None
            }
        }
    }

    fn choice<T: Copy>(&mut self, node: Node, what: &str, options: &[(&str, T)]) -> Option<T> {
        let names: Vec<_> = options.iter().map(|o| o.0).collect();
        let text = match node.kind {
            Kind::Scalar(s) => s.text,
            Kind::Bad => return None,
            _ => String::new(),
        };
        if let Some(found) = options.iter().find(|o| o.0 == text) {
            return Some(found.1);
        }
        let hint =
            nearest(&text, &names).map(|m| format!("; did you mean {m:?}?")).unwrap_or_default();
        self.add(node.pos, format!("{what} must be one of: {}{hint}", names.join(", ")));
        None
    }

    /// One column name or a list of them, without repeats.
    fn names(&mut self, node: Node, what: &str) -> Option<Vec<String>> {
        let items = match node.kind {
            Kind::List(items) if items.is_empty() => {
                self.add(node.pos, format!("{what} is empty: name a column, or leave it out"));
                return None;
            }
            Kind::List(items) => items,
            _ => vec![node],
        };
        let mut seen = HashSet::new();
        let mut out = vec![];
        for item in items {
            let pos = item.pos;
            let Some(name) = self.text(item, &format!("each column in {what}")) else { continue };
            if seen.insert(name.clone()) {
                out.push(name);
            } else {
                self.add(pos, format!("a column is listed twice in {what}"));
            }
        }
        Some(out)
    }

    fn number(&mut self, node: Node, what: &str, min: u64) -> Option<u64> {
        let n = match &node.kind {
            Kind::Scalar(s) => s.value.as_u64().or_else(|| s.text.parse().ok()),
            Kind::Bad => return None,
            _ => None,
        };
        let n = n.filter(|n| *n >= min);
        if n.is_none() {
            self.add(node.pos, format!("{what} must be a whole number, {min} or more"));
        }
        n
    }

    fn entries(&mut self, node: Node, what: &str) -> Option<Vec<(Key, Node)>> {
        match node.kind {
            Kind::Map(entries) => return Some(entries),
            Kind::Bad => {}
            _ if is_null(&node) => {}
            _ => self.add(node.pos, format!("{what} must be `name: value` pairs")),
        }
        None
    }

    fn options(&mut self, entries: Vec<(Key, Node)>) -> Options {
        let mut o = Options::default();
        for (key, value) in entries {
            if is_null(&value) {
                continue;
            }
            match key.text.as_str() {
                "profile" => {
                    let profiles = [
                        ("auto", Profile::Auto),
                        ("small", Profile::Small),
                        ("large", Profile::Large),
                    ];
                    o.profile = self.choice(value, "profile", &profiles).unwrap_or_default();
                }
                "parallelism" => {
                    let pos = value.pos;
                    let n = self.number(value, "parallelism", 1);
                    o.parallelism = n.and_then(|n| u32::try_from(n).ok());
                    if n.is_some() && o.parallelism.is_none() {
                        self.add(pos, "parallelism is too large");
                    }
                }
                _ => match value.kind {
                    Kind::Scalar(s) if s.value == true || s.text == "true" => o.together = true,
                    Kind::Scalar(s) if s.value == false || s.text == "false" => o.together = false,
                    Kind::Bad => {}
                    _ => self.add(value.pos, "together must be true or false"),
                },
            }
        }
        o
    }
}

fn is_null(node: &Node) -> bool {
    matches!(&node.kind, Kind::Scalar(s) if s.value.is_null())
}

/// One part of a stream name: the text, whether it was quoted, and what follows its dot. The last
/// part keeps any further dots.
fn part(text: &str, split: bool) -> Option<(String, bool, Option<&str>)> {
    let Some(mut rest) = text.strip_prefix('"') else {
        let (part, rest) = match text.split_once('.').filter(|_| split) {
            Some((part, rest)) => (part, Some(rest)),
            None => (text, None),
        };
        let good = !part.is_empty() && !part.contains('"');
        return good.then(|| (part.to_owned(), false, rest));
    };
    let mut out = String::new();
    loop {
        let (before, after) = rest.split_once('"')?;
        out.push_str(before);
        // A doubled quote is one quote, as in SQL.
        if let Some(more) = after.strip_prefix('"') {
            out.push('"');
            rest = more;
            continue;
        }
        let next = match after.strip_prefix('.') {
            Some(next) => Some(next),
            None if after.is_empty() => None,
            None => return None,
        };
        return (!out.is_empty()).then_some((out, true, next));
    }
}

/// Settings as the connector receives them.
fn json(node: Node) -> Option<Value> {
    Some(match node.kind {
        Kind::Scalar(s) => s.value,
        Kind::List(items) => Value::Array(items.into_iter().map(json).collect::<Option<_>>()?),
        Kind::Map(entries) => {
            let entry = |(k, v): (Key, Node)| Some((k.text, json(v)?));
            Value::Object(entries.into_iter().map(entry).collect::<Option<_>>()?)
        }
        Kind::Bad => return None,
    })
}
