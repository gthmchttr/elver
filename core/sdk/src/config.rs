//! The settings a user gave, for the whole connector and for single streams.

use crate::protocol::settings::{self, Setting};
use crate::protocol::{Error, Result, Storage, StreamId, StreamSettings};
use serde_json::Value;
use std::collections::HashMap;
use std::fs::File;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

/// Settings that were checked, with defaults filled in. A stream may have some of its own, except
/// those declared [`shared`](Setting::shared). Whatever is not shared must be taken from
/// [`each`](Self::each): asking only for [`all`](Self::all) fails if a stream has its own.
#[derive(Debug)]
pub struct Config {
    streams: ByStream<Value>,
    /// What each of [`ByStream::own`] sets itself.
    given: Vec<Vec<String>>,
    /// Also by whoever has changed a copy.
    asked: Arc<AtomicBool>,
    storage: Arc<Storage>,
    stdio: Option<Arc<File>>,
}

/// A stream with settings of its own.
#[derive(Debug, Clone, Copy)]
pub struct Own<'a> {
    pub stream: &'a StreamId,
    given: &'a [String],
}

impl Own<'_> {
    /// Whether this one is for the stream itself, and not also for all or those of a schema.
    pub fn sets(&self, name: &str) -> bool {
        self.given.iter().any(|n| n == name)
    }
}

/// Something for all streams, and for those that have their own.
#[derive(Debug, Clone)]
pub struct ByStream<T> {
    /// An error if a setting is missing that every stream may set for itself.
    all: Result<T>,
    own: Vec<(StreamId, T)>,
    /// Where each of `own` is.
    index: HashMap<StreamId, usize>,
    /// Those of `own` that are for more than one stream.
    patterns: Vec<usize>,
}

impl Config {
    pub(crate) fn new(
        accepted: &[Setting],
        config: Value,
        streams: Vec<StreamSettings>,
    ) -> Result<Self> {
        let (mut own, mut given) = (vec![], vec![]);
        for StreamSettings { stream, settings } in streams {
            let set = settings.as_object().into_iter().flatten().filter(|(_, v)| !v.is_null());
            given.push(set.map(|(name, _)| name.clone()).collect());
            let merged = merge(accepted, &config, settings);
            let merged = merged.and_then(|config| settings::validate(accepted, config));
            own.push((stream.clone(), merged.map_err(|e| e.context(shown(&stream)))?));
        }
        let mut all = settings::validate(accepted, config.clone());
        if own.is_empty() {
            all = Ok(all?);
        } else if all.is_err() {
            // What is missing may be in all of the streams. Anything else is a mistake.
            let mut relaxed = accepted.to_vec();
            relaxed.iter_mut().filter(|s| !s.shared).for_each(|s| s.required = false);
            settings::validate(&relaxed, config)?;
        }
        // Without any that a stream may set, there is nothing to ask for.
        let asked = Arc::new(accepted.iter().all(|s| s.shared).into());
        Ok(Self {
            streams: ByStream::new(all, own),
            given,
            asked,
            storage: Arc::default(),
            stdio: None,
        })
    }

    /// Without any for single streams.
    pub fn from_value(config: Value) -> Self {
        let streams = ByStream::new(Ok(config), vec![]);
        Self { streams, given: vec![], asked: Arc::default(), storage: Arc::default(), stdio: None }
    }

    pub fn with_storage(mut self, storage: Storage) -> Self {
        self.storage = Arc::new(storage);
        self
    }

    /// How to reach object stores. Empty unless the connector's capabilities say that it uses
    /// this.
    pub fn storage(&self) -> &Arc<Storage> {
        &self.storage
    }

    pub(crate) fn with_stdio(mut self, stdio: Option<Arc<File>>) -> Self {
        self.stdio = stdio;
        self
    }

    /// What [`STDIO`](crate::protocol::STDIO) as a path means: standard input for a source, and
    /// standard output for a sink. Those of the connector itself are for the protocol. `None`
    /// unless the connector's capabilities say that it uses this and a stream does. An Elver from
    /// before this existed never hands it over.
    ///
    /// For a source with a setting `run` it is the file for the output of that program, see
    /// [`Request::Stdio`](crate::protocol::Request).
    pub fn stdio(&self) -> Option<&Arc<File>> {
        self.stdio.as_ref()
    }

    /// For settings that are [`shared`](Setting::shared).
    pub fn all(&self) -> Result<&Value> {
        let own = self.streams.own.first().map(|(_, config)| config);
        // Shared ones are the same everywhere.
        self.streams.all.as_ref().or_else(|e| own.ok_or_else(|| e.clone()))
    }

    /// Reads the settings of every stream.
    pub fn each<T>(&self, read: impl Fn(&Value) -> Result<T>) -> Result<ByStream<T>> {
        self.each_own(|_, config| read(config))
    }

    /// The same, also saying what is the stream's own. `None` stands for the settings of all.
    pub fn each_own<T>(
        &self,
        read: impl Fn(Option<Own<'_>>, &Value) -> Result<T>,
    ) -> Result<ByStream<T>> {
        self.asked.store(true, Relaxed);
        self.streams.map(|i, config| read(i.map(|i| self.own(i)), config))
    }

    fn own(&self, i: usize) -> Own<'_> {
        Own { stream: &self.streams.own[i].0, given: &self.given[i] }
    }

    /// Changes the settings.
    pub fn map(&self, change: impl Fn(&Value) -> Result<Value>) -> Result<Self> {
        let streams = self.streams.map(|_, config| change(config))?;
        Ok(Self {
            streams,
            given: self.given.clone(),
            asked: self.asked.clone(),
            storage: self.storage.clone(),
            stdio: self.stdio.clone(),
        })
    }

    /// Whether settings of single streams went unnoticed.
    pub(crate) fn ignored(&self) -> bool {
        !self.streams.own.is_empty() && !self.asked.load(Relaxed)
    }
}

impl<T> ByStream<T> {
    fn new(all: Result<T>, own: Vec<(StreamId, T)>) -> Self {
        let (mut index, mut patterns) = (HashMap::with_capacity(own.len()), vec![]);
        for (i, (stream, _)) in own.iter().enumerate() {
            index.entry(stream.clone()).or_insert(i);
            if stream.name.ends_with('*') {
                patterns.push(i);
            }
        }
        Self { all, own, index, patterns }
    }

    fn map<U>(&self, f: impl Fn(Option<usize>, &T) -> Result<U>) -> Result<ByStream<U>> {
        let own = self.own.iter().enumerate().map(|(i, (stream, value))| {
            let value = f(Some(i), value).map_err(|e| e.context(shown(stream)))?;
            Ok((stream.clone(), value))
        });
        let all = match &self.all {
            Ok(all) => Ok(f(None, all)?),
            Err(e) => Err(e.clone()),
        };
        Ok(ByStream::new(all, own.collect::<Result<_>>()?))
    }

    /// Which of [`iter`](Self::iter) is for this stream.
    fn position(&self, stream: &StreamId) -> Option<usize> {
        // Names come before patterns in `StreamId::best`, and there may be very many of them.
        let bare = || self.index.get(&StreamId { namespace: None, name: stream.name.clone() });
        if let Some(i) = self.index.get(stream).or_else(bare) {
            return Some(*i);
        }
        let patterns = self.patterns.iter().map(|i| &self.own[*i].0);
        StreamId::best(patterns, stream).map(|i| self.patterns[i])
    }

    pub fn of(&self, stream: &StreamId) -> Result<&T> {
        match self.position(stream) {
            Some(i) => Ok(&self.own[i].1),
            None => self.all.as_ref().map_err(Clone::clone),
        }
    }

    /// Whether `value` is what [`of`](Self::of) gives for this stream.
    pub fn is_for(&self, value: &T, stream: &StreamId) -> bool {
        self.of(stream).is_ok_and(|v| std::ptr::eq(v, value))
    }

    /// The one for all streams, unless every stream has to have its own.
    pub fn all(&self) -> Option<&T> {
        self.all.as_ref().ok()
    }

    /// All of them. `None` stands for the one that is for all streams, which comes first.
    pub fn iter(&self) -> impl Iterator<Item = (Option<&StreamId>, &T)> {
        let own = self.own.iter().map(|(id, value)| (Some(id), value));
        self.all.iter().map(|value| (None, value)).chain(own)
    }
}

impl<T> From<T> for ByStream<T> {
    fn from(all: T) -> Self {
        Self::new(Ok(all), vec![])
    }
}

fn shown(stream: &StreamId) -> String {
    match &stream.namespace {
        Some(namespace) => format!("stream {:?}", format!("{namespace}.{}", stream.name)),
        None => format!("stream {:?}", stream.name),
    }
}

/// The settings for all with those of a stream in their place. One that is null is as if it had
/// never been set.
fn merge(accepted: &[Setting], all: &Value, own: Value) -> Result<Value> {
    let wrong = || Error::config("settings must be a mapping of names to values");
    let mut merged = match all {
        Value::Null => serde_json::Map::new(),
        other => other.as_object().ok_or_else(wrong)?.clone(),
    };
    let own = match own {
        Value::Object(own) => own,
        Value::Null => return Ok(merged.into()),
        _ => return Err(wrong()),
    };
    if let Some(s) = accepted.iter().find(|s| s.shared && own.contains_key(&s.name)) {
        let why = format!("setting {:?} is for the whole connection, not for one stream", s.name);
        return Err(Error::config(why));
    }
    // Only one of two that take each other's place can be set, and the stream's own wins.
    let sets = |name: &str| own.get(name).is_some_and(|v| !v.is_null());
    for (one, other) in accepted.iter().filter_map(|s| Some((&s.name, s.replaces.as_ref()?))) {
        if sets(one) {
            merged.remove(other);
        } else if sets(other) {
            merged.remove(one);
        }
    }
    merged.extend(own);
    Ok(merged.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::SettingKind::{Int, Text};
    use serde_json::json;

    fn id(name: &str) -> StreamId {
        match name.split_once('.') {
            Some((namespace, name)) => {
                StreamId { namespace: Some(namespace.into()), name: name.into() }
            }
            None => StreamId { namespace: None, name: name.into() },
        }
    }

    fn config(all: Value, streams: &[(&str, Value)]) -> Result<Config> {
        let accepted = [
            Setting::required("url", Text, "").shared(),
            Setting::required("path", Text, ""),
            Setting::optional("rows", Int, "").default(10),
        ];
        let own = |(name, settings): &(&str, Value)| StreamSettings {
            stream: id(name),
            settings: settings.clone(),
        };
        Config::new(&accepted, all, streams.iter().map(own).collect())
    }

    #[test]
    fn the_quick_way_finds_what_the_slow_one_does() {
        let names = ["*", "a", "s.*", "s.a", "t.a", "s_*", "s_a", "t.s_a", "s_a*"].map(id);
        for chosen in 0..1_u32 << names.len() {
            let own = names.iter().enumerate().filter(|(i, _)| chosen >> i & 1 == 1);
            let own: Vec<_> = own.map(|(i, name)| (name.clone(), i)).collect();
            let by = ByStream::new(Ok(99), own.clone());
            for stream in ["a", "b", "s.a", "s.b", "t.a", "t.b", "s_a", "s_ab", "t.s_a"].map(id) {
                let slow = StreamId::best(own.iter().map(|(name, _)| name), &stream);
                assert_eq!(by.position(&stream), slow, "{stream:?} of {own:?}");
            }
        }
    }

    #[test]
    fn a_stream_wins_over_its_schema_and_that_over_all() {
        let all = json!({"url": "u", "path": "p", "rows": 5});
        let streams = [
            ("*", json!({"path": "any"})),
            ("s.*", json!({"path": "schema"})),
            ("s.a", json!({"rows": "7"})),
            ("b", json!({"rows": null})),
        ];
        let config = config(all, &streams).unwrap();
        assert!(config.ignored());
        assert_eq!(config.all().unwrap()["url"], "u");
        let read = config.each(|c| Ok((c["path"].clone(), c["rows"].clone()))).unwrap();
        assert!(!config.ignored());
        for (stream, path, rows) in [
            ("s.a", "p", 7),
            ("s.x", "schema", 5),
            ("t.x", "any", 5),
            ("x", "any", 5),
            // Named without its schema.
            ("t.b", "p", 10),
            ("b", "p", 10),
        ] {
            assert_eq!(read.of(&id(stream)).unwrap(), &(json!(path), json!(rows)), "{stream}");
        }
    }

    #[test]
    fn what_takes_the_place_of_a_setting_does_so_for_a_stream_too() {
        let accepted = [
            Setting::required("path", Text, ""),
            Setting::optional("run", Text, "").replaces("path"),
        ];
        let read = |all, own| {
            let own = vec![StreamSettings { stream: id("a"), settings: own }];
            let read = Config::new(&accepted, all, own)?.each(|c| Ok(c.clone()))?;
            read.of(&id("a")).cloned()
        };
        let (path, run) = (json!({"path": "p"}), json!({"run": "r"}));
        assert_eq!(read(path.clone(), run.clone()).unwrap(), run);
        assert_eq!(read(run.clone(), path.clone()).unwrap(), path);
        assert_eq!(read(run.clone(), json!({"path": null})).unwrap(), run);
        let e = read(path, json!({"path": "p", "run": "r"})).unwrap_err().message;
        assert!(e.contains("set only one"), "{e}");
    }

    #[test]
    fn what_is_missing_may_come_from_each_stream() {
        let own = [("a", json!({"path": "p"}))];
        let some = config(json!({"url": "u"}), &own).unwrap();
        let read = some.each(|c| Ok(c["path"].clone())).unwrap();
        assert_eq!(read.of(&id("a")).unwrap(), "p");
        assert_eq!(some.all().unwrap()["url"], "u");
        let e = read.of(&id("b")).unwrap_err().message;
        assert!(e.contains("missing setting \"path\""), "{e}");

        let refused = |all, own: Value| config(all, &[("s.a", own)]).unwrap_err().message;
        let e = refused(json!({"url": "u", "path": "p"}), json!({"url": "v"}));
        assert!(e.contains("\"s.a\"") && e.contains("whole connection"), "{e}");
        let e = refused(json!({"url": "u", "path": "p"}), json!({"row": 1}));
        assert!(e.contains("did you mean \"rows\""), "{e}");
        let e = refused(json!({"path": "p"}), json!({}));
        assert!(e.contains("missing setting \"url\""), "{e}");
        let e = refused(json!({"url": "u", "oops": 1}), json!({"path": "p"}));
        assert!(e.contains("oops"), "{e}");
    }
}
