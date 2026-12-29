//! What Elver stores in the destination, next to the data it describes. This, not the local
//! database, decides where the next run continues.

use crate::plan::{label, StreamPlan};
use elver_config::Read;
use elver_protocol::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Saved {
    elver: u32,
    pipeline: String,
    connector: String,
    stream: StreamId,
    /// The condition for the rows that were read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    filter: Option<String>,
    pub reached: Reached,
}

/// How far the data next to it goes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "read", rename_all = "snake_case")]
pub enum Reached {
    Full,
    Cursor {
        column: String,
        /// `None` until the first row was loaded.
        loaded: Option<Bound>,
    },
    Resume {
        position: Value,
    },
    /// A replace in several commits, which is not visible yet.
    Part {
        key: String,
        loaded: Option<Bound>,
        /// Rows of another shape cannot be added.
        schema: Schema,
        /// So far, to judge whether there are too many bad ones.
        rows: u64,
        rejected: u64,
    },
}

/// An unfinished replace.
pub struct Part {
    pub last: CommitReceipt,
    pub loaded: Option<Bound>,
    pub schema: Schema,
    pub rows: u64,
    pub rejected: u64,
}

const FORMAT: u32 = 1;

impl Saved {
    pub fn new(pipeline: &str, connector: &str, stream: &StreamPlan, reached: Reached) -> Self {
        let (pipeline, connector) = (pipeline.into(), connector.into());
        let (stream, filter) = (stream.source.clone(), stream.filter.clone());
        Self { elver: FORMAT, pipeline, connector, stream, filter, reached }
    }
}

/// Where a stream continues.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Start {
    /// `None` begins from nothing.
    pub reached: Option<Reached>,
    pub why: String,
}

/// The state of an unfinished replace that `session` began, if that is the target's last commit.
pub fn unfinished(
    pipeline: &str,
    connector: &str,
    stream: &StreamPlan,
    session: &str,
    target: &TargetStatus,
) -> Option<Part> {
    let last = target.last_commit.as_ref().filter(|c| c.run_id == session)?;
    let saved: Saved = serde_json::from_value(last.state.clone()).ok()?;
    let Reached::Part { key, loaded, schema, rows, rejected } = saved.reached.clone() else {
        return None;
    };
    let ours = Saved::new(pipeline, connector, stream, saved.reached.clone());
    (saved == ours && stream.key == [key]).then(|| Part {
        last: last.clone(),
        loaded,
        schema,
        rows,
        rejected,
    })
}

/// The filter of the last load of this stream into its target, if that was another one.
pub fn last_filter(
    pipeline: &str,
    connector: &str,
    stream: &StreamPlan,
    target: &TargetStatus,
) -> Option<Option<String>> {
    let last = target.last_commit.as_ref().filter(|_| target.schema.is_some());
    if !same_stream(pipeline, connector, stream, last) {
        return None;
    }
    let saved: Saved = serde_json::from_value(last?.state.clone()).ok()?;
    (saved.filter != stream.filter).then_some(saved.filter)
}

/// Did the pipeline `name` load this very stream into the target that `last` belongs to? Then it is
/// most likely the same pipeline under a former name.
pub fn same_stream(
    name: &str,
    connector: &str,
    stream: &StreamPlan,
    last: Option<&CommitReceipt>,
) -> bool {
    last.and_then(|c| serde_json::from_value::<Saved>(c.state.clone()).ok()).is_some_and(|s| {
        s.pipeline == name && s.connector == connector && s.stream == stream.source
    })
}

/// As it can be typed into the pipeline file.
fn yaml(name: &str) -> String {
    let word = name.starts_with(|c: char| c.is_ascii_alphabetic());
    let plain = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    // Words such as `null` or `yes` mean something else.
    let special = ["null", "true", "false", "yes", "no", "on", "off", "y", "n"];
    if word && name.chars().all(plain) && !special.contains(&name.to_lowercase().as_str()) {
        name.into()
    } else {
        format!("{name:?}")
    }
}

/// `former` is a pipeline of another name that loaded this very stream into the target.
/// `loaded_before` is the local database's memory of having loaded this target. It is only used to
/// refuse, so losing it is harmless.
pub fn start(
    pipeline: &str,
    connector: &str,
    stream: &StreamPlan,
    target: &TargetStatus,
    loaded_before: bool,
    former: Option<&str>,
) -> Result<Start> {
    let fresh = |why: &str| Ok(Start { reached: None, why: why.into() });
    if stream.read == Read::Full {
        return fresh("every run reads the whole table");
    }
    if target.schema.is_none() {
        // Also if a receipt survived: whoever dropped the table wants the rows back.
        return fresh("the target does not exist yet");
    }
    let mut renamed = former.map(String::from);
    let mut refiltered = false;
    let mismatch = match &target.last_commit {
        None if loaded_before => {
            "Elver loaded it before, but its record of that is gone from the destination".into()
        }
        None if former.is_some() => {
            format!("it was last loaded by another pipeline, {:?}", former.unwrap_or_default())
        }
        None => {
            return fresh(
                "this pipeline never loaded the target, so any rows already in it were not \
                 loaded from here",
            )
        }
        // What a sink says about this pipeline comes first.
        Some(commit) => match serde_json::from_value::<Saved>(commit.state.clone()) {
            Err(_) => "its last load left no record that this version understands".into(),
            Ok(s) if s.elver != FORMAT => {
                "its last load was made by another version of Elver".into()
            }
            Ok(s) if s.pipeline != pipeline => {
                let same = same_stream(&s.pipeline, connector, stream, Some(commit));
                renamed = same.then(|| s.pipeline.clone());
                format!("it was last loaded by another pipeline, {:?}", s.pipeline)
            }
            Ok(s) if s.connector != connector || s.stream != stream.source => {
                format!("it was last loaded from {} {:?}", s.connector, label(&s.stream))
            }
            Ok(s) if s.filter != stream.filter => {
                refiltered = true;
                match s.filter {
                    Some(filter) => format!("it was last loaded with `where` {filter:?}"),
                    None => "it was last loaded without `where`".into(),
                }
            }
            Ok(s) => match (&s.reached, &stream.read) {
                (Reached::Cursor { column: a, .. }, Read::Cursor { column: b }) if a == b => {
                    return Ok(Start {
                        reached: Some(s.reached),
                        why: "after the last load".into(),
                    })
                }
                (Reached::Resume { .. }, Read::Resume) => {
                    return Ok(Start {
                        reached: Some(s.reached),
                        why: "after the last load".into(),
                    })
                }
                _ => "it was last loaded with a different `read`".into(),
            },
        },
    };
    let append = stream.write == WriteMode::Append;
    let hint = renamed.map(|name| {
        let hint =
            format!(". If this is that pipeline, renamed, set `name: {}` to continue", yaml(&name));
        // A merge is right either way.
        let other =
            ". If it reads other rows for the same target, give it a state database of its own";
        hint + if append { other } else { "" }
    });
    let hint = hint.unwrap_or_default();
    let hint = match (refiltered, append) {
        (false, _) => hint,
        (true, true) => ". Set `where` back to what it was, or drop the target to load it again \
                         from the beginning"
            .into(),
        (true, false) => ". Rows loaded before stay, also those that `where` leaves out now; drop \
                          the target if they should go"
            .into(),
    };
    if append {
        return Err(Error::config(format!(
            "cannot tell which rows the target already holds: {mismatch}. Appending could \
             duplicate them{hint}"
        )));
    }
    // Merging everything again is slower, but never wrong.
    fresh(&format!("everything is read again, because {mismatch}{hint}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn stream(read: Read, write: WriteMode) -> StreamPlan {
        let id = StreamId { namespace: None, name: "t".into() };
        StreamPlan {
            source: id.clone(),
            target: id,
            read,
            write,
            key: vec![],
            own_key: false,
            columns: None,
            max_rejected: elver_config::Limit::NONE,
            errors: None,
            est_rows: None,
            schema: Schema::default(),
            alter: None,
            choices: vec![],
            filter: None,
            last_filter: None,
        }
    }
    fn target(state: Option<Value>) -> TargetStatus {
        let receipt =
            |state| CommitReceipt { run_id: "r".into(), chunk: 0, last: true, rows: 1, state };
        TargetStatus {
            schema: Some(Schema::default()),
            last_commit: state.map(receipt),
            at_most_once: false,
        }
    }

    #[test]
    fn only_a_matching_record_is_continued_from() {
        let cursor = |c: &str| Read::Cursor { column: c.into() };
        let append = stream(cursor("id"), WriteMode::Append);
        let merge = StreamPlan { write: WriteMode::Merge, ..append.clone() };
        let loaded = Some(Bound { value: CursorValue::Int(5), inclusive: true });
        let reached = Reached::Cursor { column: "id".into(), loaded };
        let good = Saved::new("p", "pg", &append, reached.clone());
        let json = |s: &Saved| Some(serde_json::to_value(s).unwrap());
        for s in [&append, &merge] {
            let start = start("p", "pg", s, &target(json(&good)), true, None).unwrap();
            assert_eq!(start.reached.as_ref(), Some(&reached));
        }

        let other = StreamId { namespace: None, name: "other".into() };
        for (why, state, before) in [
            ("record gone", None, true),
            ("foreign", Some(json!({"x": 1})), false),
            ("version", json(&Saved { elver: 9, ..good.clone() }), false),
            ("pipeline", json(&Saved { pipeline: "q".into(), ..good.clone() }), false),
            ("connector", json(&Saved { connector: "csv".into(), ..good.clone() }), false),
            ("stream", json(&Saved { stream: other, ..good.clone() }), false),
            ("filter", json(&Saved { filter: Some("a > 1".into()), ..good.clone() }), false),
            ("read", json(&Saved { reached: Reached::Full, ..good.clone() }), false),
        ] {
            let target = target(state);
            assert!(start("p", "pg", &append, &target, before, None).is_err(), "{why}: append");
            let again = start("p", "pg", &merge, &target, before, None).unwrap();
            assert_eq!(again.reached, None, "{why}: merge");
        }
        // Renamed, whether the sink says so or the local database knew the old name.
        let foreign = target(json(&Saved { pipeline: "old one".into(), ..good.clone() }));
        for (target, former) in [(foreign, None), (target(None), Some("old one"))] {
            let e = start("p", "pg", &append, &target, false, former).unwrap_err();
            assert!(e.message.contains(r#"set `name: "old one"`"#), "{e}");
            let again = start("p", "pg", &merge, &target, false, former).unwrap();
            assert!(again.reached.is_none() && again.why.contains("set `name: "), "{again:?}");
        }
        // Its own record counts for more than that of anyone else.
        let own = start("p", "pg", &append, &target(json(&good)), true, Some("q")).unwrap();
        assert_eq!(own.reached, Some(reached.clone()));
        assert_eq!((yaml("orders-2"), yaml("no")), ("orders-2".into(), "\"no\"".into()));

        // Another filter leaves out other rows, which would never come.
        let filtered = StreamPlan { filter: Some("a > 1".into()), ..append.clone() };
        let last = |s: &StreamPlan, t: &TargetStatus| last_filter("p", "pg", s, t);
        let before = target(json(&good));
        let e = start("p", "pg", &filtered, &before, true, None).unwrap_err().message;
        assert!(e.contains("without `where`") && e.contains("drop the target"), "{e}");
        assert_eq!((last(&filtered, &before), last(&append, &before)), (Some(None), None));
        let same = target(json(&Saved::new("p", "pg", &filtered, reached.clone())));
        assert!(start("p", "pg", &filtered, &same, true, None).unwrap().reached.is_some());
        assert_eq!((last(&filtered, &same), last(&append, &same)), (None, Some(filtered.filter)));
        let again = start("p", "pg", &merge, &same, true, None).unwrap();
        assert!(again.reached.is_none(), "{again:?}");
        assert!(again.why.contains("last loaded with `where` \"a > 1\""), "{again:?}");
        assert_eq!(last(&append, &TargetStatus { schema: None, ..same }), None);

        let changed = stream(cursor("at"), WriteMode::Append);
        assert!(start("p", "pg", &changed, &target(json(&good)), false, None).is_err());

        let dropped = TargetStatus { schema: None, ..target(json(&good)) };
        assert_eq!(start("p", "pg", &append, &dropped, true, None).unwrap().reached, None);
        assert_eq!(start("p", "pg", &append, &target(None), false, None).unwrap().reached, None);
    }
}
