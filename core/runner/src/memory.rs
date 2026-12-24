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
    },
}

const FORMAT: u32 = 1;

impl Saved {
    pub fn new(pipeline: &str, connector: &str, stream: &StreamPlan, reached: Reached) -> Self {
        let (pipeline, connector) = (pipeline.into(), connector.into());
        Self { elver: FORMAT, pipeline, connector, stream: stream.source.clone(), reached }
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
) -> Option<(CommitReceipt, Option<Bound>, Schema)> {
    let last = target.last_commit.as_ref().filter(|c| c.run_id == session && !c.last)?;
    let saved: Saved = serde_json::from_value(last.state.clone()).ok()?;
    let Reached::Part { key, loaded, schema } = saved.reached.clone() else { return None };
    let ours = Saved::new(pipeline, connector, stream, saved.reached.clone());
    (saved == ours && stream.key == [key]).then(|| (last.clone(), loaded, schema))
}

/// `loaded_before` is the local database's memory of having loaded this target. It is only used to
/// refuse, so losing it is harmless.
pub fn start(
    pipeline: &str,
    connector: &str,
    stream: &StreamPlan,
    target: &TargetStatus,
    loaded_before: bool,
) -> Result<Start> {
    let fresh = |why: &str| Ok(Start { reached: None, why: why.into() });
    if stream.read == Read::Full {
        return fresh("every run reads the whole table");
    }
    if target.schema.is_none() {
        // Also if a receipt survived: whoever dropped the table wants the rows back.
        return fresh("the target does not exist yet");
    }
    let mismatch = match &target.last_commit {
        None if loaded_before => {
            "Elver loaded it before, but its record of that is gone from the destination".into()
        }
        None => {
            return fresh(
                "this pipeline never loaded the target, so any rows already in it were not \
                 loaded from here",
            )
        }
        Some(commit) => match serde_json::from_value::<Saved>(commit.state.clone()) {
            Err(_) => "its last load left no record that this version understands".into(),
            Ok(s) if s.elver != FORMAT => {
                "its last load was made by another version of Elver".into()
            }
            Ok(s) if s.pipeline != pipeline => {
                format!("it was last loaded by another pipeline, {:?}", s.pipeline)
            }
            Ok(s) if s.connector != connector || s.stream != stream.source => {
                format!("it was last loaded from {} {:?}", s.connector, label(&s.stream))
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
    if stream.write == WriteMode::Append {
        return Err(Error::config(format!(
            "cannot tell which rows the target already holds: {mismatch}. Appending could \
             duplicate them"
        )));
    }
    // Merging everything again is slower, but never wrong.
    fresh(&format!("everything is read again, because {mismatch}"))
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
            max_rejected: 0,
            est_rows: None,
            schema: Schema::default(),
            alter: None,
            choices: vec![],
        }
    }
    fn target(state: Option<Value>) -> TargetStatus {
        let receipt =
            |state| CommitReceipt { run_id: "r".into(), chunk: 0, last: true, rows: 1, state };
        TargetStatus { schema: Some(Schema::default()), last_commit: state.map(receipt) }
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
            let start = start("p", "pg", s, &target(json(&good)), true).unwrap();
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
            ("read", json(&Saved { reached: Reached::Full, ..good.clone() }), false),
        ] {
            let target = target(state);
            assert!(start("p", "pg", &append, &target, before).is_err(), "{why}: append");
            let again = start("p", "pg", &merge, &target, before).unwrap();
            assert_eq!(again.reached, None, "{why}: merge");
        }
        let changed = stream(cursor("at"), WriteMode::Append);
        assert!(start("p", "pg", &changed, &target(json(&good)), false).is_err());

        let dropped = TargetStatus { schema: None, ..target(json(&good)) };
        assert_eq!(start("p", "pg", &append, &dropped, true).unwrap().reached, None);
        assert_eq!(start("p", "pg", &append, &target(None), false).unwrap().reached, None);
    }
}
