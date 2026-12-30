//! Topics as streams. Offsets of each partition are the position, kept by the destination with the
//! rows; nothing is stored in Kafka.

use crate::client::{Cluster, Reader};
use crate::pump::Range;
use crate::table::{gone_meanwhile, Before, Decoder, Now, Options, Table};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, LaneWriter, Result, Snapshot, Source};
use rdkafka::message::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// What begins like this is not a user's: receipts of Elver, and topics of Kafka itself.
const OURS: [&str; 2] = [crate::receipts::PREFIX, "__"];

pub struct Topics {
    pub cluster: Cluster,
    pub options: Arc<ByStream<Options>>,
    /// The streams to look for, if not all.
    pub only: Option<Vec<String>>,
}

/// How far one topic was read.
#[derive(Clone, Serialize, Deserialize)]
struct Reached {
    /// `None` if the servers have no such ids.
    id: Option<String>,
    /// The next offset of each partition.
    offsets: BTreeMap<i32, i64>,
    /// See [`Open::base`].
    base: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    columns: Option<Before>,
}

#[derive(Serialize, Deserialize)]
struct Position {
    cluster: String,
    topics: BTreeMap<String, Reached>,
}

fn lost(topic: &str, why: &str) -> Error {
    Error::new(ErrorClass::PositionLost, format!("topic {topic:?}: {why}; load it in full"))
}

impl Topics {
    fn name(&self, id: &StreamId) -> Result<String> {
        match &id.namespace {
            None => Ok(format!("{}{}", self.cluster.prefix, id.name)),
            Some(n) => Err(Error::config(format!("topics have no namespaces, so {n:?} is wrong"))),
        }
    }

    /// All committed rows there are.
    fn ranges(reader: &Reader, topic: &str, count: i32, cancel: &Cancel) -> Result<Vec<Range>> {
        let range = |partition| {
            let (start, end) = reader.ends(topic, partition, cancel)?;
            Ok(Range { partition, start, end })
        };
        (0..count).map(range).collect()
    }
}

impl Source for Topics {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        self.cluster.consumer(true)?.topics(None, cancel).map(drop)
    }

    fn discover(&self, cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        let reader = self.cluster.consumer(true)?;
        let mut topics = reader.topics(None, cancel)?;
        let prefix = &self.cluster.prefix;
        let ours = |name: &str| OURS.iter().any(|o| name.starts_with(o) && !prefix.starts_with(o));
        topics.retain(|t| t.name.starts_with(prefix) && !ours(&t.name));
        if let Some(only) = &self.only {
            topics.retain(|t| only.iter().any(|name| t.name[prefix.len()..] == **name));
        }
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        let names: Vec<_> = topics.iter().map(|t| t.name.clone()).collect();
        // Without them, only more is read.
        let ids = reader.topic_ids(&names, cancel).unwrap_or_else(|_| vec![None; names.len()]);
        let info = |(topic, of_now): (&crate::client::Topic, &Option<String>)| {
            let id = StreamId { namespace: None, name: topic.name[prefix.len()..].into() };
            let options = self.options.of(&id)?;
            let ranges = Self::ranges(&reader, &topic.name, topic.partitions, cancel)?;
            let rows = ranges.iter().map(Range::size).sum();
            let mut info = StreamInfo {
                id,
                schema: Schema { fields: vec![] },
                primary_key: vec![],
                est_rows: Some(rows),
                est_bytes: None,
                filter: None,
                resume: Resume::default(),
                loses: None,
            };
            let now = Now { name: &topic.name, id: of_now.as_deref(), ranges: &ranges };
            match options.table(&reader, &info.id.name, &now, None, cancel) {
                Ok(table) => {
                    let note =
                        "a topic keeps rows for a limited time, so load more often than that";
                    info.resume.note = Some(note.into());
                    (info.schema, info.primary_key) = (table.schema, table.key);
                }
                // It may be none of those to load, so it is an error only when it is opened.
                Err(e) if matches!(e.class, ErrorClass::Config | ErrorClass::Schema) => {
                    info.resume.refused = Some(e.message);
                }
                Err(e) if e.class == ErrorClass::BadData => {
                    info.resume.refused = Some(e.message);
                }
                Err(e) => return Err(e),
            }
            Ok(info)
        };
        topics.iter().zip(&ids).map(info).collect()
    }

    fn open(&self, spec: &OpenSpec, cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        let reader = self.cluster.consumer(true)?;
        let names = spec.streams.iter().map(|s| self.name(&s.stream));
        let names = names.collect::<Result<Vec<_>>>()?;
        let (resume, position, max_rows) = match &spec.mode {
            ReadMode::Table => (false, None, None),
            ReadMode::Resume { position, max_rows } => (true, position.clone(), *max_rows),
        };
        let position = position.map(serde_json::from_value::<Position>).transpose();
        let position = position.map_err(|_| {
            Error::new(ErrorClass::PositionLost, "the position is not one of this connector")
        })?;
        let counts = names.iter().map(|n| Ok(reader.topic(n, cancel)?.partitions));
        let counts = counts.collect::<Result<Vec<_>>>()?;
        let ids = reader.topic_ids(&names, cancel)?;
        let cluster = reader.cluster(cancel)?;
        if position.as_ref().is_some_and(|p| p.cluster != cluster) {
            let why = "this is another Kafka cluster than the one that was read before; load the \
                       topics in full";
            return Err(Error::new(ErrorClass::PositionLost, why));
        }
        let mut topics = vec![];
        for ((name, count), (id, stream)) in
            names.iter().zip(counts).zip(ids.iter().zip(&spec.streams))
        {
            let options = self.options.of(&stream.stream)?;
            let whole = Self::ranges(&reader, name, count, cancel)?;
            let before = position.as_ref().map(|p| {
                p.topics.get(name).ok_or_else(|| lost(name, "the position says nothing about it"))
            });
            let before = before.transpose()?;
            let mut ranges = whole.clone();
            if let Some(before) = before {
                go_on(name, id, before, options.changes, &mut ranges)?;
            }
            let columns = before.and_then(|b| b.columns.as_ref());
            let now = Now { name, id: id.as_deref(), ranges: &whole };
            let table = options.table(&reader, &stream.stream.name, &now, columns, cancel)?;
            // In nanoseconds, so that no topic has more rows.
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
            let now = i64::try_from(now.as_nanos()).unwrap_or(0);
            topics.push(Open {
                base: before.map_or(now, |b| b.base),
                table,
                stream: stream.stream.clone(),
                id: id.clone(),
                ranges,
                more: false,
            });
        }
        if let Some(max) = max_rows {
            let share = max / topics.len().max(1) as u64;
            topics.iter_mut().for_each(|t| t.more = bound(&mut t.ranges, share.max(1)));
        }
        Ok(Box::new(View {
            cluster: self.cluster.clone(),
            options: self.options.clone(),
            name: cluster,
            topics,
            resume,
        }))
    }
}

/// Begins where the last read ended, if everything since then is still there.
fn go_on(
    topic: &str,
    id: &Option<String>,
    before: &Reached,
    changes: bool,
    ranges: &mut [Range],
) -> Result<()> {
    if before.id.is_some() && before.id != *id {
        return Err(lost(topic, "it was deleted and made anew since the last load"));
    }
    if ranges.len() < before.offsets.len() {
        return Err(lost(topic, "it has fewer partitions than before"));
    }
    if changes && ranges.len() > before.offsets.len() {
        return Err(lost(
            topic,
            "partitions were added since the last load, so that a key may be in another one now \
             and the order of its changes is not known",
        ));
    }
    for range in ranges {
        // A new partition is read from its start, which is 0 unless something has expired.
        let at = before.offsets.get(&range.partition).copied().unwrap_or(0);
        if at < range.start {
            return Err(lost(topic, "rows have expired since the last load that it never saw"));
        }
        if at > range.end {
            return Err(lost(topic, "it ends before the position, so it is not the same any more"));
        }
        range.start = at;
    }
    Ok(())
}

/// Cuts the ranges so that they have about `rows` rows together, and says whether any is left out.
fn bound(ranges: &mut [Range], rows: u64) -> bool {
    let mut order: Vec<usize> = (0..ranges.len()).collect();
    order.sort_by_key(|i| ranges[*i].size());
    let (mut left, mut cut) = (rows, false);
    for (done, i) in order.iter().enumerate() {
        // The small ones first: what they do not need is for the others.
        let share = (left / (ranges.len() - done) as u64).max(1);
        let take = ranges[*i].size().min(share);
        cut |= take < ranges[*i].size();
        ranges[*i].end = ranges[*i].start + take as i64;
        left = left.saturating_sub(take);
    }
    cut
}

struct Open {
    stream: StreamId,
    table: Table,
    id: Option<String>,
    ranges: Vec<Range>,
    more: bool,
    /// The sequence of the first change in each partition: above all that was read before, and
    /// the same if this is read again. It begins with the time, so that all of a topic that is
    /// read once more after its position was lost counts as newer.
    base: i64,
}

struct View {
    cluster: Cluster,
    options: Arc<ByStream<Options>>,
    /// Of the cluster.
    name: String,
    topics: Vec<Open>,
    resume: bool,
}

impl Snapshot for View {
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let topic = &self.topics[stream];
        let table = &topic.table;
        let mut fields = table.schema.fields.clone();
        if let Some(columns) = &spec.columns {
            let field = |name: &String| {
                let i = table.column(name);
                let i = i.ok_or_else(|| Error::config(format!("there is no column {name:?}")))?;
                Ok(table.schema.fields[i].clone())
            };
            fields = columns.iter().map(field).collect::<Result<_>>()?;
        }
        let whole = table.key.iter().all(|k| fields.iter().any(|f| f.name == *k));
        let changes = self.resume && self.options.of(&topic.stream)?.changes;
        if changes && !whole {
            return Err(Error::config(format!("columns must have the whole key: {:?}", table.key)));
        }
        let mut ranges: Vec<_> = topic.ranges.iter().filter(|r| r.size() > 0).collect();
        ranges.sort_by_key(|r| std::cmp::Reverse(r.size()));
        let lanes = ranges.len().min(spec.target_partitions.max(1) as usize);
        let mut parts: Vec<(u64, Vec<Range>)> = vec![(0, vec![]); lanes];
        for range in ranges {
            if let Some(part) = parts.iter_mut().min_by_key(|p| p.0) {
                part.0 += range.size();
                part.1.push(*range);
            }
        }
        let part = |(index, (_, ranges))| Partition { index, descriptor: json!(ranges) };
        Ok(StreamPlan {
            schema: Schema { fields },
            changes,
            key: if whole { table.key.clone() } else { vec![] },
            partitions: (0..).zip(parts).map(part).collect(),
        })
    }

    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let Open { table, stream, base, .. } = &self.topics[stream];
        let options = self.options.of(stream)?;
        let ranges: Vec<Range> = serde_json::from_value(partition.descriptor.clone())
            .map_err(|_| Error::fatal("not a partition of this connector"))?;
        let reader = self.cluster.consumer(true)?;
        let history = options.changes && self.resume;
        let bases = ranges.iter().map(|r| (r.partition, *base - r.start)).collect();
        let mut decoder = Decoder::new(table, options, &schema, history.then_some(bases), cancel)?;
        let mut rows = out.rows();
        let read = if options.changes && !history {
            // The rows as they are now: only the last one of each key counts. All of a key are in
            // one partition.
            let mut last: HashMap<(i32, Box<[u8]>), i64> = HashMap::new();
            let first = reader.pump(&table.topic, &ranges, cancel, |m| {
                if let Some(key) = m.key() {
                    last.insert((m.partition(), key.into()), m.offset());
                }
                Ok(())
            });
            first.and_then(|()| {
                reader.pump(&table.topic, &ranges, cancel, |m| {
                    let current = match m.key() {
                        Some(key) => {
                            m.payload().is_some()
                                && last.get(&(m.partition(), key.into())) == Some(&m.offset())
                        }
                        // Refused as a bad row.
                        None => true,
                    };
                    if current {
                        decoder.row(m, &mut rows)
                    } else {
                        Ok(())
                    }
                })
            })
        } else {
            reader.pump(&table.topic, &ranges, cancel, |m| decoder.row(m, &mut rows))
        };
        read.map_err(gone_meanwhile)?;
        rows.finish()
    }

    fn finish(&self) -> Result<ReadEnd> {
        if !self.resume {
            return Ok(ReadEnd::default());
        }
        let reached = |t: &Open| {
            let columns =
                Before { fields: t.table.schema.fields.clone(), key: t.table.key.clone() };
            let reached = Reached {
                id: t.id.clone(),
                base: t.base + t.ranges.iter().map(Range::size).max().unwrap_or(0) as i64,
                offsets: t.ranges.iter().map(|r| (r.partition, r.end)).collect(),
                columns: t.table.guessed.then_some(columns),
            };
            (t.table.topic.clone(), reached)
        };
        let topics = self.topics.iter().map(reached).collect();
        let position = Position { cluster: self.name.clone(), topics };
        let position: Value = serde_json::to_value(position)
            .map_err(|e| Error::fatal(format!("the position cannot be written: {e}")))?;
        Ok(ReadEnd { position: Some(position), more: self.topics.iter().any(|t| t.more) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ranges(sizes: &[i64]) -> Vec<Range> {
        let range = |(partition, end): (i32, &i64)| Range { partition, start: 0, end: *end };
        (0..).zip(sizes).map(range).collect()
    }

    #[test]
    fn steps_are_bounded_and_always_move() {
        let cut = |sizes: &[i64], rows| {
            let mut all = ranges(sizes);
            let more = bound(&mut all, rows);
            (all.iter().map(|r| r.end).collect::<Vec<_>>(), more)
        };
        assert_eq!(cut(&[100, 3, 100], 53), (vec![25, 3, 25], true));
        assert_eq!(cut(&[10, 3], 13), (vec![10, 3], false));
        assert_eq!(cut(&[10, 10, 10], 1), (vec![1, 1, 1], true));
        assert_eq!(cut(&[0], 5), (vec![0], false));
    }

    #[test]
    fn positions_that_cannot_go_on_are_lost() {
        let id = |id: &str| Some(id.to_string());
        let before = |offsets: &[i64]| Reached {
            id: id("a"),
            offsets: (0..).zip(offsets.iter().copied()).collect(),
            columns: None,
            base: 0,
        };
        let go = |now: &str, offsets: &[i64], changes| {
            let mut all = vec![Range { partition: 0, start: 5, end: 9 }];
            all.push(Range { partition: 1, start: 0, end: 4 });
            let done = go_on("t", &id(now), &before(offsets), changes, &mut all);
            done.map(|()| [all[0].start, all[1].start]).map_err(|e| (e.class, e.message))
        };
        assert_eq!(go("a", &[7, 4], true).unwrap(), [7, 4]);
        assert_eq!(go("a", &[7], false).unwrap(), [7, 0]);
        for (now, offsets, why) in [
            ("b", &[7, 4][..], "made anew"),
            ("a", &[4, 4], "expired"),
            ("a", &[7, 5], "ends before"),
            ("a", &[7], "partitions were added"),
            ("a", &[7, 4, 1], "fewer partitions"),
        ] {
            let (class, message) = go(now, offsets, true).unwrap_err();
            assert_eq!(class, ErrorClass::PositionLost);
            assert!(message.contains(why), "{message}");
        }
    }
}
