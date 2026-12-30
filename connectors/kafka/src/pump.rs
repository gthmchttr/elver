//! Reads partitions up to an end that is known before.

use crate::client::{failed, meaning, Reader, TICK};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use rdkafka::consumer::Consumer;
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Message};
use rdkafka::types::RDKafkaErrorCode as Code;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// Without a sign of life from the servers.
const SILENCE: Duration = Duration::from_secs(120);

/// Of each partition, as many as are kept until they are looked at.
const GAPS: usize = 1 << 20;

/// Offsets of a partition, without `end`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Range {
    pub partition: i32,
    pub start: i64,
    pub end: i64,
}

/// Offsets without a row, of each partition in their order.
#[derive(Default)]
struct Gaps {
    found: BTreeMap<i32, Vec<(i64, i64)>>,
    /// The offset after the last that was seen.
    reached: BTreeMap<i32, i64>,
    compacted: Option<bool>,
}

impl Gaps {
    /// Something was handed out at `to`, where `from` was next.
    fn note(&mut self, partition: i32, from: i64, to: i64) {
        self.reached.insert(partition, to + 1);
        if from < to {
            self.found.entry(partition).or_default().push((from, to));
        }
    }
}

impl Range {
    pub fn size(&self) -> u64 {
        u64::try_from(self.end - self.start).unwrap_or(0)
    }
}

impl Reader {
    /// Calls `each` for all rows of the ranges, in the order of each partition. A partition is over
    /// when its position is at the end: the last offsets may belong to markers of transactions, to
    /// rows that were never committed, or to rows that compaction took away.
    ///
    /// A server that is just compacting may also leave out rows that are still there: it goes on from
    /// a file that had nothing more to the next one, which may be gone for one that was made of both.
    /// So all that was left out of such a topic is looked at once more.
    pub fn pump(
        &self,
        topic: &str,
        ranges: &[Range],
        cancel: &Cancel,
        mut each: impl FnMut(&BorrowedMessage) -> Result<()>,
    ) -> Result<()> {
        let mut left: BTreeMap<i32, Range> =
            ranges.iter().filter(|r| r.size() > 0).map(|r| (r.partition, *r)).collect();
        let mut gaps = Gaps::default();
        let mut sure = false;
        while !left.is_empty() {
            // A client of its own, as one that has read before may still be paused or positioned.
            let fresh = self.another()?;
            fresh.assign(topic, left.values())?;
            fresh.until_quiet(topic, &mut left, cancel, &mut |range, message| {
                gaps.note(range.partition, range.start, message.offset().min(range.end));
                if message.offset() < range.end {
                    each(message)?;
                }
                if gaps.found.get(&range.partition).is_some_and(|g| g.len() >= GAPS) {
                    self.look_again(topic, &mut gaps, cancel)?;
                }
                Ok(())
            })?;
            if sure {
                break;
            }
            // Nothing is left there, or a server that has just taken over does not know all rows
            // yet. One that answers with the end does, so what it hands out now is all there is.
            for range in left.values() {
                if self.ends(topic, range.partition, cancel)?.1 < range.end {
                    let why = format!("partition {} ends earlier than before", range.partition);
                    return Err(Error::new(ErrorClass::Transient, why));
                }
            }
            sure = true;
        }
        for range in ranges {
            let (from, to) = (gaps.reached.get(&range.partition), range.end);
            gaps.note(range.partition, from.copied().unwrap_or(range.start), to);
        }
        self.look_again(topic, &mut gaps, cancel)
    }

    /// Whether there is a row where none was handed out.
    fn look_again(&self, topic: &str, gaps: &mut Gaps, cancel: &Cancel) -> Result<()> {
        let found = std::mem::take(&mut gaps.found);
        if found.is_empty() {
            return Ok(());
        }
        let compacted = match gaps.compacted {
            Some(known) => known,
            // Who may not see the settings of the topic looks again.
            None => match self.cluster.compacted(topic, cancel) {
                Err(e) if e.class == ErrorClass::Config => true,
                found => found?,
            },
        };
        gaps.compacted = Some(compacted);
        if !compacted {
            return Ok(());
        }
        let whole = |(partition, gaps): (&i32, &Vec<(i64, i64)>)| {
            let range =
                Range { partition: *partition, start: gaps[0].0, end: gaps[gaps.len() - 1].1 };
            (*partition, range)
        };
        let mut left: BTreeMap<i32, Range> = found.iter().map(whole).collect();
        let fresh = self.another()?;
        fresh.assign(topic, left.values())?;
        fresh.until_quiet(topic, &mut left, cancel, &mut |range, message| {
            let (gaps, at) = (&found[&range.partition], message.offset());
            // The last gap that begins before it.
            let before = gaps.partition_point(|g| g.0 <= at);
            if before > 0 && at < gaps[before - 1].1 {
                let why = format!(
                    "Kafka left out rows of partition {}, as at offset {at}, while it compacted the topic",
                    range.partition
                );
                return Err(Error::new(ErrorClass::Transient, why));
            }
            Ok(())
        })
    }

    fn assign<'a>(&self, topic: &str, ranges: impl Iterator<Item = &'a Range>) -> Result<()> {
        let mut list = TopicPartitionList::new();
        for r in ranges {
            let offset = Offset::Offset(r.start);
            list.add_partition_offset(topic, r.partition, offset).map_err(failed)?;
        }
        self.consumer.assign(&list).map_err(failed)
    }

    /// Until all partitions in `left` have nothing more to hand out. Takes out those that are over,
    /// and moves the start of the others.
    fn until_quiet(
        &self,
        topic: &str,
        left: &mut BTreeMap<i32, Range>,
        cancel: &Cancel,
        each: &mut impl FnMut(&Range, &BorrowedMessage) -> Result<()>,
    ) -> Result<()> {
        let mut quiet = BTreeSet::new();
        let mut heard = Instant::now();
        let mut count = 0u32;
        while quiet.len() < left.len() {
            count = count.wrapping_add(1);
            if count.is_multiple_of(1024) {
                cancel.check()?;
            }
            let over = match self.consumer.poll(TICK) {
                Some(Ok(message)) => {
                    let partition = message.partition();
                    let Some(range) = left.get_mut(&partition) else { continue };
                    quiet.remove(&partition);
                    each(range, &message)?;
                    range.start = message.offset() + 1;
                    range.start >= range.end && left.remove(&partition).is_some()
                }
                Some(Err(KafkaError::PartitionEOF(partition))) => {
                    let over = self.passed(topic, left)?;
                    if left.contains_key(&partition) {
                        quiet.insert(partition);
                    }
                    over
                }
                Some(Err(e)) => match e.rdkafka_error_code() {
                    // The library connects again by itself.
                    Some(
                        Code::BrokerTransportFailure
                        | Code::AllBrokersDown
                        | Code::OperationTimedOut
                        | Code::Resolve,
                    ) => false,
                    Some(code) => return Err(meaning(code)),
                    None => return Err(failed(e)),
                },
                None => {
                    cancel.check()?;
                    if let Some(refused) = self.context.refused() {
                        return Err(refused);
                    }
                    if heard.elapsed() > SILENCE {
                        let why = "Kafka has sent nothing for two minutes, though there is more";
                        return Err(Error::new(ErrorClass::Transient, why));
                    }
                    self.passed(topic, left)?;
                    quiet.retain(|p| left.contains_key(p));
                    continue;
                }
            };
            heard = Instant::now();
            if over {
                quiet.retain(|p| left.contains_key(p));
                self.pause_all_but(topic, left)?;
            }
        }
        Ok(())
    }

    /// Takes out the partitions whose position is at their end, though no row said so.
    fn passed(&self, topic: &str, left: &mut BTreeMap<i32, Range>) -> Result<bool> {
        let before = left.len();
        for at in self.consumer.position().map_err(failed)?.elements_for_topic(topic) {
            if let Offset::Offset(offset) = at.offset() {
                if left.get(&at.partition()).is_some_and(|r| offset >= r.end) {
                    left.remove(&at.partition());
                }
            }
        }
        Ok(left.len() < before)
    }

    /// Those that are over may have rows after their end, which are not for us.
    fn pause_all_but(&self, topic: &str, left: &BTreeMap<i32, Range>) -> Result<()> {
        let mut over = TopicPartitionList::new();
        for p in self.consumer.assignment().map_err(failed)?.elements_for_topic(topic) {
            if !left.contains_key(&p.partition()) {
                over.add_partition(topic, p.partition());
            }
        }
        self.consumer.pause(&over).map_err(failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Cluster;
    use rdkafka::mocking::MockCluster;
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    use serde_json::json;

    #[test]
    fn rows_that_were_left_out_are_noticed() {
        let mock = MockCluster::new(1).unwrap();
        mock.create_topic("t", 1, 1).unwrap();
        let cluster = Cluster::new(&json!({"brokers": mock.bootstrap_servers()})).unwrap();
        let producer: BaseProducer = cluster.config().create().unwrap();
        for _ in 0..10 {
            producer.send(BaseRecord::<(), str>::to("t").partition(0).payload("a")).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();

        let reader = cluster.consumer(true).unwrap();
        let look = |handed_out: &[i64], end: i64, compacted: bool| {
            let mut gaps = Gaps { compacted: Some(compacted), ..Gaps::default() };
            let mut next = 0;
            for at in handed_out.iter().copied().chain([end]) {
                gaps.note(0, next, at);
                next = at + 1;
            }
            reader.look_again("t", &mut gaps, &Cancel::default())
        };
        let all: Vec<i64> = (0..10).collect();
        look(&all, 10, true).unwrap();
        // Behind the last row there is nothing.
        look(&all, 12, true).unwrap();
        for (handed_out, first) in
            [(vec![], 0), (vec![0, 1, 2, 7, 8, 9], 3), (all[..9].to_vec(), 9)]
        {
            let e = look(&handed_out, 10, true).unwrap_err();
            assert_eq!(e.class, ErrorClass::Transient);
            assert!(e.message.contains(&format!("offset {first}, ")), "{e}");
            look(&handed_out, 10, false).unwrap();
        }

        let whole = Range { partition: 0, start: 0, end: 10 };
        let mut seen = vec![];
        let each = |m: &BorrowedMessage| {
            seen.push(m.offset());
            Ok(())
        };
        reader.pump("t", &[whole], &Cancel::default(), each).unwrap();
        assert_eq!(seen, all);
    }
}
