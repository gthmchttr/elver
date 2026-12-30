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

/// Offsets of a partition, without `end`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Range {
    pub partition: i32,
    pub start: i64,
    pub end: i64,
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
    pub fn pump(
        &self,
        topic: &str,
        ranges: &[Range],
        cancel: &Cancel,
        mut each: impl FnMut(&BorrowedMessage) -> Result<()>,
    ) -> Result<()> {
        let mut left: BTreeMap<i32, Range> =
            ranges.iter().filter(|r| r.size() > 0).map(|r| (r.partition, *r)).collect();
        let mut sure = false;
        while !left.is_empty() {
            // A client of its own, as one that has read before may still be paused or positioned.
            let fresh = self.another()?;
            fresh.assign(topic, left.values())?;
            fresh.until_quiet(topic, &mut left, cancel, &mut each)?;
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
        Ok(())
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
        each: &mut impl FnMut(&BorrowedMessage) -> Result<()>,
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
                    if message.offset() < range.end {
                        each(&message)?;
                    }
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
