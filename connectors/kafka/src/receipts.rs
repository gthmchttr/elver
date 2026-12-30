//! What was committed. Each target topic has a small topic beside it, with one partition and
//! compacted. A record there belongs to the same transaction as the rows it is about.

use crate::client::{Cluster, TICK};
use crate::pump::Range;
use elver_sdk::protocol::{CommitReceipt, Schema};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use rdkafka::message::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::{Duration, Instant};

pub const PREFIX: &str = "_elver_";
/// How many receipts a pipeline keeps.
const KEPT: usize = 100;
/// For transactions of others to end. One that commits takes far less.
const OTHERS: Duration = Duration::from_secs(8);

pub fn topic_of(target: &str) -> String {
    format!("{PREFIX}{target}")
}

/// Under the name of the pipeline.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Record {
    /// The newest is the last, and the only one that has its state.
    pub receipts: Vec<CommitReceipt>,
    /// Of all rows in the topic, by any pipeline.
    pub schema: Option<Schema>,
    /// Of the topic with the rows, to notice one that was made anew.
    pub topic_id: Option<String>,
}

impl Record {
    pub fn add(&mut self, receipt: CommitReceipt) {
        if let Some(last) = self.receipts.last_mut() {
            last.state = Value::Null;
        }
        self.receipts.push(receipt);
        let extra = self.receipts.len().saturating_sub(KEPT);
        self.receipts.drain(..extra);
    }
}

/// The record of a pipeline, with the schema of whoever came last. Call it only after the
/// transactional id was taken over, or it misses a commit that is on its way.
pub fn read(cluster: &Cluster, target: &str, pipeline: &str, cancel: &Cancel) -> Result<Record> {
    let topic = topic_of(target);
    let (_, end) = cluster.consumer(false)?.ends(&topic, 0, cancel)?;
    let reader = cluster.consumer(true)?;
    let start = Instant::now();
    let first = loop {
        let (first, stable) = reader.ends(&topic, 0, cancel)?;
        if stable >= end {
            break first;
        }
        if start.elapsed() > OTHERS {
            let why = format!(
                "another pipeline has a transaction open in topic {topic:?} that does not end. It \
                 ends by itself once its transaction_timeout is over, or when that pipeline runs \
                 again"
            );
            return Err(Error::new(ErrorClass::Transient, why));
        }
        cancel.check()?;
        std::thread::sleep(TICK);
    };
    let (mut ours, mut schema) = (Record::default(), None);
    let whole = [Range { partition: 0, start: first, end }];
    reader.pump(&topic, &whole, cancel, |m| {
        let Some(bytes) = m.payload() else { return Ok(()) };
        let record: Record = serde_json::from_slice(bytes).map_err(|_| {
            let why = format!(
                "topic {topic:?} has a record at offset {} that Elver did not write; only Elver \
                 may write there",
                m.offset()
            );
            Error::fatal(why)
        })?;
        schema.clone_from(&record.schema);
        if m.key() == Some(pipeline.as_bytes()) {
            ours = record;
        }
        Ok(())
    })?;
    ours.schema = schema;
    Ok(ours)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_receipts_go_and_only_the_newest_has_its_state() {
        let mut record = Record::default();
        for chunk in 0..KEPT as u32 + 5 {
            let state = Value::from(chunk);
            record.add(CommitReceipt { run_id: "r".into(), chunk, last: false, rows: 1, state });
        }
        assert_eq!(record.receipts.len(), KEPT);
        assert_eq!(record.receipts[0].chunk, 5);
        assert_eq!(record.receipts.iter().filter(|r| !r.state.is_null()).count(), 1);
        assert_eq!(record.receipts[KEPT - 1].state, 104);
    }
}
