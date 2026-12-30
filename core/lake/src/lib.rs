//! What connectors for tables made of Parquet files share, beside what those for plain files have
//! in `elver-files`.
//!
//! - [`folder`]: the files of a table on disk or in an object store, and the lock beside it.
//! - [`input`]: the bytes of a Parquet file, fetched before they are asked for.
//! - [`keys`]: which rows of a load are the last of their key, and which rows of a table they meet.
//! - [`statistics`]: what a Parquet file says about the values in it.

pub mod folder;
pub mod input;
pub mod keys;
pub mod statistics;

use elver_sdk::protocol::CommitReceipt;
use elver_sdk::{Error, ErrorClass};
use parquet::errors::ParquetError;

/// An error of the Parquet library, which hides those of the system in it.
pub fn failed(e: ParquetError) -> Error {
    match e {
        ParquetError::External(inner) => match inner.downcast::<std::io::Error>() {
            Ok(io) => Error::from(*io),
            Err(other) => Error::fatal(other.to_string()),
        },
        other => Error::fatal(other.to_string()),
    }
}

/// The same while reading. What the library cannot read is not a good Parquet file, unless the
/// system says otherwise.
pub fn broken(e: ParquetError) -> Error {
    match e {
        ParquetError::External(_) => failed(e),
        other => Error::new(ErrorClass::BadData, other.to_string()),
    }
}

/// The outcome of a commit is only ever in doubt for the latest ones.
pub const RECEIPTS: usize = 20;

/// Adds a receipt to those kept with a table. Only the newest needs its state.
pub fn keep(receipts: &mut Vec<CommitReceipt>, new: CommitReceipt) {
    receipts.iter_mut().for_each(|r| r.state = Default::default());
    receipts.push(new);
    receipts.drain(..receipts.len().saturating_sub(RECEIPTS));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_latest_receipts_are_kept() {
        let one = |chunk| CommitReceipt {
            run_id: "r".into(),
            chunk,
            last: false,
            rows: 1,
            state: chunk.into(),
        };
        let mut all = vec![];
        (0..30).for_each(|chunk| keep(&mut all, one(chunk)));
        assert_eq!((all.len(), all[0].chunk), (RECEIPTS, 30 - RECEIPTS as u32));
        assert!(all[..RECEIPTS - 1].iter().all(|r| r.state.is_null()));
        assert_eq!(all[RECEIPTS - 1].state, 29);
    }

    #[test]
    fn errors_say_whose_fault_it_is() {
        assert_eq!(broken(ParquetError::General("x".into())).class, ErrorClass::BadData);
        let disk = ParquetError::External(Box::new(std::io::Error::other("full")));
        assert_ne!(broken(disk).class, ErrorClass::BadData);
    }
}
