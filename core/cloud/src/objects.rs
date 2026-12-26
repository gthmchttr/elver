//! What Elver asks of a store.

use crate::Problem;
use bytes::Bytes;
use elver_sdk::Cancel;
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// Which content an object has. It changes with every write.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Version {
    /// The ETag.
    pub tag: String,
    /// What Google wants to hear in place of the ETag when an object is replaced. A listing does
    /// not say it, so this is only complete if it comes from reading or writing the object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Object {
    /// Its name in the bucket, without `/` in front.
    pub key: String,
    pub size: u64,
    pub version: Version,
}

/// An object that was looked at by itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    pub object: Object,
    /// What [`Objects::begin`] was told, if the store keeps that. Azure does not.
    pub load: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub enum When<'a> {
    Always,
    /// There must be no such object.
    Absent,
    /// It must not have changed.
    Same(&'a Version),
}

/// A large object that nobody can see until it is finished.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Upload {
    pub key: String,
    pub id: String,
    /// What [`Objects::part`] returned, in order.
    pub parts: Vec<String>,
}

/// One bucket. Calls try again by themselves when that may help.
///
/// Only [`put`](Self::put) has conditions, on purpose: some stores silently ignore them when an
/// upload is finished or an object deleted.
pub trait Objects: Send + Sync {
    /// Everything whose name begins with this text, in no order.
    fn list(&self, prefix: &str, cancel: &Cancel) -> Result<Vec<Object>, Problem>;

    fn head(&self, key: &str, cancel: &Cancel) -> Result<Found, Problem>;

    /// All of a small object.
    fn get(&self, key: &str, cancel: &Cancel) -> Result<(Bytes, Version), Problem>;

    /// A part of an object, which must still be the one that was looked at.
    fn read(
        &self,
        object: &Object,
        range: Range<u64>,
        cancel: &Cancel,
    ) -> Result<Bytes, Problem>;

    /// Writes a small object in one step. If the answer was lost and it is tried again, it may say
    /// [`Changed`](Problem::Changed) because of its own first try.
    fn put(
        &self,
        key: &str,
        body: Bytes,
        when: When<'_>,
        cancel: &Cancel,
    ) -> Result<Version, Problem>;

    /// Begins an upload and returns its id. `load` is kept with the object, where a store can.
    fn begin(&self, key: &str, load: &str, cancel: &Cancel) -> Result<String, Problem>;

    /// Uploads a part, counted from 0. All but the last must have the same size.
    fn part(
        &self,
        key: &str,
        id: &str,
        number: usize,
        body: Bytes,
        cancel: &Cancel,
    ) -> Result<String, Problem>;

    /// Makes an upload visible. Also from another process, and also again: that says either that it
    /// worked or [`Missing`](Problem::Missing), depending on the store.
    fn finish(&self, upload: &Upload, cancel: &Cancel) -> Result<(), Problem>;

    /// Gives up an upload. On Azure this does nothing, and the store forgets it after a week.
    fn give_up(&self, key: &str, id: &str, cancel: &Cancel) -> Result<(), Problem>;

    /// Gives up an upload in such a way that even a request still under way cannot finish it. May
    /// delete an object of that name.
    fn kill(&self, key: &str, id: &str, cancel: &Cancel) -> Result<(), Problem> {
        self.give_up(key, id, cancel)
    }

    /// It is no problem if there is none.
    fn delete(&self, key: &str, cancel: &Cancel) -> Result<(), Problem>;
}
