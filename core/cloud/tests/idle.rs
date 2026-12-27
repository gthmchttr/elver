//! A program of its own, as threads that were started stay.

use elver_cloud::{started, Address, Storage, Stores};

/// Whoever loads local files must not pay for clouds.
#[test]
fn nothing_starts_before_the_first_request() {
    let mut storage = Storage::default();
    storage.add("s3://b", serde_json::json!({"region": "eu-west-1"})).unwrap();
    let stores = Stores::new(storage.into());
    assert!(!Address::looks_like("data/x.csv"));
    Address::parse("s3://b/x.csv").unwrap();
    drop(stores);
    assert!(!started());
}
