//! `storage` in a pipeline file.

use elver_config::Pipeline;
use elver_protocol::storage::Address;
use elver_protocol::{Capabilities, ConnectorInfo, Request, PROTOCOL};
use serde_json::{json, Value};

const FILE: &str = "from: csv\nto: parquet\nstreams: [a]\n";

fn parse(storage: &str) -> Result<Pipeline, String> {
    let env = |name: &str| match name {
        "BUCKET" => Some("lake".into()),
        "KEY" => Some("hunter2".into()),
        "DIGITS" => Some("0123".into()),
        _ => None,
    };
    Pipeline::parse(&format!("{FILE}storage:{storage}\n"), "p", env).map_err(|e| e.to_string())
}

fn of(p: &Pipeline, address: &str) -> Value {
    p.storage.of(&Address::parse(address).unwrap()).clone()
}

#[test]
fn settings_by_address() {
    let p = parse(
        "
  s3://acme-lake:                # another account
    profile: production
  s3://test:
    endpoint: http://localhost:9000
    access_key_id: ${DIGITS}
    secret_access_key: ${KEY}
  \"gs://${BUCKET}\": { credentials: /secrets/google.json }
  az://exports: { account: acmedata, sas_token: ${KEY} }
  abfss://c@acct.dfs.core.windows.net:",
    )
    .unwrap();
    assert_eq!(of(&p, "s3://acme-lake/raw"), json!({"profile": "production"}));
    let test = json!({"endpoint": "http://localhost:9000", "access_key_id": "0123",
                      "secret_access_key": "hunter2"});
    assert_eq!(of(&p, "s3://test/x"), test);
    assert_eq!(of(&p, "gs://lake/x"), json!({"credentials": "/secrets/google.json"}));
    assert_eq!(of(&p, "abfss://c@acct.dfs.core.windows.net/x"), json!({}));

    assert!(!format!("{p:?}").contains("hunter2"));
    assert!(p.all_settings().any(|s| s["sas_token"] == "hunter2"), "to be hidden");
}

#[test]
fn without_it_nothing_is_sent() {
    let connector = |storage| ConnectorInfo {
        name: "x".into(),
        version: String::new(),
        protocol: PROTOCOL,
        capabilities: Capabilities { storage, ..Capabilities::default() },
    };
    let (yes, no) = (connector(true), connector(false));
    let p = parse("").unwrap();
    assert!(p.storage.is_empty() && p.storage_for(&yes.capabilities).is_none());
    assert!(p.storage_is_used([&no, &no]).is_ok());

    let p = parse(" { s3://b: { region: x } }").unwrap();
    assert!(p.storage_for(&no.capabilities).is_none());
    let sent = p.storage_for(&yes.capabilities).unwrap();
    assert!(!format!("{sent:?}").contains("region"));
    assert!(matches!(sent, Request::Storage { storage } if storage == p.storage));
    assert!(p.storage_is_used([&no, &yes]).is_ok());
    let e = p.storage_is_used([&no, &no]).unwrap_err().message;
    assert!(e.contains("beta") && e.contains("neither"), "{e}");
}

#[test]
fn mistakes_name_the_line_and_never_a_value() {
    for (storage, line, part) in [
        ("\n  s3://b: { regoin: hunter2 }", 5, "did you mean \"region\"?"),
        ("\n  s3://b: { access_key_id: hunter2 }", 5, "needs \"secret_access_key\""),
        ("\n  s3://b:\n  s3://b/: { region: x }", 6, "twice"),
        ("\n  lake: { region: x }", 5, "expected s3://bucket"),
        ("\n  s3://me:hunter2@b: { region: x }", 5, "contains credentials"),
        ("\n  s3://b: hunter2", 5, "mapping"),
        ("\n  s3://${NOPE}: { region: x }", 5, "NOPE"),
        ("\n  s3://b: { region: ${NOPE} }", 5, "NOPE"),
        (" [s3://b]", 4, "storage must be"),
    ] {
        let e = parse(storage).unwrap_err();
        assert!(e.contains(part) && e.contains(&format!("{line}")), "{storage}: {e}");
        assert!(!e.contains("hunter2"), "{e}");
    }
    let e = Pipeline::parse(&format!("{FILE}storrage: {{}}"), "p", |_| None).unwrap_err();
    assert!(e.to_string().contains("did you mean \"storage\""), "{e}");
}

/// The examples of docs/pipeline-file.md, as they are.
#[test]
fn the_examples_in_the_docs_are_right() {
    let docs = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/pipeline-file.md");
    let docs = std::fs::read_to_string(docs).unwrap();
    let examples: Vec<_> = docs.split("```yaml\n").filter(|t| t.starts_with("storage:")).collect();
    assert_eq!(examples.len(), 3);
    for example in examples {
        let storage = example.split("```").next().unwrap();
        let text = format!("from: csv\nto: csv\nstreams: [a]\n{storage}");
        let pipeline = Pipeline::parse(&text, "p", |_| Some("x".into()));
        let pipeline = pipeline.unwrap_or_else(|e| panic!("{example}: {e}"));
        assert!(!pipeline.storage.is_empty());
    }
}
