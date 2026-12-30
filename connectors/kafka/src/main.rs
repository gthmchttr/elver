//! Topics of Apache Kafka and what speaks its protocol, as a source and a sink. See README.md for
//! what is guaranteed.

mod client;
mod pump;
mod receipts;
mod registry;
mod sink;
mod source;
mod table;
mod topic_id;

use elver_files::settings::Find;
use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
use std::process::ExitCode;
use std::sync::Arc;

fn main() -> ExitCode {
    serve(Kafka)
}

struct Kafka;

fn choice(name: &str, options: &[&str], help: &str) -> Setting {
    let options = options.iter().map(|o| o.to_string()).collect();
    Setting::optional(name, SettingKind::Choice { options }, help)
}

fn source_settings() -> Vec<Setting> {
    use SettingKind::{Bool, Text};
    let mut all = client::settings();
    all.extend([
        choice(
            "value",
            &["raw", "json", "avro", "json_schema", "protobuf"],
            "what values are written in: raw loads messages as they are, json makes a column of \
             each field, avro and json_schema need a registry; protobuf is refused",
        )
        .default("raw"),
        Setting::optional(
            "changes",
            Bool,
            "the key of a message is the key of a row, the value the row, and no value deletes it",
        )
        .default(false),
    ]);
    all.extend(Find::typing(false));
    all.extend([
        Setting::optional("registry", Text, "address of the schema registry, like https://host"),
        Setting::optional("registry_user", Text, "name or API key to log in there with"),
        Setting::optional("registry_password", Text, "password or secret for it").secret(),
        Setting::optional("allow_http", Bool, "allow a registry without encryption").default(false),
    ]);
    all
}

fn sink_settings() -> Vec<Setting> {
    use SettingKind::Int;
    let mut all = client::settings();
    all.extend([
        Setting::optional("partitions", Int, "of a new topic; default: what the server is set to")
            .between(1, 100_000),
        Setting::optional(
            "replication",
            Int,
            "copies of a new topic, on as many servers; default: what the server is set to",
        )
        .between(1, 1000),
        choice("compression", &["lz4", "zstd", "snappy", "gzip", "none"], "of the messages")
            .default("lz4")
            .shared(),
        Setting::optional(
            "transaction_timeout",
            Int,
            "seconds after which Kafka gives up a transaction, and so the longest time for a \
             chunk; the server allows 900 unless it is set to more",
        )
        .default(900)
        .between(10, 86_400)
        .shared(),
    ]);
    all
}

impl Connector for Kafka {
    fn name(&self) -> &str {
        "kafka"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            source_settings: source_settings(),
            sink_settings: sink_settings(),
            max_readers: Some(8),
            max_writers: Some(8),
            flat: true,
            ..Capabilities::default()
        }
        .limit(Feature::Cursor, "a topic cannot be searched by a column; use read: resume")
        .limit(
            Feature::Replace,
            "a topic is a log, and emptying it and filling it again is never one step, so readers \
             would see it empty or half full; use append, or merge into a compacted topic",
        )
        .limit(
            Feature::CommitTogether,
            "the transaction that shuts out an older run belongs to one topic",
        )
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let options = Arc::new(config.each(table::Options::new)?);
        Ok(Box::new(source::Topics { cluster: client::Cluster::new(config.all()?)?, options }))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::new(config)?))
    }
}
