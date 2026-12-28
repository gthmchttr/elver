//! The synthetic connector: a source that generates deterministic rows and a sink that discards
//! rows and counts them. For benchmarks, load tests and pipeline smoke tests, where the data
//! itself does not matter but its shape, size and repeatability do.
//!
//! No feature is limited: the source supports table, cursor and resume reads of several streams
//! together, and the sink supports append, replace, merge, deletes, alter, chunks and
//! commit-together, keeping only counts, hashes and receipts in its state file.

mod config;
mod generate;
mod sink;
mod source;

use config::parse_source;
use elver_sdk::protocol::{Capabilities, OpenSpec, Setting, SettingKind, StreamId, StreamInfo};
use elver_sdk::{serve, Cancel, Config, Connector, Error, Result, Sink, Snapshot, Source};
use sink::{Shared, SyntheticSink};
use source::SyntheticSource;
use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

fn main() -> ExitCode {
    serve(Synthetic::default())
}

#[derive(Default)]
struct Synthetic {
    /// One shared state per state file, so the errors sink locks with the data sink, not against it.
    shared: Mutex<HashMap<String, Arc<Shared>>>,
}

impl Synthetic {
    fn sink_for(&self, config: &Config) -> Result<Box<dyn Sink>> {
        let all = config.all()?;
        let state = all
            .get("state")
            .and_then(|v| v.as_str())
            .unwrap_or(".elver-synthetic.json")
            .to_string();
        let shared = self
            .shared
            .lock()
            .expect("shared lock")
            .entry(state.clone())
            .or_insert_with(Shared::new)
            .clone();
        Ok(Box::new(SyntheticSink::new(&state, shared)))
    }
}

impl Connector for Synthetic {
    fn name(&self) -> &str {
        "synthetic"
    }

    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            source_settings: vec![
                Setting::optional("rows", SettingKind::Int, "rows to generate per stream")
                    .default(1000)
                    .at_least(0),
                Setting::optional(
                    "seed",
                    SettingKind::Int,
                    "seed the generation; the same seed makes the same rows",
                )
                .default(1),
                Setting::optional(
                    "columns",
                    SettingKind::Json,
                    "columns to generate, each with name, type and generate; see the README",
                ),
                Setting::optional(
                    "key",
                    SettingKind::List,
                    "columns that identify a row; defaults to id, or the first sequence column",
                ),
                Setting::optional(
                    "update_rate",
                    SettingKind::Json,
                    "share of each resumed batch that updates earlier rows, 0 to 1",
                )
                .default(0),
                Setting::optional(
                    "delete_rate",
                    SettingKind::Json,
                    "share of each resumed batch that deletes earlier rows, 0 to 1",
                )
                .default(0),
            ],
            sink_settings: vec![Setting::optional(
                "state",
                SettingKind::Text,
                "state file holding counts, hashes and receipts, or none for memory only",
            )
            .default(".elver-synthetic.json")
            .shared()],
            max_readers: None,
            max_writers: None,
            default_namespace: None,
            default_in_settings: false,
            flat: true,
            storage: false,
            limits: Vec::new(),
        }
    }

    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let named = Mutex::new(Vec::new());
        let configs = config.each_own(|own, value| {
            if let Some(own) = own {
                let stream: &StreamId = own.stream;
                if !stream.name.ends_with('*') {
                    named.lock().expect("named lock").push(stream.clone());
                }
            }
            parse_source(value)
        })?;
        Ok(Box::new(SyntheticSource::new(configs, named.into_inner().expect("named lock"))))
    }

    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        self.sink_for(config)
    }

    /// Rejected rows go to the same null sink, under their own target name, and commit with the
    /// data beside them.
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        self.sink_for(config)
    }

    /// Rows the sink took are gone by design, so there is nothing to read back. Failing clearly
    /// beats generating fresh rows and calling them the saved ones.
    fn saved(&self, _config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(SavedSource))
    }
}

struct SavedSource;

fn saved_error() -> Error {
    Error::config(
        "the synthetic sink discards rows and keeps only counts and hashes, so saved rows \
         cannot be read back",
    )
}

impl Source for SavedSource {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        Err(saved_error())
    }
    fn discover(&self, _cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        Err(saved_error())
    }
    fn open(&self, _spec: &OpenSpec, _cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        Err(saved_error())
    }
}
