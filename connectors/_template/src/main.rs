//! TODO: what this connector reads from and writes to. See docs/connectors.md for the rules.

use elver_sdk::protocol::{Capabilities, OpenSpec, StreamInfo};
use elver_sdk::{serve, Cancel, Connector, Error, Result, Sink, Snapshot, Source, Target};
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Example)
}

struct Example;

impl Connector for Example {
    fn name(&self) -> &str {
        "example"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        // TODO: list the settings each side needs (use `secret()` for passwords and tokens), and
        // declare with `limit` each feature this system cannot support, with a reason a user sees.
        Capabilities::default()
    }
    fn source(&self, _config: Value) -> Result<Box<dyn Source>> {
        Ok(Box::new(ExampleSource))
    }
    fn sink(&self, _config: Value) -> Result<Box<dyn Sink>> {
        Ok(Box::new(ExampleSink))
    }
}

struct ExampleSource;

impl Source for ExampleSource {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        Err(Error::fatal("TODO: check the source can be reached"))
    }
    fn discover(&self, _cancel: &Cancel) -> Result<Vec<StreamInfo>> {
        Err(Error::fatal("TODO: list the streams"))
    }
    fn open(&self, _spec: &OpenSpec, _cancel: &Cancel) -> Result<Box<dyn Snapshot>> {
        Err(Error::fatal("TODO: fix one consistent view of the requested streams"))
    }
}

struct ExampleSink;

impl Sink for ExampleSink {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        Err(Error::fatal("TODO: check the destination can be reached"))
    }
    fn lock(
        &self,
        _pipeline: &str,
        _streams: &[elver_sdk::protocol::StreamId],
        _run_id: &str,
        _cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        Err(Error::fatal("TODO: take the exclusive lock and clear staging left by dead runs"))
    }
}
