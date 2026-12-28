//! The user's stdin as a source and stdout as a sink, as CSV, JSON or Arrow.
//! See README.md: the runner passes those streams on extra descriptors, because a
//! connector's own stdin and stdout carry the protocol.

mod config;
mod input;
mod sink;
mod source;
mod write;

use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{serve, Config, Connector, Error, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Stdio)
}

struct Stdio;

impl Connector for Stdio {
    fn name(&self) -> &str {
        "stdio"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            source_settings: config::source_settings(),
            sink_settings: config::sink_settings(),
            max_readers: Some(1),
            max_writers: Some(1),
            flat: true,
            stdin: true,
            stdout: true,
            ..Capabilities::default()
        }
        .limit(
            Feature::Resume,
            "stdin is read whole each time and has no position to continue from; \
             pipe the new rows and read them in full, or use a cursor column",
        )
        .limit(Feature::ReadTogether, "stdin holds one stream")
        .limit(
            Feature::Merge,
            "stdout holds no rows, so a row already written cannot be found and changed",
        )
        .limit(
            Feature::Deletes,
            "stdout holds no rows, so a row already written cannot be found and removed",
        )
        .limit(
            Feature::Alter,
            "stdout has no existing table to alter; the written document simply has \
             the new columns",
        )
        .limit(
            Feature::Chunks,
            "stdout cannot take a load in chunks: an earlier chunk would be visible \
             before a later one failed, and there is nowhere to remember where it stopped",
        )
        .limit(Feature::CommitTogether, "stdout holds one stream")
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let all = config.all()?.clone();
        let stream = all.get("stream").and_then(|v| v.as_str()).unwrap_or("stdin").to_string();
        let configs = config.each(config::Read::new)?;
        Ok(Box::new(source::Stdin::new(configs, stream)?))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        let configs = config.each(config::Write::new)?;
        Ok(Box::new(sink::Stdout::new(configs)?))
    }
    fn errors(&self, _config: &Config) -> Result<Box<dyn Sink>> {
        Err(Error::config(
            "bad rows cannot be saved to stdout beside the data; save them to a file \
             or database instead",
        ))
    }
    fn saved(&self, _config: &Config) -> Result<Box<dyn Source>> {
        Err(Error::config(
            "saved bad rows cannot be read back from stdout; save them to a file or \
             database instead",
        ))
    }
}
