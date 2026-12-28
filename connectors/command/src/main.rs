//! A declared program as the system: its stdout is a source, its stdin is a sink.
//! See README.md for the contract a program must keep.

mod config;
mod format;
mod process;
mod sink;
mod source;

use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{serve, Config, Connector, Error, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Command)
}

struct Command;

impl Connector for Command {
    fn name(&self) -> &str {
        "command"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            source_settings: config::source_settings(),
            sink_settings: config::sink_settings(),
            // One command's output is held whole, so partitions read from memory and lanes
            // stage to files: neither needs a limit of its own.
            max_readers: None,
            max_writers: None,
            ..Capabilities::default()
        }
        .limit(
            Feature::Merge,
            "a command is given rows once and cannot be asked to find and change rows it took \
             earlier; append them as history, or replace",
        )
        .limit(
            Feature::Deletes,
            "deletes are applied by merging, and a command cannot merge; a change feed can be \
             appended as history with its _elver_deleted column",
        )
        .limit(
            Feature::Alter,
            "the command owns what it did with earlier rows, so a changed schema needs a \
             replace, or the command changed to match",
        )
        .limit(
            Feature::Chunks,
            "the command is run once with all the rows, so there is no point at which part of a \
             load is committed and the rest is not",
        )
        .limit(
            Feature::CommitTogether,
            "each stream is its own command, and several programs cannot commit in one atomic \
             step",
        )
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let own = std::sync::Mutex::new(vec![]);
        let reads = config.each_own(|stream, config| {
            let mut read = config::Read::new(config)?;
            if let Some(stream) = stream {
                own.lock().unwrap().push(stream.stream.clone());
                read.own_key = stream.sets("key");
            }
            Ok(read)
        })?;
        let all = config.all()?.clone();
        let names = source::names(&all, &own.lock().unwrap())?;
        Ok(Box::new(source::CommandSource::new(reads, names)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        let writes = config.each(config::Write::new)?;
        Ok(Box::new(sink::CommandSink::new(writes)?))
    }
    fn saved(&self, _config: &Config) -> Result<Box<dyn Source>> {
        // Rejected rows go to the command like any others, and what it did with them is its own
        // affair: there is nothing here to read back.
        Err(Error::config(
            "a command sink saves no rows that Elver can read back; rejected rows were given to \
             the command, so look where it put them",
        ))
    }
}
