//! Excel and OpenDocument workbooks as a source and a sink. See README.md for how files,
//! sheets and streams belong together.

mod binary;
mod cell;
mod config;
mod ods;
mod package;
mod sheet;
mod sink;
mod source;
mod xlsx;
mod xml;

use elver_files::settings::{Find, Place, Writing};
use elver_sdk::protocol::{errors_schema, Capabilities};
use elver_sdk::{Config, Connector, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    elver_files::serve(Excel)
}

struct Excel;

impl Connector for Excel {
    fn name(&self) -> &str {
        "excel"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        elver_files::capabilities(config::source_settings(), config::sink_settings())
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        // A stream that names its sheet in one workbook is that sheet, so two sheets of one
        // workbook can be two streams. In a folder, sheet is just how that stream is read.
        let own_stream = |own: Option<elver_sdk::Own<'_>>, config: &serde_json::Value| {
            let path = config["path"].as_str().unwrap_or_default();
            let plain = elver_files::settings::uncompressed(path).to_ascii_lowercase();
            own.is_some_and(|own| own.sets("sheet"))
                && !path.contains(['*', '?', '['])
                && config::SOURCE_ENDINGS.iter().any(|ending| plain.ends_with(ending))
        };
        let reads =
            Find::each_with(config, |c| Ok(source::Excel::new(config::Read::new(c)?)), own_stream)?;
        Ok(Box::new(elver_files::source::Files(reads)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::sink(config, config::writing)
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::errors(config, config::writing)
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        // Saved bad rows are a workbook like any other, with the sheet the sink wrote. The
        // sink's settings are the ones given here, so they are read as a source's too: `sheet`
        // and `header` mean the same, and the rest is not a source setting and is left out.
        let saved = Place::saved(config, &config::SINK_ENDINGS)?.map(|config| {
            let mut config = config.clone();
            // A timestamp cell has no zone, and a whole number cell is a double: say what
            // these two columns are, as the errors schema has them.
            if let Some(types) = config["types"].as_object_mut() {
                types.insert("rejected_at".into(), "timestamptz".into());
                types.insert("line".into(), "bigint".into());
            }
            if config["header"] == false {
                let names = errors_schema().fields.into_iter().map(|f| f.name);
                config["columns"] = names.collect::<Vec<_>>().into();
            }
            Ok(config)
        })?;
        self.source(&saved)
    }
}
