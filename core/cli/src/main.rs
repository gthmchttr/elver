//! The `elver` command.

mod catalog;
mod connectors;
mod errors;
mod follow;
mod init;
mod install;
mod plan;
mod preview;
mod run;
mod status;
mod ui;

use clap::builder::styling::{AnsiColor, Styles};
use clap::{Args, Parser, Subcommand};
use connectors::{failure, Connectors, Scrub};
use elver_config::Pipeline;
use elver_protocol::{ColumnType, ErrorClass, Role, StreamId};
use elver_runner::{stdio, Cancel, Changed, Failure, Runner};
use serde_json::{json, Value};
use signal_hook::consts::{SIGINT, SIGTERM};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use ui::Ui;

const FAILED: u8 = 1;
/// Also what clap uses for a wrong command line.
const REFUSED: u8 = 2;
/// What a shell reports for a program that Ctrl-C ended.
const CANCELLED: u8 = 130;
/// How far apart rounds begin, unless `--every` says something else.
const EVERY: Duration = Duration::from_secs(10);

const HELP: Styles = Styles::styled()
    .header(AnsiColor::Green.on_default().bold())
    .usage(AnsiColor::Green.on_default().bold())
    .literal(AnsiColor::Cyan.on_default())
    .placeholder(AnsiColor::Yellow.on_default())
    .error(AnsiColor::Red.on_default().bold());

/// Load tables from one system into another, fast, without ever leaving a half-finished load.
#[derive(Parser)]
#[command(
    name = "elver",
    version,
    arg_required_else_help = true,
    styles = HELP,
    after_help = "\
\x1b[1;32mStart here:\x1b[0m
  elver install postgres duckdb
  elver init orders.yaml --from postgres --to duckdb
  elver check orders.yaml
  elver plan orders.yaml
  elver run orders.yaml

\x1b[1;32mExit codes:\x1b[0m
  0    success
  1    something failed: a load, or reaching a system
  2    wrong command line, pipeline file or settings; nothing was loaded
  130  cancelled by Ctrl-C or SIGTERM, which is a success for run --follow

Connectors are programs named elver-connector-<name>. They are looked for next to
elver, then in the directory ELVER_CONNECTORS names, then in PATH."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write a pipeline file to start from
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver init
  elver init orders.yaml --from postgres --to duckdb

An existing file is never overwritten.")]
    Init {
        /// The file to write
        #[arg(default_value = "pipeline.yaml")]
        file: PathBuf,
        /// Connector to read from, such as postgres. If left out, one that is installed
        #[arg(long, value_name = "CONNECTOR")]
        from: Option<String>,
        /// Connector to write to, such as duckdb. If left out, one that is installed
        #[arg(long, value_name = "CONNECTOR")]
        to: Option<String>,
    },
    /// List the installed connectors and how each can read and write
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver connectors              all of them, with the modes they support
  elver connectors postgres     one, with its modes, limits and settings")]
    Connectors {
        /// The connector to describe in detail, such as postgres
        name: Option<String>,
        #[command(flatten)]
        json: Json,
    },
    /// Install connectors, or other versions of them
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver install postgres duckdb     the newest versions that work with this elver
  elver install postgres@0.1.0      this version, for example to go back

Connectors are installed next to elver, or where the one they replace is. Every
download is checked against the list of releases, and started once before it is used.
If anything goes wrong, nothing is changed.")]
    Install {
        /// Connectors, such as postgres or postgres@0.1.0
        #[arg(required = true, value_name = "CONNECTOR")]
        connectors: Vec<String>,
        /// The directory to install into
        #[arg(long)]
        dir: Option<PathBuf>,
    },
    /// Bring elver and the installed connectors up to date
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver upgrade              elver and every installed connector
  elver upgrade postgres     only this connector

Elver is only upgraded to a version that every installed connector works with.")]
    Upgrade {
        /// Connectors to upgrade. If left out, elver and all that are installed
        #[arg(value_name = "CONNECTOR")]
        connectors: Vec<String>,
    },
    /// Is the file valid, are the connectors installed, can both ends be reached?
    #[command(after_help = "\
\x1b[1;32mExample:\x1b[0m
  elver check orders.yaml")]
    Check {
        /// The pipeline file
        file: PathBuf,
        #[command(flatten)]
        json: Json,
    },
    /// Show what a run would do and why, without moving data
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver plan orders.yaml
  elver plan orders.yaml --json | jq '.units[].streams[].write'")]
    Plan {
        /// The pipeline file
        file: PathBuf,
        #[command(flatten)]
        state: State,
        #[command(flatten)]
        json: Json,
    },
    /// Show a few rows of a source stream, without touching the destination
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver preview orders.yaml
  elver preview orders.yaml public.customers --rows 50 | less -S

The stream need not be in the file. If none is named, it is the file's first one.")]
    Preview {
        /// The pipeline file
        file: PathBuf,
        /// A stream of the source, as in public.orders
        stream: Option<String>,
        /// How many rows to show
        #[arg(short = 'n', long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..=10_000))]
        rows: u32,
    },
    /// Write saved bad rows out as they were, to correct and load them
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver errors orders.yaml orders > fix.csv
  elver errors orders.yaml orders --source data/may.csv > fix.csv

Rows of CSV files come with the header of their file. Rows of databases and Parquet
files come as JSON, one object on each line. They are saved with `errors: true`.")]
    Errors {
        /// The pipeline file
        file: PathBuf,
        /// The stream whose bad rows to write, such as orders
        stream: String,
        /// Only rows that came from this file or table
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
    },
    /// Load the streams of a pipeline
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver run orders.yaml
  elver run orders.yaml --json > result.json
  elver run orders.yaml --follow --every 1m      keeps loading what is new
  cat orders.csv | elver run load.yaml           from: { csv: { path: \"-\" } }
  elver run export.yaml | gzip > orders.csv.gz   to: { csv: { path: \"-\" } }

Ctrl-C stops in good order; pressing it again quits at once. Either way the next
run carries on correctly. Progress goes to stderr, the result to stdout.
If the rows go to stdout, the result goes to stderr too.

With --follow, every stream needs `read: resume` or a cursor. Trouble that may pass is
waited for, and Ctrl-C or SIGTERM ends it with exit code 0.")]
    Run {
        /// The pipeline file
        file: PathBuf,
        /// Go on loading what is new, until it is stopped
        #[arg(long)]
        follow: bool,
        /// Least time between two looks for something new, such as 10s, 5m or 1h [default: 10s].
        /// A destination of files or versions gets a new one each time there is something
        #[arg(long, value_name = "TIME", requires = "follow", value_parser = follow::every)]
        every: Option<Duration>,
        #[command(flatten)]
        state: State,
        #[command(flatten)]
        json: Json,
    },
    /// Show past runs and how far each stream is loaded
    #[command(after_help = "\
\x1b[1;32mExamples:\x1b[0m
  elver status                 all pipelines run from this directory
  elver status orders.yaml     one pipeline, in detail")]
    Status {
        /// The pipeline file
        file: Option<PathBuf>,
        #[command(flatten)]
        state: State,
        #[command(flatten)]
        json: Json,
    },
}

#[derive(Args)]
struct Json {
    /// Write the result as one JSON document
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct State {
    /// Database with the history of runs [default: .elver/state.db next to the pipeline file]
    #[arg(long, value_name = "PATH")]
    state: Option<PathBuf>,
}

/// How a command ended, once it has shown its result.
pub struct Outcome(u8);

impl Outcome {
    /// A result that could not be written is a failure.
    fn said(printed: bool) -> Self {
        Self(if printed { 0 } else { FAILED })
    }
}

/// Why a command got nowhere.
enum Refusal {
    File(elver_config::Error),
    Failures(Vec<Failure>),
}
impl From<Vec<Failure>> for Refusal {
    fn from(failures: Vec<Failure>) -> Self {
        Self::Failures(failures)
    }
}

fn main() -> ExitCode {
    let command = Cli::parse().command;
    let ui = Arc::new(Ui::new());
    let cancel = Cancel::default();
    allow_files();
    if let Err(e) = listen(&ui, &cancel) {
        ui.say(&format!("cannot listen for signals: {e}"));
        return FAILED.into();
    }
    let json = match &command {
        Command::Connectors { json, .. }
        | Command::Check { json, .. }
        | Command::Plan { json, .. }
        | Command::Run { json, .. }
        | Command::Status { json, .. } => json.json,
        Command::Init { .. }
        | Command::Install { .. }
        | Command::Upgrade { .. }
        | Command::Preview { .. }
        | Command::Errors { .. } => false,
    };
    let loading = matches!(command, Command::Run { .. });
    let mut connectors = Connectors::new(ui.clone());
    let result = execute(command, &ui, &mut connectors, &cancel);
    connectors.last_words();
    let code = match result {
        Ok(Outcome(code)) => code,
        Err(refusal) => refuse(&ui, refusal, (json, loading), &connectors.scrub, &cancel),
    };
    code.into()
}

/// Files a connector may need to have open. macOS allows a program 256 unless it asks for more.
const OPEN_FILES: u64 = 4096;

/// Lets connectors, which inherit it, open as many files as they need. Where the system refuses,
/// they run with what there is.
fn allow_files() {
    use rustix::process::{getrlimit, setrlimit, Resource};
    let mut limit = getrlimit(Resource::Nofile);
    let wanted = limit.maximum.map_or(OPEN_FILES, |most| most.min(OPEN_FILES));
    if limit.current.is_some_and(|now| now < wanted) {
        limit.current = Some(wanted);
        let _ = setrlimit(Resource::Nofile, limit);
    }
}

/// The first signal cancels, which leaves everything in order. The second one does not wait.
fn listen(ui: &Arc<Ui>, cancel: &Cancel) -> std::io::Result<()> {
    let mut signals = signal_hook::iterator::Signals::new([SIGINT, SIGTERM])?;
    let (ui, cancel) = (ui.clone(), cancel.clone());
    std::thread::spawn(move || {
        for _ in signals.forever() {
            if cancel.is_set() {
                cancel.kill();
                std::process::exit(CANCELLED.into());
            }
            cancel.cancel();
            ui.say("Stopping. Press Ctrl-C again to quit at once.");
        }
    });
    Ok(())
}

fn execute(
    command: Command,
    ui: &Arc<Ui>,
    connectors: &mut Connectors,
    cancel: &Cancel,
) -> Result<Outcome, Refusal> {
    let mut load = |file: &Path| {
        let pipeline = Pipeline::load(file).map_err(Refusal::File)?;
        connectors.scrub = Scrub::new(pipeline.all_settings());
        connectors.home = home(file);
        Ok::<_, Refusal>(pipeline)
    };
    match command {
        Command::Init { file, from, to } => {
            Ok(init::init(ui, connectors, &file, from, to, cancel)?)
        }
        Command::Connectors { name, json } => {
            Ok(catalog::connectors(ui, connectors, name.as_deref(), json.json, cancel)?)
        }
        Command::Install { connectors: names, dir } => {
            Ok(install::install(ui, connectors, &names, dir, cancel)?)
        }
        Command::Upgrade { connectors: names } => {
            Ok(install::upgrade(ui, connectors, &names, cancel)?)
        }
        Command::Check { file, json } => {
            let pipeline = load(&file)?;
            Ok(plan::check(ui, connectors, &file, &pipeline, json.json, cancel)?)
        }
        Command::Plan { file, state, json } => {
            let pipeline = load(&file)?;
            let runner = runner(connectors, &pipeline, state_path(state.state, Some(&file))?)?;
            Ok(plan::plan(ui, &connectors.scrub, &runner, &file, &pipeline, json.json, cancel)?)
        }
        Command::Preview { file, stream, rows } => {
            let pipeline = load(&file)?;
            let rows = rows as usize;
            Ok(preview::preview(ui, connectors, &pipeline, stream.as_deref(), rows, cancel)?)
        }
        Command::Errors { file, stream, source } => {
            let pipeline = load(&file)?;
            Ok(errors::errors(ui, connectors, &pipeline, &stream, source.as_deref(), cancel)?)
        }
        Command::Run { file, follow, every, state, json } => {
            if follow {
                ui.one_line_each();
            }
            let pipeline = load(&file)?;
            if stdio::used(&pipeline, Role::Sink) {
                ui.leave_stdout();
            }
            let runner = runner(connectors, &pipeline, state_path(state.state, Some(&file))?)?;
            if follow {
                let how = (every.unwrap_or(EVERY), json.json);
                return Ok(follow::follow(ui, connectors, runner, &pipeline, how, cancel)?);
            }
            Ok(run::run(ui, connectors, &runner, &pipeline, json.json, cancel)?)
        }
        Command::Status { file, state, json } => {
            let pipeline = match &file {
                Some(file) => Some(status::name(file).map_err(Refusal::File)?),
                None => None,
            };
            let state = match state.state {
                Some(path) => path,
                None => default_state(file.as_deref()),
            };
            Ok(status::status(ui, &state, pipeline, file.as_deref(), json.json)?)
        }
    }
}

fn runner(
    connectors: &Connectors,
    pipeline: &Pipeline,
    state: PathBuf,
) -> Result<Runner, Vec<Failure>> {
    connectors.require(&[&pipeline.source.connector, &pipeline.sink.connector])?;
    let mut runner = Runner::new(state);
    let connectors = connectors.clone();
    runner.find = Box::new(move |name| connectors.command(name));
    Ok(runner)
}

fn home(file: &Path) -> PathBuf {
    match file.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir.into(),
        _ => ".".into(),
    }
}

/// Next to the file, so it does not matter from where a pipeline is run, and pipelines of the same
/// name in other places are kept apart.
fn default_state(file: Option<&Path>) -> PathBuf {
    file.map_or_else(|| ".".into(), home).join(".elver/state.db")
}

fn state_path(given: Option<PathBuf>, file: Option<&Path>) -> Result<PathBuf, Vec<Failure>> {
    if let Some(path) = given {
        return Ok(path);
    }
    let path = default_state(file);
    let dir = path.parent().expect("just joined");
    // The history belongs to this machine, not in version control.
    let made = std::fs::create_dir_all(dir).and_then(|()| match dir.join(".gitignore") {
        ignore if ignore.exists() => Ok(()),
        ignore => std::fs::write(ignore, "*\n"),
    });
    made.map(|()| path.clone()).map_err(|e| {
        let what = format!("cannot create {}: {e}", dir.display());
        vec![failure(what, ErrorClass::Config, "say where to keep the history with --state")]
    })
}

/// Shows why a command got nowhere, and returns the exit code. Only for one that was `loading` is
/// it news that the destination did not change.
fn refuse(
    ui: &Ui,
    refusal: Refusal,
    (as_json, loading): (bool, bool),
    scrub: &Scrub,
    cancel: &Cancel,
) -> u8 {
    let failures = match refusal {
        Refusal::File(e) => {
            if as_json {
                let problems = e.problems.iter().map(|p| {
                    json!({"what": p.message, "class": "config", "file": e.file,
                           "line": p.line, "column": p.column})
                });
                print_json(
                    ui,
                    &json!({"status": "failed", "problems": problems.collect::<Vec<_>>()}),
                );
            } else {
                ui.say(&ui::clean_lines(&e.to_string()));
                let what = ui::count(e.problems.len() as u64, "problem");
                ui.say(&format!("{} in the pipeline file. Nothing was done.", ui.err().bad(&what)));
            }
            return REFUSED;
        }
        Refusal::Failures(failures) => failures,
    };
    let failures: Vec<_> = failures.into_iter().map(|f| scrub.failure(f)).collect();
    let code = if cancel.is_set() {
        CANCELLED
    } else if failures.iter().any(|f| f.class == ErrorClass::Config) {
        REFUSED
    } else {
        FAILED
    };
    if as_json {
        let status = if code == CANCELLED { "cancelled" } else { "failed" };
        let problems: Vec<_> = failures.iter().map(failure_json).collect();
        print_json(ui, &json!({"status": status, "problems": problems}));
    } else if code == CANCELLED {
        ui.say(if loading { "Cancelled. Nothing was loaded." } else { "Cancelled." });
    } else {
        failures.iter().for_each(|f| ui.say(&failure_text(ui, f, loading)));
    }
    code
}

fn failure_text(ui: &Ui, f: &Failure, loading: bool) -> String {
    let (style, mut text) = (ui.err(), f.to_string());
    if !loading {
        let stream = f.stream.as_ref().map(|s| format!("{s}: ")).unwrap_or_default();
        text = format!("{stream}{}\n  next: {}", f.what, f.next);
    }
    format!("{} {}", style.bad("failed:"), style.wrap(&ui::clean_lines(&text), 0))
}

fn failure_json(f: &Failure) -> Value {
    let (changed, detail) = match &f.changed {
        Changed::No(how) => ("no", how),
        Changed::Yes(how) => ("yes", how),
        Changed::Unknown(how) => ("unknown", how),
    };
    json!({"stream": f.stream, "what": f.what, "class": f.class,
           "destination_changed": changed, "destination": detail, "next": f.next})
}

fn print_json(ui: &Ui, value: &Value) -> bool {
    ui.print(&if ui.lines() { format!("{value}\n") } else { format!("{value:#}\n") })
}

pub fn label(id: &StreamId) -> String {
    match &id.namespace {
        Some(namespace) => format!("{namespace}.{}", id.name),
        None => id.name.clone(),
    }
}

pub fn type_name(ty: &ColumnType) -> String {
    use ColumnType::*;
    match ty {
        Bool => "true or false",
        Int16 => "int16",
        Int32 => "int32",
        Int64 => "int64",
        Float32 => "float32",
        Float64 => "float64",
        Decimal { precision, scale } => return format!("decimal({precision},{scale})"),
        NumericText => "decimal",
        Text => "text",
        Binary => "binary",
        Date => "date",
        Time => "time",
        Timestamp { utc: true } => "timestamp, UTC",
        Timestamp { utc: false } => "timestamp",
        Uuid => "uuid",
        Json => "json",
    }
    .into()
}

/// A path as it can be typed into a shell.
pub fn shell_word(path: &Path) -> String {
    let text = ui::clean(&path.display().to_string());
    let plain = |c: char| c.is_alphanumeric() || "/._-+=:@%,".contains(c);
    if !text.is_empty() && text.chars().all(plain) {
        text
    } else {
        format!("'{}'", text.replace('\'', r"'\''"))
    }
}
