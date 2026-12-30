use crate::protocol::{settings, *};
use crate::reject::Kept;
use crate::Config;
use crate::{convert, lane, Cancel, Connector, LaneWriter, Sink, Snapshot, Source, Target};
use arrow::datatypes::SchemaRef;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, Write};
use std::os::unix::net::UnixListener;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// How long a connector may take to stop once its runner is gone.
const ORPHANED: Duration = Duration::from_secs(5);

/// Speaks the protocol on stdin/stdout until the runner says stop or goes away.
pub fn serve(connector: impl Connector + 'static) -> ExitCode {
    let cancel = Cancel::default();
    let (tx, rx) = channel::<RequestEnvelope>();
    let for_stdin = cancel.clone();
    // A separate thread, so Cancel gets through while a request is being handled.
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            // The parse error is not repeated: it could quote a secret.
            let Some(id) = request_id(&line) else {
                eprintln!("unreadable request, stopping");
                break;
            };
            match serde_json::from_str::<RequestEnvelope>(&line).map(|e| e.request) {
                Ok(Request::Cancel) => {
                    for_stdin.cancel();
                    reply(id, Ok(Response::Ok));
                }
                Ok(Request::Progress) => {
                    reply(id, Ok(Response::Progress { rows: lane::MOVED.load(Relaxed) }));
                }
                Ok(request) => drop(tx.send(RequestEnvelope { id, request })),
                Err(_) => reply(id, Err(Error::fatal("connector does not understand the request"))),
            }
        }
        // The runner is gone: stop, rather than keep loading as an orphan.
        for_stdin.cancel();
        drop(tx); // Ends the loop below, so whatever does listen is gone in a moment.
                  // Some calls into a driver hear no cancel. The next run needs the target, and nobody would
                  // learn how this ended except from its receipt. Not `exit`, which may wait for that call.
        std::thread::sleep(ORPHANED);
        std::process::abort();
    });

    let mut session = Session::new(&connector, cancel);
    for RequestEnvelope { id, request } in rx {
        if matches!(request, Request::Shutdown) {
            reply(id, Ok(Response::Ok));
            break;
        }
        match contain(|| session.handle(id, request)) {
            Ok(Some(response)) => reply(id, Ok(response)),
            Ok(None) => {} // a lane thread will answer
            Err(e) => reply(id, Err(e)),
        }
    }
    session.stop();
    ExitCode::SUCCESS
}

fn request_id(line: &str) -> Option<u64> {
    serde_json::from_str::<Value>(line).ok()?.get("id")?.as_u64()
}

/// Values that must never leave the process in an error message.
static SECRETS: Mutex<Vec<String>> = Mutex::new(vec![]);

fn remember_secrets(settings: &[Setting], config: &Value) {
    let mut secrets = vec![];
    settings.iter().filter(|s| s.secret).for_each(|s| values(&config[&s.name], &mut secrets));
    remember(secrets);
}

fn values(secret: &Value, all: &mut Vec<String>) {
    match secret {
        Value::Null => {}
        Value::String(text) => all.push(text.clone()),
        Value::Array(list) => list.iter().for_each(|v| values(v, all)),
        // These have switches too, like DEBUG=1. Hiding those would only garble numbers in messages.
        Value::Object(map) => map.values().filter(|v| !is_switch(v)).for_each(|v| values(v, all)),
        Value::Bool(_) | Value::Number(_) => all.push(secret.to_string()),
    }
}

fn is_switch(value: &Value) -> bool {
    match value {
        Value::Bool(_) => true,
        Value::Number(n) => n.to_string().len() < 3,
        Value::String(text) => text.len() < 3 || text == "true" || text == "false",
        _ => false,
    }
}

fn remember(secrets: impl IntoIterator<Item = String>) {
    let mut known = SECRETS.lock().unwrap();
    known.extend(secrets.into_iter().filter(|s| !s.is_empty()));
    // One may be a part of another, of which nothing must stay.
    known.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    known.dedup();
}

fn redact(mut message: String) -> String {
    for secret in SECRETS.lock().unwrap().iter() {
        message = message.replace(secret, "***");
    }
    message
}

fn reply(id: u64, result: Result<Response>) {
    let result = result.map_err(|e| Error { message: redact(e.message), ..e });
    let mut line = serde_json::to_vec(&ResponseEnvelope { id, result }).expect("serializable");
    line.push(b'\n');
    let mut out = std::io::stdout().lock();
    // If this fails the runner is gone, which the stdin thread also notices.
    let _ = out.write_all(&line).and_then(|()| out.flush());
}

/// Turns a panic into an ordinary error, so one bad lane cannot hang the run.
pub(crate) fn contain<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|p| {
        let what = p.downcast_ref::<String>().map(String::as_str);
        let what = what.or_else(|| p.downcast_ref::<&str>().copied()).unwrap_or("unknown panic");
        Err(Error::fatal(format!("connector panicked: {what}")))
    })
}

/// What the SDK saw being read. A position may only move once all of it has been.
#[derive(Default)]
struct Outstanding(HashSet<(u32, u32)>);

struct Reading {
    snapshot: Arc<dyn Snapshot>,
    resume: bool,
    names: Vec<StreamId>,
    /// Of each stream, once planned.
    plans: Vec<Option<Planned>>,
    outstanding: Arc<Mutex<Outstanding>>,
}

#[derive(Clone)]
struct Planned {
    /// Of its lanes.
    schema: SchemaRef,
    max_rejected: u64,
    required: Vec<usize>,
    kept: Option<Arc<Kept>>,
}

/// What the SDK itself saw being staged. A commit must agree with it.
#[derive(Default)]
struct Ledger {
    active: usize,
    /// Why nothing may be committed any more.
    failed: Option<&'static str>,
    slots: HashSet<Slot>,
    /// By chunk and stream.
    rows: HashMap<(u32, u32), u64>,
    committed: HashSet<u32>,
}

impl Ledger {
    fn begin(&mut self, slot: Slot) -> Result<()> {
        if self.committed.contains(&slot.chunk) || !self.slots.insert(slot) {
            return Err(out_of_order(&format!("{slot:?} was already written")));
        }
        self.active += 1;
        Ok(())
    }

    fn end(&mut self, slot: Slot, staged: &Result<u64>) {
        self.active -= 1;
        match staged {
            Ok(rows) => *self.rows.entry((slot.chunk, slot.stream)).or_default() += rows,
            Err(_) => self.failed = Some("a lane failed"),
        }
    }

    fn allows(&self, spec: &CommitSpec) -> Result<()> {
        let refuse = |why: String| Err(Error::fatal(format!("refusing to commit: {why}")));
        if let Some(why) = self.failed {
            return refuse(why.into());
        }
        if self.active > 0 {
            return refuse("a lane is still running".into());
        }
        if self.committed.contains(&spec.chunk) {
            return refuse(format!("chunk {} is already committed", spec.chunk));
        }
        for (i, s) in (0..).zip(&spec.streams) {
            let staged = self.rows.get(&(spec.chunk, i)).copied().unwrap_or(0);
            if staged != s.staged_rows {
                let expected = s.staged_rows;
                return refuse(format!("stream {i}: {expected} rows expected, {staged} staged"));
            }
        }
        Ok(())
    }
}

struct Writing {
    target: Arc<dyn Target>,
    run_id: String,
    streams: usize,
    at_most_once: bool,
    schemas: Vec<SchemaRef>,
    bound: HashMap<PathBuf, UnixListener>,
    ledger: Arc<Mutex<Ledger>>,
}

struct Session<'a> {
    connector: &'a dyn Connector,
    capabilities: Capabilities,
    cancel: Cancel,
    storage: Storage,
    stdio: Option<Arc<File>>,
    source: Option<Box<dyn Source>>,
    sink: Option<Box<dyn Sink>>,
    reading: Option<Reading>,
    writing: Option<Writing>,
    lanes: Vec<JoinHandle<()>>,
}

fn out_of_order(what: &str) -> Error {
    Error::fatal(format!("protocol misuse: {what}"))
}

impl<'a> Session<'a> {
    fn new(connector: &'a dyn Connector, cancel: Cancel) -> Self {
        Self {
            connector,
            capabilities: connector.capabilities(),
            cancel,
            storage: Storage::default(),
            stdio: None,
            source: None,
            sink: None,
            reading: None,
            writing: None,
            lanes: vec![],
        }
    }

    fn source(&self) -> Result<&dyn Source> {
        self.source.as_deref().ok_or_else(|| out_of_order("not configured as a source"))
    }
    fn sink(&self) -> Result<&dyn Sink> {
        self.sink.as_deref().ok_or_else(|| out_of_order("not configured as a sink"))
    }
    fn reading(&mut self) -> Result<&mut Reading> {
        self.reading.as_mut().ok_or_else(|| out_of_order("no open read"))
    }
    fn writing(&mut self) -> Result<&mut Writing> {
        self.writing.as_mut().ok_or_else(|| out_of_order("target is not locked"))
    }

    fn handle(&mut self, id: u64, request: Request) -> Result<Option<Response>> {
        let cancel = self.cancel.clone();
        // Only cleanup and commit lookups may run after a cancel.
        if !matches!(request, Request::Abort | Request::LookupCommit { .. }) {
            cancel.check()?;
        }
        Ok(Some(match request {
            Request::Hello { protocol } => Response::Hello(ConnectorInfo {
                name: self.connector.name().into(),
                version: self.connector.version().into(),
                protocol: PROTOCOL
                    .negotiate(protocol)
                    .ok_or_else(|| Error::config("incompatible protocol version"))?,
                capabilities: self.capabilities.clone(),
            }),
            Request::Storage { storage } => {
                remember(storage.secrets());
                self.storage = storage;
                Response::Ok
            }
            Request::Stdio { path } => {
                self.stdio = Some(crate::stdio::receive(&path)?);
                Response::Ok
            }
            Request::Configure { role, config, streams } => {
                // Between two rounds of a run that follows, nothing may stay open or locked.
                self.let_go();
                let caps = &self.capabilities;
                let (feature, accepted) = match role {
                    Role::Source => (Feature::Source, &caps.source_settings),
                    Role::Sink | Role::Errors | Role::Saved => (Feature::Sink, &caps.sink_settings),
                };
                caps.require(feature)?;
                remember_secrets(accepted, &config);
                streams.iter().for_each(|s| remember_secrets(accepted, &s.settings));
                let config = Config::new(accepted, config, streams)?;
                let config =
                    config.with_storage(self.storage.clone()).with_stdio(self.stdio.clone());
                let config = match role {
                    Role::Saved => {
                        self.capabilities.require(Feature::Source)?;
                        let known = &self.capabilities.source_settings;
                        config.map(|config| {
                            let mut config = config.clone();
                            if let Some(all) = config.as_object_mut() {
                                all.retain(|k, v| {
                                    !v.is_null() && known.iter().any(|s| s.name == *k)
                                });
                            }
                            settings::validate(known, config)
                        })?
                    }
                    _ => config,
                };
                match role {
                    Role::Source => self.source = Some(self.connector.source(&config)?),
                    Role::Sink => self.sink = Some(self.connector.sink(&config)?),
                    Role::Errors => self.sink = Some(self.connector.errors(&config)?),
                    Role::Saved => self.source = Some(self.connector.saved(&config)?),
                }
                if config.ignored() {
                    let why = "this connector does not support settings of single streams";
                    return Err(Error::fatal(why));
                }
                Response::Ok
            }
            Request::Check => {
                if let Some(s) = &self.source {
                    s.check(&cancel)?;
                }
                if let Some(s) = &self.sink {
                    s.check(&cancel)?;
                }
                Response::Ok
            }
            Request::Discover => Response::Streams { streams: self.source()?.discover(&cancel)? },

            Request::OpenRead(spec) => {
                self.reading = None; // release the old view first
                let resume = matches!(spec.mode, ReadMode::Resume { .. });
                let cursor = spec.streams.iter().any(|s| s.cursor.is_some());
                let caps = &self.capabilities;
                caps.require(if resume { Feature::Resume } else { Feature::ReadTable })?;
                if cursor {
                    caps.require(Feature::Cursor)?;
                }
                if spec.streams.len() > 1 {
                    caps.require(Feature::ReadTogether)?;
                }
                if spec.streams.is_empty() || (resume && cursor) {
                    return Err(out_of_order("a read needs streams, and a cursor or a position"));
                }
                let snapshot = self.source()?.open(&spec, &cancel)?;
                let cursors = (0..spec.streams.len()).map(|i| snapshot.bounds(i)).collect();
                self.reading = Some(Reading {
                    snapshot: snapshot.into(),
                    resume,
                    names: spec.streams.iter().map(|s| s.stream.clone()).collect(),
                    plans: vec![None; spec.streams.len()],
                    outstanding: Arc::default(),
                });
                Response::ReadOpened(ReadOpened { cursors })
            }
            Request::PlanRead { stream, spec } => {
                let reading = self.reading()?;
                let i = stream as usize;
                if !matches!(reading.plans.get(i), Some(None)) {
                    return Err(out_of_order("stream is unknown or already planned"));
                }
                let mut plan = reading.snapshot.plan(i, &spec)?;
                if plan.changes && !reading.resume {
                    return Err(Error::fatal("only a resumed read may produce changes"));
                }
                // Only all of a key identifies a row, and not all of it may have been selected.
                let there = |k: &String| plan.schema.fields.iter().any(|f| f.name == *k);
                if !plan.changes && !plan.key.iter().all(there) {
                    plan.key.clear();
                }
                // What the source works with. The sink gets the stricter one.
                let schema = convert::to_arrow(&plan.lane_schema()?);
                let mut required = vec![];
                for (i, f) in plan.schema.fields.iter_mut().enumerate() {
                    // A delete has nothing but its key, so only the target can check changes.
                    if !plan.changes && f.nullable && spec.required.contains(&f.name) {
                        f.nullable = false;
                        required.push(i);
                    }
                }
                let mut outstanding = reading.outstanding.lock().unwrap();
                for p in &plan.partitions {
                    if !outstanding.0.insert((stream, p.index)) {
                        return Err(Error::fatal(format!("partition {} planned twice", p.index)));
                    }
                }
                let name = &reading.names[i];
                let name = format!("{:?} {}", name.namespace, name.name);
                reading.plans[i] = Some(Planned {
                    schema,
                    max_rejected: spec.max_rejected,
                    required,
                    kept: spec.keep_rejected.then(|| Arc::new(Kept::new(name))),
                });
                Response::ReadPlan(plan)
            }
            Request::ReadPartition { stream, partition, lane } => {
                let reading = self.reading()?;
                let plan = reading.plans.get(stream as usize).cloned().flatten();
                let plan = plan.ok_or_else(|| out_of_order("read before plan"))?;
                let snapshot = reading.snapshot.clone();
                let outstanding = reading.outstanding.clone();
                self.spawn(id, move || {
                    let connection = lane::connect(&lane)?;
                    let _guard = lane::interrupt_on_cancel(&connection, &cancel)?;
                    let result = (|| {
                        let Planned { schema, max_rejected, required, kept } = plan;
                        let mut out = LaneWriter::start(
                            connection,
                            &lane.token,
                            schema.clone(),
                            max_rejected,
                            required,
                            kept,
                        )?;
                        snapshot.read(stream as usize, &partition, schema, &mut out, &cancel)?;
                        cancel.check()?;
                        out.finish()
                    })();
                    if result.is_err() && cancel.is_set() {
                        return Err(Error::cancelled());
                    }
                    let (rows, rejected) = result?;
                    outstanding.lock().unwrap().0.remove(&(stream, partition.index));
                    Ok(Response::Read { rows, rejected })
                });
                return Ok(None);
            }
            Request::ReadRejected { stream, lane, run_id } => {
                let plan = self.reading()?.plans.get(stream as usize).cloned().flatten();
                let kept = plan.and_then(|p| p.kept);
                let kept = kept.ok_or_else(|| out_of_order("rejected rows were not kept"))?;
                self.spawn(id, move || {
                    let connection = lane::connect(&lane)?;
                    let _guard = lane::interrupt_on_cancel(&connection, &cancel)?;
                    let schema = convert::to_arrow(&errors_schema());
                    let mut out =
                        LaneWriter::start(connection, &lane.token, schema, 0, vec![], None)?;
                    kept.send(&mut out, &run_id)?;
                    let (rows, rejected) = out.finish()?;
                    Ok(Response::Read { rows, rejected })
                });
                return Ok(None);
            }
            Request::FinishRead => {
                let reading = self.reading()?;
                let unread = reading.outstanding.lock().unwrap().0.len();
                if unread > 0 || reading.plans.iter().any(Option::is_none) {
                    return Err(out_of_order(&format!("{unread} partitions were not read")));
                }
                let end = reading.snapshot.finish()?;
                if end.position.is_some() != reading.resume || (end.more && !reading.resume) {
                    return Err(Error::fatal("a resumed read, and no other, returns a position"));
                }
                Response::ReadFinished(end)
            }
            Request::Acknowledge { position } => {
                self.capabilities.require(Feature::Resume)?;
                self.source()?.acknowledge(&position, &cancel)?;
                Response::Ok
            }

            Request::LockTarget { pipeline, streams, run_id, at_most_once: known } => {
                self.writing = None; // release the old locks first
                self.capabilities.require(Feature::Sink)?;
                if streams.len() > 1 {
                    self.capabilities.require(Feature::CommitTogether)?;
                }
                if streams.is_empty()
                    || streams.iter().collect::<HashSet<_>>().len() < streams.len()
                {
                    return Err(out_of_order("targets must be given, and only once each"));
                }
                let target = self.sink()?.lock(&pipeline, &streams, &run_id, &cancel)?;
                let status = one_each(target.status()?, streams.len())?;
                let at_most_once = status.iter().any(|s| s.at_most_once);
                if at_most_once && status.iter().any(|s| s.last_commit.is_some()) {
                    return Err(Error::fatal("a target that keeps no receipts returned one"));
                }
                if at_most_once && !known {
                    let why = "what is sent there cannot be looked up, and this version of elver \
                               would send it twice after a failure; it needs a newer elver";
                    return Err(Error::config(why));
                }
                self.writing = Some(Writing {
                    target: target.into(),
                    run_id,
                    streams: streams.len(),
                    at_most_once,
                    schemas: vec![],
                    bound: HashMap::new(),
                    ledger: Arc::default(),
                });
                Response::Locked { streams: status }
            }
            Request::Prepare { streams } => {
                let caps = self.capabilities.clone();
                let writing = self.writing()?;
                let streams = one_each(streams, writing.streams)?;
                if writing.ledger.lock().unwrap().active > 0 {
                    return Err(out_of_order("prepare while lanes are running"));
                }
                let mut schemas = vec![];
                for s in &streams {
                    s.check(&caps)?;
                    schemas.push(convert::to_arrow(&s.lane_schema()?));
                }
                writing.target.prepare(&streams, &schemas)?;
                writing.schemas = schemas;
                Response::Ok
            }
            Request::BindLane { lane } => {
                let listener = lane::bind(&lane)?;
                self.writing()?.bound.insert(lane.path, listener);
                Response::Ok
            }
            Request::WriteLane { lane, slot } => {
                let w = self.writing()?;
                let schema = w
                    .schemas
                    .get(slot.stream as usize)
                    .cloned()
                    .ok_or_else(|| out_of_order("write before prepare"))?;
                let listener =
                    w.bound.remove(&lane.path).ok_or_else(|| out_of_order("lane is not bound"))?;
                let (target, ledger) = (w.target.clone(), w.ledger.clone());
                ledger.lock().unwrap().begin(slot)?;
                self.spawn(id, move || {
                    let done =
                        contain(|| write_lane(&*target, listener, &lane, slot, &schema, &cancel));
                    ledger.lock().unwrap().end(slot, &done);
                    done.map(|rows| Response::Written(WriteReceipt { slot, rows }))
                });
                return Ok(None);
            }
            Request::Commit(spec) => {
                if spec.chunk > 0 || !spec.last {
                    self.capabilities.require(Feature::Chunks)?;
                }
                let w = self.writing()?;
                if spec.streams.len() != w.streams {
                    return Err(out_of_order("a commit must cover every locked target"));
                }
                w.ledger.lock().unwrap().allows(&spec)?;
                let result = contain(|| Ok(w.target.commit(&spec)));
                // A panic or a wrong receipt says nothing about what became visible, so neither may
                // be reported as a plain failure: a retry could then load the data twice.
                let result = result.unwrap_or_else(|panic| {
                    Err(Error::new(ErrorClass::CommitUnknown, panic.message))
                });
                let result = result.and_then(|receipts| {
                    if receipts == spec.receipts(&w.run_id) {
                        return Ok(Response::Committed { receipts });
                    }
                    let why = "connector returned a receipt that does not match the commit";
                    Err(Error::new(ErrorClass::CommitUnknown, why))
                });
                let mut ledger = w.ledger.lock().unwrap();
                match &result {
                    Ok(_) => drop(ledger.committed.insert(spec.chunk)),
                    Err(e) if e.class == ErrorClass::CommitUnknown => {
                        ledger.failed = Some("an earlier commit has an unknown outcome");
                    }
                    Err(_) => {}
                }
                result?
            }
            Request::LookupCommit { run_id, chunk } => {
                let w = self.writing()?;
                if w.at_most_once {
                    // Finding nothing would mean that it is safe to commit again.
                    let why =
                        "this target keeps no receipts, so nobody can tell what was committed";
                    return Err(Error::fatal(why));
                }
                let found = one_each(w.target.lookup(&run_id, chunk)?, w.streams)?;
                let all: Option<Vec<_>> = found.iter().cloned().collect();
                if all.is_none() && found.iter().any(Option::is_some) {
                    let why = format!("chunk {chunk} of run {run_id} is only partly committed");
                    return Err(Error::fatal(why));
                }
                Response::Lookup { receipts: all }
            }
            Request::Abort => {
                self.stop();
                Response::Ok
            }
            Request::Cancel | Request::Progress | Request::Shutdown => {
                unreachable!("handled by serve")
            }
        }))
    }

    fn spawn(&mut self, id: u64, work: impl FnOnce() -> Result<Response> + Send + 'static) {
        self.lanes.retain(|l| !l.is_finished());
        self.lanes.push(std::thread::spawn(move || reply(id, contain(work))));
    }

    /// Discards staging and releases the snapshot and lock.
    fn let_go(&mut self) {
        if let Some(w) = self.writing.take() {
            let _ = contain(|| {
                w.target.abort();
                Ok(())
            });
        }
        self.reading = None;
    }

    /// Ends all lanes, discards staging and releases the snapshot and lock.
    fn stop(&mut self) {
        self.cancel.cancel();
        self.lanes.drain(..).for_each(|l| drop(l.join()));
        self.let_go();
        if let Some(sink) = &self.sink {
            let _ = contain(|| {
                sink.release();
                Ok(())
            });
        }
    }
}

/// Connectors and the runner answer in lists that must line up.
fn one_each<T>(list: Vec<T>, streams: usize) -> Result<Vec<T>> {
    if list.len() == streams {
        return Ok(list);
    }
    Err(Error::fatal(format!(
        "expected one entry for each of {streams} streams, got {}",
        list.len()
    )))
}

fn write_lane(
    target: &dyn Target,
    listener: UnixListener,
    spec: &LaneSpec,
    slot: Slot,
    schema: &SchemaRef,
    cancel: &Cancel,
) -> Result<u64> {
    let mut writer = target.writer(slot, cancel)?;
    let received =
        lane::receive(listener, &spec.token, schema, cancel, |batch| writer.write(batch))?;
    let staged = writer.finish()?;
    if staged != received {
        return Err(Error::fatal(format!("{received} rows received but {staged} staged")));
    }
    Ok(received)
}
