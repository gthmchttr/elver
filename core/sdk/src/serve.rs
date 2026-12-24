use crate::protocol::{Request, RequestEnvelope, Response, ResponseEnvelope, Role, *};
use crate::{convert, lane, Cancel, Connector, LaneWriter, Sink, Snapshot, Source, Target};
use arrow::datatypes::SchemaRef;
use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::os::unix::net::UnixListener;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// Speaks the protocol on stdin/stdout until the runner says stop or goes away.
pub fn serve(connector: impl Connector + 'static) -> ExitCode {
    let cancel = Cancel::default();
    let (tx, rx) = channel::<RequestEnvelope>();
    let for_stdin = cancel.clone();
    // A separate thread, so Cancel gets through while a request is being handled.
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            match serde_json::from_str::<RequestEnvelope>(&line) {
                Ok(RequestEnvelope { id, request: Request::Cancel }) => {
                    for_stdin.cancel();
                    reply(id, Ok(Response::Ok));
                }
                Ok(request) => drop(tx.send(request)),
                Err(e) => {
                    eprintln!("unreadable request, stopping: {e}");
                    break;
                }
            }
        }
        // The runner is gone: stop, rather than keep loading as an orphan.
        for_stdin.cancel();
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

fn reply(id: u64, result: Result<Response>) {
    let mut line = serde_json::to_vec(&ResponseEnvelope { id, result }).expect("serializable");
    line.push(b'\n');
    let mut out = std::io::stdout().lock();
    // If this fails the runner is gone, which the stdin thread also notices.
    let _ = out.write_all(&line).and_then(|()| out.flush());
}

/// Turns a panic into an ordinary error, so one bad lane cannot hang the run.
fn contain<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|p| {
        let what = p.downcast_ref::<String>().map(String::as_str);
        let what = what.or_else(|| p.downcast_ref::<&str>().copied()).unwrap_or("unknown panic");
        Err(Error::fatal(format!("connector panicked: {what}")))
    })
}

struct Reading {
    snapshot: Arc<dyn Snapshot>,
    schema: Option<SchemaRef>,
}

/// What the SDK itself saw being staged. A commit must agree with it.
#[derive(Default)]
struct Ledger {
    active: usize,
    failed: bool,
    rows: HashMap<u32, u64>,
}

struct Writing {
    target: Arc<dyn Target>,
    run_id: String,
    schema: Option<SchemaRef>,
    bound: HashMap<PathBuf, UnixListener>,
    ledger: Arc<Mutex<Ledger>>,
}

struct Session<'a> {
    connector: &'a dyn Connector,
    cancel: Cancel,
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
            cancel,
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
                source: self.connector.source_caps(),
                sink: self.connector.sink_caps(),
            }),
            Request::Configure { role, config } => {
                match role {
                    Role::Source => self.source = Some(self.connector.source(config)?),
                    Role::Sink => self.sink = Some(self.connector.sink(config)?),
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

            Request::OpenRead { stream, cursor } => {
                self.reading = None; // release the old snapshot first
                let snapshot = self.source()?.open(&stream, cursor.as_deref(), &cancel)?;
                let bounds = snapshot.bounds();
                self.reading = Some(Reading { snapshot: snapshot.into(), schema: None });
                Response::ReadOpened(ReadOpened { cursor: bounds })
            }
            Request::PlanRead(spec) => {
                let reading = self.reading()?;
                let (schema, partitions) = reading.snapshot.plan(&spec)?;
                reading.schema = Some(convert::to_arrow(&schema));
                Response::ReadPlan { schema, partitions }
            }
            Request::ReadPartition { partition, lane } => {
                let reading = self.reading()?;
                let schema =
                    reading.schema.clone().ok_or_else(|| out_of_order("read before plan"))?;
                let snapshot = reading.snapshot.clone();
                self.spawn(id, move || read_lane(&*snapshot, &partition, &lane, schema, &cancel));
                return Ok(None);
            }

            Request::LockTarget { pipeline, stream, run_id } => {
                self.writing = None; // release the old lock first
                let target = self.sink()?.lock(&pipeline, &stream, &run_id, &cancel)?;
                let status = target.status()?;
                self.writing = Some(Writing {
                    target: target.into(),
                    run_id,
                    schema: None,
                    bound: HashMap::new(),
                    ledger: Arc::default(),
                });
                Response::Locked(status)
            }
            Request::Prepare(spec) => {
                let schema = convert::to_arrow(&spec.schema);
                let writing = self.writing()?;
                writing.target.prepare(&spec, schema.clone())?;
                writing.schema = Some(schema);
                Response::Ok
            }
            Request::BindLane { lane } => {
                let listener = lane::bind(&lane)?;
                self.writing()?.bound.insert(lane.path, listener);
                Response::Ok
            }
            Request::WriteLane { lane, slot } => {
                let w = self.writing()?;
                let schema =
                    w.schema.clone().ok_or_else(|| out_of_order("write before prepare"))?;
                let listener =
                    w.bound.remove(&lane.path).ok_or_else(|| out_of_order("lane is not bound"))?;
                let (target, ledger) = (w.target.clone(), w.ledger.clone());
                ledger.lock().unwrap().active += 1;
                self.spawn(id, move || {
                    let done =
                        contain(|| write_lane(&*target, listener, &lane, slot, &schema, &cancel));
                    let mut l = ledger.lock().unwrap();
                    l.active -= 1;
                    match &done {
                        Ok(rows) => *l.rows.entry(slot.chunk).or_default() += rows,
                        Err(_) => l.failed = true,
                    }
                    done.map(|rows| Response::Written(WriteReceipt { slot, rows }))
                });
                return Ok(None);
            }
            Request::Commit(spec) => {
                let w = self.writing()?;
                {
                    let l = w.ledger.lock().unwrap();
                    let staged = l.rows.get(&spec.chunk).copied().unwrap_or(0);
                    if l.active > 0 || l.failed {
                        return Err(Error::fatal(
                            "refusing to commit: a lane failed or is running",
                        ));
                    }
                    if staged != spec.staged_rows {
                        let why = format!("{} rows expected, {staged} staged", spec.staged_rows);
                        return Err(Error::fatal(format!("refusing to commit: {why}")));
                    }
                }
                let receipt = w.target.commit(&spec)?;
                debug_assert_eq!(receipt.run_id, w.run_id);
                Response::Committed(receipt)
            }
            Request::LookupCommit { run_id, chunk } => {
                Response::Lookup { receipt: self.writing()?.target.lookup(&run_id, chunk)? }
            }
            Request::Abort => {
                self.stop();
                Response::Ok
            }
            Request::Cancel | Request::Shutdown => unreachable!("handled by serve"),
        }))
    }

    fn spawn(&mut self, id: u64, work: impl FnOnce() -> Result<Response> + Send + 'static) {
        self.lanes.retain(|l| !l.is_finished());
        self.lanes.push(std::thread::spawn(move || reply(id, contain(work))));
    }

    /// Ends all lanes, discards staging and releases the snapshot and lock.
    fn stop(&mut self) {
        self.cancel.cancel();
        self.lanes.drain(..).for_each(|l| drop(l.join()));
        if let Some(w) = self.writing.take() {
            let _ = contain(|| {
                w.target.abort();
                Ok(())
            });
        }
        self.reading = None;
    }
}

fn read_lane(
    snapshot: &dyn Snapshot,
    partition: &Partition,
    spec: &LaneSpec,
    schema: SchemaRef,
    cancel: &Cancel,
) -> Result<Response> {
    let stream = lane::connect(spec)?;
    let _guard = lane::interrupt_on_cancel(&stream, cancel)?;
    let result = (|| {
        let mut out = LaneWriter::start(stream, &spec.token, schema.clone())?;
        snapshot.read(partition, schema, &mut out, cancel)?;
        cancel.check()?;
        out.finish()
    })();
    match result {
        Err(_) if cancel.is_set() => Err(Error::cancelled()),
        other => other.map(|rows| Response::Read { rows }),
    }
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
