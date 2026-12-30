//! Cancellation, clean output, secrets and processes that outlive their use.

use super::drive::{self, read_spec, Conn, LIMIT};
use super::values::{many, pairs};
use super::{ensure, Case, CheckResult, Ctx, Done, MARK};
use crate::driver::configure;
use crate::peer::{Capture, Feed};
use elver_protocol::*;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use Feature::{Sink, Source};

const PROMPT: Duration = Duration::from_secs(2);

pub(super) const CASES: &[Case] = &[
    Case { name: "cancel stops a blocked read within 2s", needs: &[Source], run: cancel_source },
    Case { name: "cancel stops a waiting write within 2s", needs: &[Sink], run: cancel_sink },
    Case {
        name: "only protocol on stdout, exits with its runner",
        needs: &[Source],
        run: raw_source,
    },
    Case { name: "only protocol on stdout, exits holding a lock", needs: &[Sink], run: raw_sink },
    Case { name: "secrets stay out of errors and logs", needs: &[Source], run: source_secrets },
    Case { name: "sink secrets stay out of errors and logs", needs: &[Sink], run: sink_secrets },
    Case { name: "a stream has settings of its own", needs: &[Source], run: source_settings },
    Case { name: "a target has settings of its own", needs: &[Sink], run: sink_settings },
];

fn cancel_and_time(conn: &Conn, waiting: client::InFlight) -> Result<()> {
    let began = Instant::now();
    conn.call(Request::Cancel)?;
    let reply = waiting.wait_timeout(PROMPT);
    ensure!(reply.is_some(), "still running {PROMPT:?} after cancel");
    ensure!(matches!(reply, Some(Err(_))), "a cancelled lane reported success");
    let _ = conn.client.send(Request::Shutdown);
    let pid = conn.client.pid();
    while running(pid) {
        ensure!(began.elapsed() < PROMPT, "the process is still alive {PROMPT:?} after cancel");
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

/// A zombie is finished; only its parent has not collected it yet.
fn running(pid: u32) -> bool {
    // `ps` rather than /proc, which macOS does not have. A zombie has exited.
    let pid = pid.to_string();
    let ps = std::process::Command::new("ps").args(["-o", "stat=", "-p", &pid]).output();
    let stat = ps.expect("ps is needed to watch processes").stdout;
    !stat.is_empty() && !stat.starts_with(b"Z")
}

fn cancel_source(ctx: &Ctx) -> CheckResult {
    let table = pairs("stuck");
    let wide = "x".repeat(1000);
    let rows: Vec<_> = (0..6000).map(|i| super::values::pair(i, &wide)).collect();
    ctx.sandbox.seed(&table, &rows)?;
    let source = Conn::source(ctx)?;
    drive::open(&source, &[&table], None, super::source::full_read(ctx))?;
    let mut plan = drive::plan(&source, 0, read_spec(1))?;
    let lane = source.lane()?;
    let capture = Capture::bind(&lane)?;
    let partition = plan.partitions.remove(0);
    let waiting = source.client.send(Request::ReadPartition { stream: 0, partition, lane })?;
    // Connected but never read from, so the source blocks on a full socket.
    let _held = capture.accept(|| None)?;
    std::thread::sleep(Duration::from_millis(100));
    cancel_and_time(&source, waiting)?;
    Ok(Done::Checked)
}

fn cancel_sink(ctx: &Ctx) -> CheckResult {
    let table = pairs("stuck");
    let sink = Conn::sink(ctx)?;
    let mode = super::sink::base_mode(ctx)?;
    let puts = [drive::Put::new(&table, mode, vec![])];
    let status = drive::lock(&sink, &["stuck"], "stuck")?;
    drive::prepare(&sink, &puts, &status)?;
    let (lane, waiting) = drive::open_lane(&sink, Slot { stream: 0, partition: 0, chunk: 0 })?;
    // A source that stops sending half way.
    let mut feed = Feed::connect(&lane, &puts[0].lane_schema()?)?;
    feed.send(&many(0..100, "half"))?;
    std::thread::sleep(Duration::from_millis(100));
    cancel_and_time(&sink, waiting)?;
    super::values::target_empty(ctx, &table, "after cancel")?;
    Ok(Done::Checked)
}

/// A connector spoken to by hand, so every byte of its output is seen.
struct Raw {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Receiver<std::io::Result<String>>,
    next: u64,
}

impl Raw {
    fn spawn(ctx: &Ctx) -> Result<Self> {
        let mut command = ctx.harness.command();
        command.env(MARK, &ctx.mark).stdin(Stdio::piped()).stdout(Stdio::piped());
        command.stderr(Stdio::null());
        let mut child = command.spawn()?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().ok_or_else(|| Error::fatal("no stdout"))?;
        let (tx, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Self { child, stdin, lines, next: 0 })
    }

    fn check(line: std::io::Result<String>) -> Result<ResponseEnvelope> {
        let line = line.map_err(|e| Error::fatal(format!("stdout is not text: {e}")))?;
        serde_json::from_str(&line).map_err(|_| {
            let start: String = line.chars().take(80).collect();
            Error::fatal(format!("wrote something else than the protocol to stdout: {start:?}"))
        })
    }

    fn call(&mut self, request: Request) -> Result<Response> {
        self.next += 1;
        let mut line = serde_json::to_vec(&RequestEnvelope { id: self.next, request })
            .map_err(|e| Error::fatal(e.to_string()))?;
        line.push(b'\n');
        self.stdin.as_mut().ok_or_else(|| Error::fatal("closed"))?.write_all(&line)?;
        let reply = self.lines.recv_timeout(LIMIT).map_err(|_| Error::fatal("no reply"))?;
        let reply = Self::check(reply)?;
        ensure!(reply.id == self.next, "answered request {} with id {}", self.next, reply.id);
        reply.result
    }

    /// Closes stdin, as a dying runner would.
    fn abandon(mut self) -> Result<()> {
        self.stdin = None;
        let deadline = Instant::now() + PROMPT;
        while self.child.try_wait()?.is_none() {
            if Instant::now() > deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                ensure!(false, "still running {PROMPT:?} after its runner went away");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        // Whatever was written on the way out. A child holding the pipe open ends the wait.
        while let Ok(line) = self.lines.recv_timeout(PROMPT) {
            Self::check(line)?;
        }
        Ok(())
    }
}

impl Drop for Raw {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn raw(ctx: &Ctx, role: Role, config: Value) -> Result<Raw> {
    let mut raw = Raw::spawn(ctx)?;
    raw.call(Request::Hello { protocol: PROTOCOL })?;
    configure(|r| raw.call(r), role, config, vec![])?;
    raw.call(Request::Check)?;
    Ok(raw)
}

fn raw_source(ctx: &Ctx) -> CheckResult {
    let table = pairs("quiet");
    ctx.sandbox.seed(&table, &many(0..100, "q"))?;
    let mut source = raw(ctx, Role::Source, ctx.sandbox.source_settings())?;
    let Response::Streams { streams } = source.call(Request::Discover)? else {
        return Err(Error::fatal("discover gave another answer"));
    };
    let stream = streams.into_iter().find(|s| s.id.name == "quiet").map(|s| s.id);
    let stream = stream.ok_or_else(|| Error::fatal("discover does not list the table"))?;
    let streams = vec![StreamOpen { stream, cursor: None, repeats: false }];
    source.call(Request::OpenRead(OpenSpec { streams, mode: super::source::full_read(ctx) }))?;
    source.call(Request::PlanRead { stream: 0, spec: read_spec(2) })?;
    source.abandon()?;
    Ok(Done::Checked)
}

fn raw_sink(ctx: &Ctx) -> CheckResult {
    let mut sink = raw(ctx, Role::Sink, ctx.sandbox.sink_settings())?;
    let streams = vec![drive::stream_id("quiet")];
    let pipeline = "conformance".into();
    sink.call(Request::LockTarget {
        pipeline,
        streams,
        run_id: "quiet".into(),
        at_most_once: true,
    })?;
    sink.abandon()?;
    drive::lock_after_crash(&Conn::sink(ctx)?, &["quiet"], "next")?;
    Ok(Done::Checked)
}

fn source_settings(ctx: &Ctx) -> CheckResult {
    own_settings(ctx, Role::Source, &ctx.caps().source_settings, ctx.sandbox.source_settings())
}
fn sink_settings(ctx: &Ctx) -> CheckResult {
    own_settings(ctx, Role::Sink, &ctx.caps().sink_settings, ctx.sandbox.sink_settings())
}

/// Whatever is not declared to be for the whole connection can be set for one stream.
fn own_settings(ctx: &Ctx, role: Role, known: &[Setting], config: Value) -> CheckResult {
    let configure = |settings: Value| {
        let streams = vec![StreamSettings { stream: drive::stream_id("own"), settings }];
        let conn = Conn::spawn(ctx)?;
        configure(|r| conn.call(r), role, config.clone(), streams).map(drop)
    };
    configure(json!({}))?;
    for setting in known {
        let value = Some(&config[&setting.name]).filter(|v| !v.is_null());
        let value = value.or(setting.default.as_ref()).cloned().unwrap_or_default();
        let name = &setting.name;
        match configure(json!({ name.as_str(): value })) {
            Ok(()) => ensure!(!setting.shared, "{name:?} is shared, but one stream could set it"),
            Err(e) => {
                ensure!(setting.shared, "{name:?} cannot be set for one stream: {e}");
                ensure!(e.class == ErrorClass::Config, "{name:?}: not a config error: {e}");
            }
        }
    }
    Ok(Done::Checked)
}

fn source_secrets(ctx: &Ctx) -> CheckResult {
    secrets(ctx, Role::Source)
}
fn sink_secrets(ctx: &Ctx) -> CheckResult {
    secrets(ctx, Role::Sink)
}

/// Gives a wrong value for every secret setting and looks for it everywhere afterwards.
fn secrets(ctx: &Ctx, role: Role) -> CheckResult {
    const CANARY: &str = "c4n4ry-9f31e7";
    let (settings, config) = match role {
        Role::Source => (&ctx.caps().source_settings, ctx.sandbox.source_settings()),
        Role::Sink | Role::Errors | Role::Saved => {
            (&ctx.caps().sink_settings, ctx.sandbox.sink_settings())
        }
    };
    let secret: Vec<_> = settings.iter().filter(|s| s.secret).map(|s| s.name.clone()).collect();
    if secret.is_empty() {
        return Ok(Done::NotTested("no setting is marked secret".into()));
    }
    // Shaped like a URL, so that quoting only its password is also caught.
    let planted = format!("postgres://user:{CANARY}@127.0.0.1:1/db");
    let mut wrong = config.clone();
    for name in &secret {
        wrong[name] = json!(planted);
    }
    let real = secret.iter().filter_map(|n| config[n].as_str()).filter(|s| s.len() >= 8);
    let forbidden: Vec<String> = real.map(String::from).chain([CANARY.into()]).collect();

    let mut errors = vec![];
    for config in [wrong, config.clone()] {
        let conn = Conn::spawn(ctx)?;
        errors.extend(configure(|r| conn.call(r), role, config, vec![]).err());
        let requests = [
            Request::Check,
            match role {
                Role::Source => Request::Discover,
                Role::Sink | Role::Errors | Role::Saved => Request::LockTarget {
                    pipeline: "conformance".into(),
                    streams: vec![drive::stream_id("secret")],
                    run_id: "secret".into(),
                    at_most_once: true,
                },
            },
        ];
        errors.extend(requests.into_iter().filter_map(|r| conn.call(r).err()));
        // Let the process finish writing its log.
        let pid = conn.client.pid();
        let _ = conn.client.send(Request::Shutdown);
        let deadline = Instant::now() + PROMPT;
        while running(pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let log = std::fs::read(ctx.dir.join("stderr.log")).unwrap_or_default();
    let log = String::from_utf8_lossy(&log);
    for value in &forbidden {
        ensure!(!errors.iter().any(|e| e.message.contains(value)), "a secret is in an error");
        ensure!(!log.contains(value), "a secret was written to stderr");
    }
    Ok(Done::Checked)
}
