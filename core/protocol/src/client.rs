//! The runner's side of the control channel: one [`Client`] per connector process.

use crate::*;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Reply = Result<Response>;

/// `Err` holds the reason once the connector is gone, so late callers fail instead of hanging.
type Pending = Arc<Mutex<Result<HashMap<u64, Sender<Reply>>, Error>>>;

pub struct Client {
    child: Arc<Mutex<Child>>,
    stdin: Mutex<(u64, ChildStdin)>,
    pending: Pending,
    pub info: ConnectorInfo,
}

/// A request that has been sent but not yet answered.
pub struct InFlight(Receiver<Reply>);

impl InFlight {
    pub fn wait(self) -> Reply {
        self.0.recv().unwrap_or_else(|_| Err(disconnected("connector exited")))
    }
    pub fn wait_timeout(&self, limit: Duration) -> Option<Reply> {
        use std::sync::mpsc::RecvTimeoutError::*;
        match self.0.recv_timeout(limit) {
            Ok(reply) => Some(reply),
            Err(Timeout) => None,
            Err(Disconnected) => Some(Err(disconnected("connector exited"))),
        }
    }
}

fn disconnected(message: impl Into<String>) -> Error {
    Error::new(ErrorClass::Disconnected, message)
}

impl Client {
    /// Starts a connector and agrees on a protocol version.
    pub fn spawn(command: Command, hello_timeout: Duration) -> Result<Self> {
        let mut client = Self::start(command)?;
        client.greet(|hello| hello.wait_timeout(hello_timeout))?;
        Ok(client)
    }

    /// Only starts the program. Nothing but [`Client::greet`] makes sense next.
    pub fn start(mut command: Command) -> Result<Self> {
        let program = command.get_program().to_string_lossy().into_owned();
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| Error::config(format!("cannot start {program}: {e}")))?;
        let stdin = child.stdin.take().expect("piped");
        let stdout = child.stdout.take().expect("piped");
        let pending: Pending = Arc::new(Mutex::new(Ok(HashMap::new())));
        let for_reader = pending.clone();
        std::thread::spawn(move || {
            let why = read_replies(BufReader::new(stdout), &for_reader);
            let waiting = std::mem::replace(&mut *for_reader.lock().unwrap(), Err(why.clone()));
            for caller in waiting.into_iter().flat_map(HashMap::into_values) {
                let _ = caller.send(Err(why.clone()));
            }
        });

        Ok(Self {
            child: Arc::new(Mutex::new(child)),
            stdin: Mutex::new((0, stdin)),
            pending,
            info: ConnectorInfo {
                name: program,
                version: String::new(),
                protocol: PROTOCOL,
                capabilities: Capabilities::default(),
            },
        })
    }

    /// Agrees on a protocol version. `wait` returns `None` if it takes too long.
    pub fn greet(&mut self, wait: impl FnOnce(InFlight) -> Option<Result<Response>>) -> Result<()> {
        let program = self.info.name.clone();
        let hello = self.send(Request::Hello { protocol: PROTOCOL })?;
        match wait(hello) {
            Some(Ok(Response::Hello(info))) => self.info = info,
            Some(Ok(_)) => return Err(Error::fatal(format!("{program}: unexpected hello reply"))),
            Some(Err(e)) => return Err(e.context(&program)),
            None => return Err(Error::fatal(format!("{program} did not answer hello"))),
        }
        if PROTOCOL.negotiate(self.info.protocol).is_none() {
            return Err(Error::config(format!("{program} speaks an incompatible protocol")));
        }
        Ok(())
    }

    pub fn send(&self, request: Request) -> Result<InFlight> {
        let mut stdin = self.stdin.lock().unwrap();
        stdin.0 += 1;
        let id = stdin.0;
        let (tx, rx) = channel();
        match &mut *self.pending.lock().unwrap() {
            Ok(map) => map.insert(id, tx),
            Err(why) => return Err(why.clone()),
        };
        let mut line = serde_json::to_vec(&RequestEnvelope { id, request })
            .map_err(|e| Error::fatal(e.to_string()))?;
        line.push(b'\n');
        stdin.1.write_all(&line).map_err(|e| disconnected(format!("connector exited: {e}")))?;
        Ok(InFlight(rx))
    }

    pub fn call(&self, request: Request) -> Reply {
        self.send(request)?.wait()
    }

    pub fn pid(&self) -> u32 {
        self.child.lock().unwrap().id()
    }

    /// For whoever must be able to kill it while the client is in use elsewhere.
    pub fn process(&self) -> Arc<Mutex<Child>> {
        self.child.clone()
    }

    pub fn kill(&self) {
        let _ = self.child.lock().unwrap().kill();
    }

    /// Asks the connector to exit, then kills it if it has not done so in time.
    pub fn shutdown(self, limit: Duration) {
        let _ = self.send(Request::Shutdown);
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if matches!(self.child.lock().unwrap().try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let mut child = self.child.lock().unwrap();
        let _ = child.kill();
        let _ = child.wait();
    }
}

fn read_replies(out: impl BufRead, pending: &Pending) -> Error {
    for line in out.lines() {
        let line = match line {
            Ok(line) => line,
            Err(e) => return disconnected(format!("lost connector: {e}")),
        };
        let Ok(reply) = serde_json::from_str::<ResponseEnvelope>(&line) else {
            let start: String = line.chars().take(80).collect();
            return disconnected(format!("connector wrote non-protocol output to stdout: {start}"));
        };
        let waiting = match &mut *pending.lock().unwrap() {
            Ok(map) => map.remove(&reply.id),
            Err(_) => None,
        };
        if let Some(tx) = waiting {
            let _ = tx.send(reply.result);
        }
    }
    disconnected("connector exited")
}
