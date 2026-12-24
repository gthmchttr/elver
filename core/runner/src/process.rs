//! Connector processes, and waiting for them without ever getting stuck.

use crate::Runner;
use elver_config::Endpoint;
use elver_protocol::client::{Client, InFlight};
use elver_protocol::*;
use std::os::unix::process::CommandExt;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How often a wait looks whether it should stop.
pub(crate) const POLL: Duration = Duration::from_millis(20);
const HELLO: Duration = Duration::from_secs(20);
/// How long connectors get to clean up before they are killed.
const GRACE: Duration = Duration::from_millis(700);

/// Stops a run from another thread. Clones share the same signal.
#[derive(Debug, Clone, Default)]
pub struct Cancel(Arc<AtomicBool>);

impl Cancel {
    pub fn cancel(&self) {
        self.0.store(true, SeqCst);
    }
    pub fn is_set(&self) -> bool {
        self.0.load(SeqCst)
    }
    pub(crate) fn check(&self) -> Result<()> {
        if self.is_set() {
            return Err(Error::cancelled());
        }
        Ok(())
    }
    /// `Err` if cancelled meanwhile.
    pub(crate) fn sleep(&self, time: Duration) -> Result<()> {
        let until = Instant::now() + time;
        while Instant::now() < until {
            self.check()?;
            std::thread::sleep(POLL.min(time));
        }
        self.check()
    }
}

/// How long a wait may take.
#[derive(Clone)]
pub(crate) enum Patience {
    UntilCancelled(Cancel),
    /// For finding out how a commit ended, which matters even after a cancel.
    AfterCancel(Cancel, Duration),
}

impl Patience {
    /// Waits for `poll` to return something, giving up with `Cancelled`.
    pub fn wait<T>(&self, mut poll: impl FnMut(Duration) -> Option<T>) -> Result<T> {
        let mut give_up: Option<Instant> = None;
        loop {
            if let Some(got) = poll(POLL) {
                return Ok(got);
            }
            let (cancel, extra) = match self {
                Self::UntilCancelled(c) => (c, Duration::ZERO),
                Self::AfterCancel(c, extra) => (c, *extra),
            };
            if cancel.is_set() {
                let until = *give_up.get_or_insert_with(|| Instant::now() + extra);
                if Instant::now() >= until {
                    return Err(Error::cancelled());
                }
            }
        }
    }
}

pub(crate) struct Connector {
    /// As shown in messages: `source postgres`.
    pub name: String,
    client: Client,
}

impl Connector {
    pub fn start(
        runner: &Runner,
        role: Role,
        endpoint: &Endpoint,
        patience: &Patience,
    ) -> Result<Self> {
        let side = if role == Role::Source { "source" } else { "sink" };
        let name = format!("{side} {}", endpoint.connector);
        let mut command = (runner.find)(&endpoint.connector).map_err(|e| e.context(&name))?;
        // Ctrl-C in a terminal reaches a whole group. Connectors must not die of it, perhaps in the
        // middle of a commit, before the runner has cancelled in good order.
        command.process_group(0);
        // Starting cannot be interrupted, so it happens on the side. Should it be abandoned, the
        // thread still stops the process.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || drop(tx.send(Client::spawn(command, HELLO))));
        let client = patience.wait(|t| rx.recv_timeout(t).ok())?.map_err(|e| e.context(&name))?;
        let connector = Self { name, client };
        let config = endpoint.settings.clone();
        connector.call(Request::Configure { role, config }, patience)?;
        Ok(connector)
    }

    pub fn info(&self) -> &ConnectorInfo {
        &self.client.info
    }
    pub fn capabilities(&self) -> &Capabilities {
        &self.client.info.capabilities
    }
    pub fn send(&self, request: Request) -> Result<InFlight> {
        self.client.send(request).map_err(|e| self.blame(e))
    }
    pub fn call(&self, request: Request, patience: &Patience) -> Result<Response> {
        let reply = self.send(request)?;
        patience.wait(|t| reply.wait_timeout(t))?.map_err(|e| self.blame(e))
    }
    /// Says which connector an error came from.
    pub fn blame(&self, e: Error) -> Error {
        e.context(&self.name)
    }
    pub fn unexpected<T>(&self, reply: &Response) -> Result<T> {
        let kind = serde_json::to_value(reply).ok().and_then(|v| Some(v["kind"].as_str()?.into()));
        let kind: String = kind.unwrap_or_default();
        Err(self.blame(Error::fatal(format!("answered with {kind:?}, which was not asked for"))))
    }
}

pub(crate) struct Pair {
    pub source: Connector,
    pub sink: Connector,
}

impl Pair {
    /// Lets both finish on their own, as nothing is going on.
    pub fn close(self) {
        for c in [self.source, self.sink] {
            c.client.shutdown(GRACE);
        }
    }

    /// Stops everything they are doing. Whatever does not listen is killed.
    pub fn stop(self) {
        let both = [&self.source, &self.sink];
        both.iter().for_each(|c| drop(c.client.send(Request::Cancel)));
        let waiting: Vec<_> =
            both.iter().filter_map(|c| c.client.send(Request::Abort).ok()).collect();
        let until = Instant::now() + GRACE;
        for reply in waiting {
            reply.wait_timeout(until.saturating_duration_since(Instant::now()));
        }
        // Dropping a client kills its process.
    }
}
