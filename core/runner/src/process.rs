//! Connector processes, and waiting for them without ever getting stuck.

use crate::stdio::{Stdio, StdioUse};
use crate::Runner;
use elver_config::{Names, Pipeline};
use elver_protocol::client::{Client, InFlight};
use elver_protocol::*;
use rustix::process::{kill_process_group, Pid, Signal};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError, Weak};
use std::time::{Duration, Instant};

/// How often a wait looks whether it should stop.
pub(crate) const POLL: Duration = Duration::from_millis(20);
const HELLO: Duration = Duration::from_secs(20);
/// How long connectors get to clean up before they are killed.
const GRACE: Duration = Duration::from_millis(700);

/// Stops a run from another thread. Clones share the same signal.
#[derive(Debug, Clone, Default)]
pub struct Cancel(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    cancelled: AtomicBool,
    started: Mutex<Started>,
}

/// Every connector process that listens to this signal.
#[derive(Debug, Default)]
struct Started {
    /// No others may start.
    closed: bool,
    processes: Vec<Weak<Mutex<Child>>>,
}

impl Cancel {
    /// Asks to stop in good order.
    pub fn cancel(&self) {
        self.0.cancelled.store(true, SeqCst);
    }
    pub fn is_set(&self) -> bool {
        self.0.cancelled.load(SeqCst)
    }

    /// Kills all connectors now and lets no others start. For a program that is about to exit
    /// without waiting for the run to end, which would leave behind any that are stuck.
    pub fn kill(&self) {
        self.cancel();
        let Some(mut started) = soon(&self.0.started) else { return };
        started.closed = true;
        for process in started.processes.drain(..).filter_map(|p| p.upgrade()) {
            if let Some(mut child) = soon(&process) {
                kill(&mut child);
            }
        }
    }

    fn start(&self, mut command: Command) -> Result<Client> {
        // Ctrl-C in a terminal reaches a whole group. Connectors must not die of it, perhaps in the
        // middle of a commit, before the runner has cancelled in good order.
        command.process_group(0);
        // Held while starting, so none can slip by `kill`.
        let mut started = self.0.started.lock().unwrap_or_else(PoisonError::into_inner);
        if started.closed {
            return Err(Error::cancelled());
        }
        let client = Client::start(command)?;
        started.processes.retain(|p| p.strong_count() > 0);
        started.processes.push(Arc::downgrade(&client.process()));
        Ok(client)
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

/// Whoever quits at once must not wait for a lock that another thread is stuck with.
fn soon<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    let until = Instant::now() + Duration::from_millis(500);
    loop {
        match mutex.try_lock() {
            Ok(guard) => return Some(guard),
            Err(TryLockError::Poisoned(e)) => return Some(e.into_inner()),
            Err(TryLockError::WouldBlock) if Instant::now() >= until => return None,
            Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(1)),
        }
    }
}

/// With everything it started itself, as it leads a group of its own.
fn kill(child: &mut Child) {
    // The number of one that has ended may already belong to another program.
    if matches!(child.try_wait(), Ok(None)) {
        let _ = kill_process_group(Pid::from_child(child), Signal::KILL);
    }
}

/// How long a wait may take.
#[derive(Clone)]
pub enum Patience {
    UntilCancelled(Cancel),
    /// For finding out how a commit ended, which matters even after a cancel.
    AfterCancel(Cancel, Duration),
}

impl Patience {
    fn cancel(&self) -> &Cancel {
        match self {
            Self::UntilCancelled(cancel) | Self::AfterCancel(cancel, _) => cancel,
        }
    }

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

/// One running connector. Dropping it kills the process.
pub struct Connector {
    /// As shown in messages: `source postgres`.
    pub name: String,
    client: Client,
}

impl Connector {
    /// Starts a connector without telling it what to be. `cancel` is what can kill it.
    pub fn start(
        name: String,
        mut command: Command,
        cancel: &Cancel,
        patience: &Patience,
    ) -> Result<Self> {
        // No user's stream unless start_role passes one on purpose.
        Stdio::clear(&mut command);
        Self::start_prepared(name, command, cancel, patience)
    }

    fn start_prepared(
        name: String,
        command: Command,
        cancel: &Cancel,
        patience: &Patience,
    ) -> Result<Self> {
        let client = cancel.start(command).map_err(|e| e.context(&name))?;
        let mut connector = Self { name, client };
        let (began, mut gave_up) = (Instant::now(), Ok(()));
        let greeted = connector.client.greet(|hello| {
            let late = || (began.elapsed() > HELLO).then_some(None);
            let reply = patience.wait(|t| hello.wait_timeout(t).map(Some).or_else(late));
            reply.unwrap_or_else(|e| {
                gave_up = Err(e);
                None
            })
        });
        gave_up?;
        greeted.map_err(|e| connector.blame(e))?;
        Ok(connector)
    }

    /// Starts a connector in a role, giving it the user's stdin or stdout if it
    /// declares that it needs one. What it declares is only known after the hello, and
    /// a descriptor must be there at spawn, so such a connector is started once to ask
    /// and again with the descriptor. The first process is told nothing and must not
    /// touch the user's streams: it never receives them.
    pub fn start_role(
        name: String,
        role: Role,
        mode: StdioUse,
        stdio: &Stdio,
        settings: Option<&serde_json::Value>,
        cancel: &Cancel,
        patience: &Patience,
        mut find: impl FnMut() -> Result<Command>,
    ) -> Result<Self> {
        let first =
            Self::start(name.clone(), find().map_err(|e| e.context(&name))?, cancel, patience)?;
        if !Stdio::needed(first.capabilities(), role) {
            return Ok(first);
        }
        let caps = first.capabilities().clone();
        first.close();
        let mut command = find().map_err(|e| e.context(&name))?;
        let guard = stdio
            .prepare(&mut command, &caps, role, mode, settings, cancel)
            .map_err(|e| e.context(&name))?;
        let started = Self::start_prepared(name.clone(), command, cancel, patience);
        drop(guard);
        let started = started?;
        if !Stdio::needed(started.capabilities(), role) {
            let why = "declared a need for the user's stream, then did not";
            return Err(started.blame(Error::fatal(why)));
        }
        Ok(started)
    }

    /// Starts the one a pipeline has in this role.
    pub(crate) fn of(
        runner: &Runner,
        role: Role,
        pipeline: &Pipeline,
        patience: &Patience,
    ) -> Result<Self> {
        let endpoint = pipeline.end(role);
        let side = if role == Role::Source { "source" } else { "sink" };
        let name = format!("{side} {}", endpoint.connector);
        let connector = &endpoint.connector;
        Self::start_role(
            name,
            role,
            StdioUse::Data,
            &runner.stdio,
            Some(&endpoint.settings),
            patience.cancel(),
            patience,
            || (runner.find)(connector),
        )
    }

    pub(crate) fn configured(
        runner: &Runner,
        role: Role,
        pipeline: &Pipeline,
        names: &Names,
        patience: &Patience,
    ) -> Result<Self> {
        let connector = Self::of(runner, role, pipeline, patience)?;
        connector.configure(role, pipeline, names, patience)?;
        Ok(connector)
    }

    pub(crate) fn configure(
        &self,
        role: Role,
        pipeline: &Pipeline,
        names: &Names,
        patience: &Patience,
    ) -> Result<()> {
        if let Some(storage) = pipeline.storage_for(self.capabilities()) {
            self.call(storage, patience)?;
        }
        self.call(pipeline.configure(role, names), patience).map(drop)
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

    /// If the other end of the pipeline failed because this process is in its way, says so. Only a
    /// connector whose system names the process that holds a lock can tell.
    pub fn in_the_way(&self, e: Error) -> Error {
        let holder = format!("(PID {})", self.client.pid());
        if e.class == ErrorClass::Transient && e.message.contains(&holder) {
            one_database(&self.client.info.name)
        } else {
            e
        }
    }

    /// Lets it finish on its own, as nothing is going on.
    pub fn close(self) {
        let _ = self.client.send(Request::Shutdown);
        let (process, until) = (self.client.process(), Instant::now() + GRACE);
        let running = || {
            let mut child = process.lock().unwrap_or_else(PoisonError::into_inner);
            matches!(child.try_wait(), Ok(None))
        };
        while running() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Connector {
    fn drop(&mut self) {
        // The client then takes the dead process away.
        kill(&mut self.client.process().lock().unwrap_or_else(PoisonError::into_inner));
    }
}

/// Said instead of "another process has it open", which is true but no help.
fn one_database(connector: &str) -> Error {
    Error::config(format!(
        "source and destination are the same {connector} database, which only one process can have \
         open at a time. Name another database in `from` or `to`"
    ))
}

pub(crate) struct Pair {
    pub source: Connector,
    pub sink: Connector,
}

impl Pair {
    /// See [`Connector::in_the_way`].
    pub fn explain(&self, e: Error) -> Error {
        self.sink.in_the_way(self.source.in_the_way(e))
    }

    /// Lets both finish on their own, as nothing is going on.
    pub fn close(self) {
        self.source.close();
        self.sink.close();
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
        // Dropping a connector kills its process.
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_starts_after_a_kill() {
        let cancel = Cancel::default();
        let client = cancel.start(Command::new("cat")).unwrap();
        cancel.kill();
        assert!(!client.process().lock().unwrap().wait().unwrap().success());
        let e = cancel.start(Command::new("cat")).err().unwrap();
        assert_eq!(e.class, ErrorClass::Cancelled);
    }
}
