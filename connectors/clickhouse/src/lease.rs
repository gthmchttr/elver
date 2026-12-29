//! The lock on a target. ClickHouse has none, so it is a lease: whoever holds it writes a row to
//! `_elver_locks` every second, and is dead five seconds after the last one.
//!
//! **Taking it** is one insert and then one query: write that you are alive, then look for others
//! who are. Of two that do this at the same time, at least one sees the other and withdraws, so
//! never both have it. A holder does the same once more right before it publishes, which finds out
//! whether it was silent for so long that another took over.
//!
//! **Taking it over.** The server goes on with a query whose client is dead. So whoever takes the
//! lease stops the queries of former holders, which it knows by their ids, and waits for their end.

use crate::client::{literal, sql, Client};
use crate::settings::Settings;
use elver_sdk::protocol::{Error, ErrorClass, Result};
use elver_sdk::sql::{hash, random, Table};
use elver_sdk::Cancel;
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const LOCKS: &str = "_elver_locks";
const BEAT: Duration = Duration::from_secs(1);
/// Seconds that a holder may be silent.
const LEASE: u64 = 5;

pub struct Lease {
    target: Target,
    client: Client,
    /// Dropped to stop the heartbeat.
    beating: Option<(Sender<()>, JoinHandle<()>)>,
}

#[derive(Clone)]
struct Target {
    locks: Table,
    label: String,
    token: String,
}

impl Target {
    fn beat(&self, client: &mut Client, cancel: &Cancel, alive: bool) -> Result<()> {
        let statement = format!(
            "INSERT INTO {} (target, token, at, alive) SELECT {}, {}, now64(6), {alive}",
            sql(&self.locks),
            literal(&self.label),
            literal(&self.token)
        );
        client.execute(cancel, &statement)
    }

    fn others(&self, client: &mut Client, cancel: &Cancel) -> Result<bool> {
        let statement = format!(
            "SELECT count() FROM (SELECT token FROM {} WHERE target = {} AND token != {} \
             GROUP BY token HAVING argMax(alive, (at, NOT alive)) \
             AND max(at) > now64(6) - INTERVAL {LEASE} SECOND)",
            sql(&self.locks),
            literal(&self.label),
            literal(&self.token)
        );
        Ok(client.count(cancel, &statement)? > 0)
    }

    /// False if another holds it.
    fn claim(&self, client: &mut Client, cancel: &Cancel) -> Result<bool> {
        self.beat(client, cancel, true)?;
        Ok(!self.others(client, cancel)?)
    }
}

impl Lease {
    /// Waits for whoever has it. Returns a client too, whose queries end with the lease.
    pub fn take(
        settings: &Settings,
        table: &Table,
        timeout: Duration,
        cancel: &Cancel,
    ) -> Result<(Self, Client)> {
        let locks = table.sibling(LOCKS);
        let mut client = Client::new(settings.clone());
        let statement = format!(
            "CREATE TABLE IF NOT EXISTS {} (target String, token String, \
             at DateTime64(6, 'UTC'), alive Bool) ENGINE = MergeTree ORDER BY (target, token) \
             TTL toDateTime(at) + INTERVAL 1 HOUR",
            sql(&locks)
        );
        client.execute(cancel, &statement)?;
        let token = format!("{:016x}", random());
        let label = table.label();
        let queries = format!("elver-{:016x}-", hash(&label));
        let mine = format!("{queries}{token}-");
        let target = Target { locks, label, token };

        let deadline = Instant::now() + timeout;
        // Ends the heartbeat and says so if anything below fails.
        let mut lease = Self { target, client, beating: None };
        let locked = |what: &str| {
            let why = format!("{} is locked by another run{what}", table.label());
            Error::new(ErrorClass::Transient, why)
        };
        loop {
            let Self { target, client, .. } = &mut lease;
            if !target.others(client, cancel)? {
                if target.claim(client, cancel)? {
                    break;
                }
                target.beat(client, cancel, false)?;
            }
            if Instant::now() >= deadline {
                return Err(locked(""));
            }
            // Not the same for two that met.
            pause(100 + random() % 200, cancel)?;
        }
        lease.start(settings);
        let which = format!(
            "startsWith(query_id, {}) AND NOT startsWith(query_id, {})",
            literal(&queries),
            literal(&mine)
        );
        let running = format!("SELECT count() FROM system.processes WHERE {which}");
        while lease.client.count(cancel, &running)? > 0 {
            if Instant::now() >= deadline {
                return Err(locked(", whose last query does not end"));
            }
            lease.client.execute(cancel, &format!("KILL QUERY WHERE {which} ASYNC FORMAT Null"))?;
            pause(100, cancel)?;
        }
        Ok((lease, Client::tagged(settings.clone(), mine)))
    }

    fn start(&mut self, settings: &Settings) {
        let target = self.target.clone();
        // So that a dead connection is noticed while there is still time for another.
        let mut client = Client::new(Settings { patience: Some(BEAT * 2), ..settings.clone() });
        let (stop, stopped) = channel::<()>();
        let beat = move || {
            while stopped.recv_timeout(BEAT) == Err(RecvTimeoutError::Timeout) {
                // One that fails is made up for by the next, and `check` notices the rest.
                let _ = target.beat(&mut client, &Cancel::default(), true);
            }
        };
        self.beating = Some((stop, std::thread::spawn(beat)));
    }

    /// Fails if another has it by now.
    pub fn check(&mut self) -> Result<()> {
        if self.target.claim(&mut self.client, &Cancel::default())? {
            return Ok(());
        }
        let why = format!("the lock on {} was lost to another run", self.target.label);
        Err(Error::new(ErrorClass::Transient, why))
    }
}

fn pause(millis: u64, cancel: &Cancel) -> Result<()> {
    std::thread::sleep(Duration::from_millis(millis));
    cancel.check()
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some((stop, thread)) = self.beating.take() {
            drop(stop);
            let _ = thread.join();
            let _ = self.target.beat(&mut self.client, &Cancel::default(), false);
        }
    }
}
