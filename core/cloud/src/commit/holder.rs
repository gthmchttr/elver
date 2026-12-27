//! Who has a target.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Holder {
    /// Different for every time a target is locked.
    pub session: String,
    pub pipeline: String,
    pub run_id: String,
    /// Where process ids mean the same as they do here, until the next start of the machine.
    machine: Option<String>,
    process: u32,
    /// When the process began, as the system may use its id again.
    began: Option<String>,
}

fn machine() -> Option<String> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    // Containers on one machine count their processes separately.
    let space = std::fs::read_link("/proc/self/ns/pid").ok()?;
    Some(format!("{} {}", boot.trim(), space.display()))
}

fn began(process: u32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{process}/stat")).ok()?;
    // The name of the program is in brackets and may have spaces.
    let (_, rest) = stat.rsplit_once(')')?;
    let mut fields = rest.split_whitespace();
    // It has ended, and only its parent has not asked how yet.
    let ended = matches!(fields.next()?, "Z" | "X");
    fields.nth(18).filter(|_| !ended).map(str::to_owned)
}

impl Holder {
    pub fn new(session: &str, pipeline: &str, run_id: &str) -> Self {
        let process = std::process::id();
        Self {
            session: session.into(),
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            machine: machine(),
            process,
            began: began(process),
        }
    }

    /// It is another process of this machine that has not ended. If unsure, this says no.
    pub fn is_running(&self) -> bool {
        self.machine.is_some()
            && self.began.is_some()
            && self.machine == machine()
            && self.process != std::process::id()
            && self.began == began(self.process)
    }

    /// It was a process of this machine that has ended. If unsure, it is not gone.
    pub fn is_gone(&self) -> bool {
        self.machine.is_some()
            && self.began.is_some()
            && self.machine == machine()
            && self.began != began(self.process)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_that_ended_is_gone() {
        let me = Holder::new("s", "p", "r");
        assert!(!me.is_gone());
        if me.machine.is_none() {
            return;
        }
        let mut child = std::process::Command::new("sleep").arg("60").spawn().unwrap();
        let other = Holder { process: child.id(), began: began(child.id()), ..me.clone() };
        assert!(!other.is_gone() && other.is_running() && !me.is_running());
        child.kill().unwrap();
        while other.is_running() {
            std::thread::yield_now();
        }
        assert!(other.is_gone(), "its parent need not know");
        child.wait().unwrap();
        assert!(other.is_gone() && !other.is_running());
        assert!(
            Holder { began: Some("0".into()), ..me.clone() }.is_gone(),
            "its id is in use again"
        );
        let elsewhere = Some("elsewhere".to_owned());
        assert!(!Holder { machine: elsewhere, ..other }.is_gone(), "nobody can know");
        assert!(!Holder { began: None, ..me }.is_gone());
    }
}
