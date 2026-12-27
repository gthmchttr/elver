//! Sends requests: tries again when that may help, and fewer at a time when a store asks for that.

use crate::problem::{Problem, Seen, What};
use crate::runtime::{pause, wait};
use elver_sdk::protocol::storage::Address;
use elver_sdk::{Cancel, Error, ErrorClass};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// Requests to one store at a time.
const MOST: f64 = 64.0;

/// How long to go on trying.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Patience {
    pub first: Duration,
    pub longest: Duration,
    pub total: Duration,
    /// For a store that has not answered yet, as its address is probably wrong.
    pub unknown: Duration,
}

impl Default for Patience {
    fn default() -> Self {
        Self {
            first: Duration::from_millis(200),
            longest: Duration::from_secs(20),
            total: Duration::from_secs(180),
            unknown: Duration::from_secs(15),
        }
    }
}

struct Flow {
    allowed: f64,
    running: usize,
    /// When it was last told to slow down.
    slowed: Option<Instant>,
}

pub(crate) struct Sender {
    /// Without a key, for messages.
    pub store: Address,
    /// Where the credentials came from.
    pub login: String,
    pub patience: Patience,
    flow: Mutex<Flow>,
    room: Condvar,
    answered: AtomicBool,
}

impl Sender {
    pub fn new(store: Address, login: String, patience: Patience) -> Self {
        let flow = Flow { allowed: MOST / 2.0, running: 0, slowed: None };
        Self {
            store,
            login,
            patience,
            flow: flow.into(),
            room: Condvar::new(),
            answered: false.into(),
        }
    }

    /// Waits until another request may be sent. `false` if cancelled.
    fn enter(&self, cancel: &Cancel) -> bool {
        let mut flow = self.flow.lock().unwrap();
        while flow.running >= flow.allowed as usize {
            if cancel.is_set() {
                return false;
            }
            flow = self.room.wait_timeout(flow, Duration::from_millis(100)).unwrap().0;
        }
        flow.running += 1;
        !cancel.is_set() || {
            flow.running -= 1;
            false
        }
    }

    fn leave(&self, throttled: bool) {
        let mut flow = self.flow.lock().unwrap();
        flow.running -= 1;
        // All requests that were under way hear the same, which counts once.
        let again = flow.slowed.is_some_and(|t| t.elapsed() < Duration::from_secs(1));
        if throttled && !again {
            flow.allowed = (flow.allowed / 2.0).max(1.0);
            flow.slowed = Some(Instant::now());
        } else if !throttled {
            // One more after as many good answers as there are requests at a time.
            flow.allowed = (flow.allowed + 1.0 / flow.allowed).min(MOST);
        }
        self.room.notify_all();
    }

    pub fn send<T, F>(
        &self,
        what: What,
        cancel: &Cancel,
        request: impl Fn() -> F,
    ) -> Result<T, Problem>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, Seen>> + Send + 'static,
    {
        let start = Instant::now();
        let mut next = self.patience.first;
        // Whether any try may have done it.
        let mut maybe = false;
        let mut tries = 0;
        loop {
            if !self.enter(cancel) {
                return Err(Problem::cancelled(maybe));
            }
            let answer = wait(cancel, request());
            self.leave(matches!(&answer, Some(Err(seen)) if seen.throttled()));
            let Some(answer) = answer else {
                if cancel.is_set() {
                    return Err(Problem::cancelled(true));
                }
                let error = Error::fatal("a request to a store ended without a result");
                return Err(Problem::Failed { error, maybe: true });
            };
            let seen = match answer {
                Ok(value) => {
                    self.answered.store(true, Relaxed);
                    return Ok(value);
                }
                Err(seen) => seen,
            };
            if !seen.unreachable() && !seen.no_login() {
                self.answered.store(true, Relaxed);
            }
            maybe |= seen.maybe();
            tries += 1;
            let answered = self.answered.load(Relaxed);
            // A machine without an identity takes long to say so, and what cannot be understood seldom
            // gets better.
            let hopeless = tries >= 3 && (seen.unreadable() || (seen.no_login() && !answered));
            let patience = match answered {
                _ if hopeless => Duration::ZERO,
                true => self.patience.total,
                false => self.patience.unknown,
            };
            // Not all at the same moment.
            let wait = next.mul_f64(0.5 + random() / 2.0);
            if !seen.passes() || start.elapsed() + wait > patience {
                return Err(match seen.problem(&self.store, what, &self.login) {
                    Problem::Failed { mut error, .. } => {
                        if seen.no_login() && answered && seen.passes() {
                            // They could be had before.
                            error.class = ErrorClass::Transient;
                        }
                        Problem::Failed { error, maybe }
                    }
                    other => other,
                });
            }
            if !pause(cancel, wait) {
                return Err(Problem::cancelled(maybe));
            }
            next = (next * 2).min(self.patience.longest);
        }
    }

    #[cfg(test)]
    pub fn allowed(&self) -> f64 {
        self.flow.lock().unwrap().allowed
    }
}

/// From 0 to 1.
fn random() -> f64 {
    crate::commit::random() as f64 / u64::MAX as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;
    use std::sync::Arc;

    fn sender() -> Sender {
        let ms = Duration::from_millis;
        let patience = Patience { first: ms(1), longest: ms(4), total: ms(200), unknown: ms(50) };
        let store = Address::parse("s3://lake").unwrap();
        Sender::new(store, "a test".into(), patience)
    }

    fn broken() -> Seen {
        Seen::new(&object_store::Error::Generic { store: "S3", source: "hunter2".into() })
    }

    #[test]
    fn it_tries_again_and_then_gives_up() {
        let s = sender();
        let tries = Arc::new(AtomicU32::new(0));
        let attempt = |good_after: u32| {
            let tries = tries.clone();
            s.send(What::Write, &Cancel::default(), move || {
                let n = tries.fetch_add(1, Relaxed);
                async move {
                    if n >= good_after {
                        Ok(n)
                    } else {
                        Err(broken())
                    }
                }
            })
        };
        assert_eq!(attempt(2).unwrap(), 2);
        let Err(Problem::Failed { error, maybe: true }) = attempt(u32::MAX) else { panic!() };
        assert_eq!(error.class, ErrorClass::Fatal);
        assert!(!error.message.contains("hunter2") && error.message.contains("s3://lake"));
    }

    #[test]
    fn a_cancel_ends_it_wherever_it_is() {
        let s = sender();
        let cancel = Cancel::default();
        let slow = std::thread::scope(|scope| {
            let call = scope.spawn(|| s.send::<(), _>(What::Read, &cancel, std::future::pending));
            std::thread::sleep(Duration::from_millis(20));
            cancel.cancel();
            call.join().unwrap()
        });
        assert!(matches!(slow, Err(Problem::Failed { maybe: true, .. })));
        let late = s.send(What::Read, &cancel, || async { Ok(()) });
        assert!(matches!(late, Err(Problem::Failed { maybe: false, .. })));
    }

    #[test]
    fn a_future_that_panics_is_an_error() {
        let s = sender();
        let r = s.send::<(), _>(What::Read, &Cancel::default(), || async { panic!("a test") });
        assert!(
            matches!(r, Err(Problem::Failed { error, .. }) if error.class == ErrorClass::Fatal)
        );
    }

    #[test]
    fn fewer_at_a_time_when_throttled_and_slowly_more_again() {
        let s = sender();
        let cancel = Cancel::default();
        let before = s.allowed();
        for _ in 0..3 {
            assert!(s.enter(&cancel));
        }
        (0..3).for_each(|_| s.leave(true));
        assert_eq!(s.allowed(), before / 2.0, "they count once");
        for _ in 0..40 {
            assert!(s.enter(&cancel));
            s.leave(false);
        }
        let now = s.allowed();
        assert!(now > before / 2.0 + 1.0 && now < before, "{now}");

        // No more than allowed are ever under way.
        s.flow.lock().unwrap().allowed = 1.0;
        assert!(s.enter(&cancel));
        assert!(!crate::runtime::within(Duration::from_millis(20), |c| s.enter(c)));
        s.leave(false);
        assert!(s.enter(&cancel));
    }
}
