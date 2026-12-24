use crate::{Error, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

type Hook = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct State {
    set: bool,
    next: u64,
    hooks: HashMap<u64, Hook>,
}

/// Cooperative cancellation, with hooks for calls that cannot poll it.
#[derive(Clone, Default)]
pub struct Cancel(Arc<Mutex<State>>);

/// Unregisters its hook when dropped.
pub struct HookGuard(Cancel, u64);

impl Cancel {
    pub fn is_set(&self) -> bool {
        self.0.lock().unwrap().set
    }

    pub fn check(&self) -> Result<()> {
        if self.is_set() {
            Err(Error::cancelled())
        } else {
            Ok(())
        }
    }

    pub fn cancel(&self) {
        let hooks: Vec<Hook> = {
            let mut s = self.0.lock().unwrap();
            s.set = true;
            s.hooks.values().cloned().collect()
        };
        // Outside the lock, so a hook may use this Cancel.
        hooks.iter().for_each(|h| h());
    }

    /// Runs `hook` on cancellation, or right now if that already happened. Every blocking native
    /// call (a query, a socket read) needs one that interrupts it. Hooks may run more than once.
    #[must_use = "the hook is removed when the guard is dropped"]
    pub fn on_cancel(&self, hook: impl Fn() + Send + Sync + 'static) -> HookGuard {
        let hook: Hook = Arc::new(hook);
        let (id, already_set) = {
            let mut s = self.0.lock().unwrap();
            s.next += 1;
            let id = s.next;
            s.hooks.insert(id, hook.clone());
            (id, s.set)
        };
        if already_set {
            hook();
        }
        HookGuard(self.clone(), id)
    }
}

impl Drop for HookGuard {
    fn drop(&mut self) {
        self.0 .0.lock().unwrap().hooks.remove(&self.1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

    #[test]
    fn hooks_fire_when_registered_before_or_after_but_not_once_dropped() {
        let (cancel, hits) = (Cancel::default(), Arc::new(AtomicU32::new(0)));
        let hook = |n: u32| {
            let hits = hits.clone();
            move || {
                hits.fetch_add(n, SeqCst);
            }
        };
        let _before = cancel.on_cancel(hook(1));
        drop(cancel.on_cancel(hook(10)));
        assert!(cancel.check().is_ok());
        cancel.cancel();
        let _after = cancel.on_cancel(hook(100));
        assert_eq!(hits.load(SeqCst), 101);
        assert_eq!(cancel.check().unwrap_err().class, crate::ErrorClass::Cancelled);
    }
}
