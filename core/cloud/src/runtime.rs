//! The library for stores is asynchronous and everything else here is not. This is the bridge.

use elver_sdk::Cancel;
use std::future::Future;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::OnceLock;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        // Two are enough to move bytes; the work on them is done by the lanes.
        let mut builder = Builder::new_multi_thread();
        builder.worker_threads(2).thread_name("cloud").enable_all();
        builder.build().expect("the system can start two threads")
    })
}

/// Whether anything in this process has used a real store.
pub fn started() -> bool {
    RUNTIME.get().is_some()
}

/// Waits for `future`. `None` if cancelled, and then it is dropped.
pub(crate) fn wait<T: Send + 'static>(
    cancel: &Cancel,
    future: impl Future<Output = T> + Send + 'static,
) -> Option<T> {
    let (tx, rx) = channel();
    let stop = tx.clone();
    let task = runtime().spawn(async move {
        let _ = tx.send(Some(future.await));
    });
    let _hook = cancel.on_cancel(move || drop(stop.send(None)));
    // If the future panics, only the hook is left, and it may never be called.
    let result = loop {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(result) => break result,
            Err(RecvTimeoutError::Timeout) if !task.is_finished() => {}
            Err(_) => break rx.try_recv().ok().flatten(),
        }
    };
    task.abort();
    result
}

/// Sleeps. `false` if cancelled before the end.
pub(crate) fn pause(cancel: &Cancel, time: Duration) -> bool {
    let (tx, rx) = channel();
    let _hook = cancel.on_cancel(move || _ = tx.send(()));
    rx.recv_timeout(time).is_err()
}

/// A `Cancel` for `f` that is set after this time.
pub(crate) fn within<T>(limit: Duration, f: impl FnOnce(&Cancel) -> T) -> T {
    let cancel = Cancel::default();
    let (done, waiting) = channel::<()>();
    std::thread::scope(|s| {
        let late = cancel.clone();
        s.spawn(move || {
            if waiting.recv_timeout(limit) == Err(RecvTimeoutError::Timeout) {
                late.cancel();
            }
        });
        let result = f(&cancel);
        drop(done);
        result
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn a_wait_ends_with_an_answer_a_cancel_or_a_panic() {
        let cancel = Cancel::default();
        assert_eq!(wait(&cancel, async { 1 }), Some(1));
        assert_eq!(wait::<()>(&cancel, async { panic!("a test") }), None);
        let never = std::future::pending::<()>();
        assert_eq!(within(Duration::from_millis(20), |c| wait(c, never)), None);
        assert!(started());
    }

    #[test]
    fn a_pause_hears_a_cancel() {
        let start = Instant::now();
        assert!(!within(Duration::from_millis(20), |c| pause(c, Duration::from_secs(60))));
        assert!(start.elapsed() < Duration::from_secs(30));
        assert!(pause(&Cancel::default(), Duration::from_millis(1)));
    }
}
