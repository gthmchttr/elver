//! Kills the whole runner at random moments, sometimes along with its database, and checks that
//! the destination still ends up right.

mod common;
use common::*;

/// Small and repeatable, which is all a test needs.
struct Random(u64);
impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

fn soak(write: &str, updates: bool) {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let program = programs().join("examples/run-pipeline");
    let start = || {
        let mut run = Command::new(&program);
        run.args([dir.to_str().unwrap(), "t", "at", write]).env_remove("CARGO");
        // A killed runner cannot remove its lane directory.
        run.env("TMPDIR", dir);
        run.stderr(std::process::Stdio::null()).spawn().unwrap()
    };
    let (mut random, mut all, mut clock) = (Random(7), Vec::<Row>::new(), 0);
    let finish = || {
        let (until, began) = (Instant::now() + Duration::from_secs(20), Instant::now());
        // The connectors of a killed run may need a moment to notice and let go of the target.
        while !start().wait().unwrap().success() {
            assert!(Instant::now() < until, "cannot finish");
        }
        began.elapsed()
    };
    let (mut killed, mut takes) = (0, Duration::from_millis(100));
    for round in 0..60 {
        for _ in 0..random.below(40) {
            clock += 1;
            if updates && !all.is_empty() && random.below(3) == 0 {
                let row = random.below(all.len() as u64) as usize;
                (all[row].1, all[row].2) = (Some(clock), format!("changed {clock}"));
            } else {
                all.push((all.len() as i64, Some(clock), format!("new {clock}")));
            }
        }
        set_source(dir, &all);
        if round % 6 == 5 {
            takes = finish();
            assert_eq!(target(dir), all, "round {round}");
            continue;
        }
        let mut run = start();
        std::thread::sleep(takes.mul_f64(random.below(100) as f64 / 100.0));
        killed += u32::from(run.try_wait().unwrap().is_none());
        let _ = run.kill();
        run.wait().unwrap();
        if random.below(3) == 0 {
            forget(dir);
        }
        // Whatever is there is right, though maybe not complete.
        let now = target(dir);
        if !updates {
            assert!(now.len() <= all.len() && now == all[..now.len()], "round {round}");
        }
    }
    finish();
    assert_eq!(target(dir), all);
    assert!(killed > 10, "only {killed} runs were killed");
}

#[test]
fn append_survives_random_kills() {
    soak("append", false);
}

#[test]
fn merge_survives_random_kills() {
    soak("merge", true);
}

/// Also those that hear nothing any more.
#[test]
fn no_connector_or_lane_directory_outlives_a_killed_runner() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let start = || {
        let mut run = Command::new(programs().join("examples/run-pipeline"));
        run.args([dir.to_str().unwrap(), "t", "at", "append"]).env("TMPDIR", dir);
        run.stderr(std::process::Stdio::null()).spawn().unwrap()
    };
    let lanes = || {
        let names = dir.read_dir().unwrap().flatten().map(|e| e.file_name());
        names.filter(|n| n.to_string_lossy().starts_with("elver-")).count()
    };
    // The lock is held for exactly as long as the sink process lives.
    let held = || {
        let lock = std::fs::File::open(dir.join("target.lock"));
        lock.is_ok_and(|lock| lock.try_lock().is_err())
    };
    // One that listens is gone in a moment. This load would take a second.
    set_source(dir, &rows(0..600));
    let mut run = start();
    wait_for(|| lanes() == 1 && held());
    run.kill().unwrap();
    run.wait().unwrap();
    let killed = Instant::now();
    wait_for(|| !held());
    assert!(killed.elapsed() < Duration::from_secs(2), "{:?}", killed.elapsed());

    let _ = std::fs::remove_file(dir.join("target.json"));
    set_source(dir, &rows(0..5));
    fault(dir, "commit_hang_before", 1);
    let mut run = start();
    wait_for(|| std::fs::read(dir.join("fault-commit_hang_before")).unwrap() == b"0");
    run.kill().unwrap();
    run.wait().unwrap();
    assert!(held() && lanes() == 1);
    let killed = Instant::now();
    wait_for(|| !held());
    assert!(killed.elapsed() < Duration::from_secs(8), "{:?}", killed.elapsed());

    assert!(start().wait().unwrap().success());
    assert_eq!((target(dir), lanes()), (rows(0..5), 0));
}
