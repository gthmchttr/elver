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
        run.stderr(std::process::Stdio::null()).spawn().unwrap()
    };
    let (mut random, mut all, mut clock) = (Random(7), Vec::<Row>::new(), 0);
    let (mut killed, mut finished) = (0, 0);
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
        let mut run = start();
        std::thread::sleep(Duration::from_millis(random.below(120)));
        match run.try_wait().unwrap() {
            Some(_) => finished += 1,
            None => killed += 1,
        }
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
    let until = Instant::now() + Duration::from_secs(20);
    while !start().wait().unwrap().success() {
        assert!(Instant::now() < until, "cannot finish");
    }
    assert_eq!(target(dir), all);
    assert!(killed > 5 && finished > 0, "{killed} killed, {finished} finished: tune the timing");
}

#[test]
fn append_survives_random_kills() {
    soak("append", false);
}

#[test]
fn merge_survives_random_kills() {
    soak("merge", true);
}
