//! Proof that the suite works: the ledger passes it, and every broken variant of it fails.

use elver_protocol::{Error, Result};
use elver_testkit::conformance::{self, Change, Harness, Options, Report, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;

struct Ledger {
    fault: Option<&'static str>,
    /// Keeps no receipts.
    forgets: bool,
}

impl Harness for Ledger {
    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_elver-connector-ledger"));
        if self.forgets {
            command.env("LEDGER_FORGETS", "1");
        }
        command
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Files { dir: dir.into(), fault: self.fault }))
    }
}

/// Reads and writes the ledger's files directly, as a database's own client would.
struct Files {
    dir: PathBuf,
    fault: Option<&'static str>,
}

fn key_of(table: &Value, row: &Value) -> Vec<Value> {
    let fields = table["schema"]["fields"].as_array().unwrap();
    let keys = table["key"].as_array().unwrap().iter();
    keys.map(|k| row[fields.iter().position(|f| f["name"] == *k).unwrap()].clone()).collect()
}

impl Files {
    fn read(&self, file: &str) -> Result<Value> {
        match std::fs::read(self.dir.join(file)) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| Error::fatal(e.to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Value::Null),
            Err(e) => Err(e.into()),
        }
    }
    fn change_log(&self, change: impl FnOnce(&mut Value)) -> Result<()> {
        let mut log = self.read("log.json")?;
        if log.is_null() {
            log = json!({"first": 0, "tables": {}, "base": {}, "events": []});
        }
        change(&mut log);
        let tmp = self.dir.join("log.new");
        std::fs::write(&tmp, log.to_string())?;
        Ok(std::fs::rename(tmp, self.dir.join("log.json"))?)
    }
    fn push(&self, table: &TableDef, row: &Row, deleted: bool, corrupt: bool) -> Result<()> {
        let event =
            json!({"stream": table.name, "row": row, "deleted": deleted, "corrupt": corrupt});
        self.change_log(|log| log["events"].as_array_mut().unwrap().push(event))
    }
}

impl Sandbox for Files {
    fn source_settings(&self) -> Value {
        json!({"dir": self.dir, "password": "right", "fault": self.fault})
    }
    fn sink_settings(&self) -> Value {
        self.source_settings()
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        self.change_log(|log| {
            log["tables"][&table.name] = json!({"schema": table.schema, "key": table.key});
            log["base"][&table.name] = rows.iter().map(|r| json!({"row": r})).collect();
        })
    }
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        for change in changes {
            match change {
                Change::Insert(row) | Change::Update(row) => self.push(table, row, false, false)?,
                Change::Delete(row) => self.push(table, row, true, false)?,
                Change::Rekey { from, to } => {
                    self.push(table, from, true, false)?;
                    self.push(table, to, false, false)?;
                }
            }
        }
        Ok(())
    }
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let db = self.read("db.json")?;
        let target = &db["tables"][&table.name];
        if target.is_null() {
            return Ok(None);
        }
        let mut names: Vec<&str> = target["schema"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        if target["history"] == true {
            names.extend(["_elver_deleted", "_elver_seq"]);
        }
        let wanted = &table.schema.fields;
        let at: Vec<_> =
            wanted.iter().filter_map(|f| names.iter().position(|n| *n == f.name)).collect();
        if at.len() != wanted.len() || at.len() != names.len() {
            return Err(Error::fatal(format!("the target has columns {names:?}")));
        }
        let rows: Vec<Row> = serde_json::from_value(target["rows"].clone())
            .map_err(|e| Error::fatal(e.to_string()))?;
        Ok(Some(rows.iter().map(|r| at.iter().map(|&i| r[i].clone()).collect()).collect()))
    }
    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        let row = vec![Cell::Int(-1), Cell::text("torn")];
        self.push(table, &row, false, true).map(|()| Staged::Done)
    }
    fn lose_position(&self, _: &TableDef) -> Result<Staged> {
        self.change_log(|log| {
            let events = std::mem::replace(&mut log["events"], json!([]));
            for event in events.as_array().unwrap() {
                let name = event["stream"].as_str().unwrap().to_string();
                let table = log["tables"][&name].clone();
                let base = log["base"][&name].as_array().cloned().unwrap_or_default();
                let key = key_of(&table, &event["row"]);
                let mut base: Vec<_> =
                    base.into_iter().filter(|r| key_of(&table, &r["row"]) != key).collect();
                if event["deleted"] != true {
                    base.push(json!({"row": event["row"]}));
                }
                log["base"][&name] = base.into();
            }
            let first = log["first"].as_u64().unwrap() + events.as_array().unwrap().len() as u64;
            log["first"] = first.into();
        })?;
        Ok(Staged::Done)
    }
}

fn judge(fault: Option<&'static str>) -> Report {
    conformance::run(&Ledger { fault, forgets: false }, &Options::default())
}

#[test]
fn the_ledger_conforms() {
    let report = judge(None);
    report.assert();
    let skipped = report.checks.iter().filter(|c| c.outcome != conformance::Outcome::Passed);
    let skipped: Vec<_> = skipped.map(|c| c.name).collect();
    let no_sql = ["only the rows that a filter leaves are read"];
    assert_eq!(skipped, no_sql, "everything else applies to the ledger:\n{report}");
}

#[test]
fn a_sink_without_receipts_conforms_if_it_says_so() {
    let options = Options { rounds: 2, ..Options::default() };
    conformance::run(&Ledger { fault: None, forgets: true }, &options).assert();
    let broken = Ledger { fault: Some("forgets_silently"), forgets: true };
    let by = "receipts and state come back with the lock";
    let report = conformance::run(&broken, &Options { only: vec![by.into()], ..options });
    assert_eq!(report.failures().len(), 1, "{report}");
}

/// The broken variant must be failed, and by the check that is there for its mistake.
fn caught(fault: &'static str, by: &str) {
    let report = judge(Some(fault));
    println!("{report}");
    let failed: Vec<_> = report.failures().iter().map(|c| c.name).collect();
    assert!(failed.contains(&by), "{fault} got past {by:?}; failed only {failed:?}");
}

#[test]
fn a_sink_losing_a_row_is_caught() {
    caught("lose_row", "every type and value");
}
#[test]
fn a_source_losing_a_row_is_caught() {
    caught("source_loses_row", "partitions are disjoint and complete");
}
#[test]
fn a_duplicated_partition_is_caught() {
    caught("duplicate_partition", "partitions are disjoint and complete");
}
#[test]
fn a_non_atomic_commit_is_caught() {
    caught("non_atomic", "sink killed at random moments");
}
#[test]
fn ignoring_the_sequence_is_caught() {
    caught("ignore_sequence", "changes apply by sequence");
}
#[test]
fn a_leaked_secret_is_caught() {
    caught("leak_secret", "secrets stay out of errors and logs");
}
#[test]
fn a_wrong_count_is_caught() {
    caught("wrong_count", "receipts and state come back with the lock");
}

/// Faults that would slow or disturb unrelated checks, so only the one that must catch them runs.
fn caught_by(fault: &'static str, by: &str) {
    let options = Options { only: vec![by.into()], ..Options::default() };
    let report = conformance::run(&Ledger { fault: Some(fault), forgets: false }, &options);
    println!("{report}");
    assert_eq!(report.failures().len(), 1, "{fault} got past {by:?}:\n{report}");
}

#[test]
fn half_stored_receipts_are_caught() {
    caught_by("partial_receipts", "several targets commit together");
}
#[test]
fn a_view_that_moves_is_caught() {
    caught_by("live_view", "one view from open to last read");
}
#[test]
fn erasing_other_columns_is_caught() {
    caught_by("wipe_columns", "merge leaves other columns alone");
}
#[test]
fn a_first_copy_that_is_no_feed_is_caught() {
    caught_by("plain_copy", "a feed is of one kind from its first read on");
}
#[test]
fn skipping_a_lost_position_is_caught() {
    caught_by("skip_lost", "a lost position is reported");
}
#[test]
fn a_lock_that_is_not_exclusive_is_caught() {
    caught_by("no_lock", "the lock is exclusive");
}
#[test]
fn receipts_of_other_pipelines_are_caught() {
    caught_by("any_pipeline", "receipts and state come back with the lock");
}
#[test]
fn ignoring_cancel_is_caught() {
    caught_by("ignore_cancel", "cancel stops a blocked read");
}
#[test]
fn writing_to_stdout_is_caught() {
    caught_by("chatty", "only protocol on stdout, exits with its runner");
}
#[cfg(target_os = "linux")]
#[test]
fn leaving_a_process_behind_is_caught() {
    caught_by("orphan", "discover lists tables");
}

/// The nightly run gives every test of a connector the same seed.
#[test]
fn suites_side_by_side_do_not_find_each_others_processes() {
    let suite = |rounds| {
        let only = vec!["source killed".to_string()];
        conformance::run(
            &Ledger { fault: None, forgets: false },
            &Options { rounds, seed: 7, only },
        )
    };
    std::thread::scope(|scope| {
        let long = scope.spawn(|| suite(130));
        std::thread::sleep(std::time::Duration::from_millis(200));
        suite(1).assert();
        assert!(!long.is_finished(), "the long suite ended too early to prove anything");
        long.join().unwrap().assert();
    });
}

#[test]
fn a_declared_limit_is_reported_with_its_reason() {
    struct Fake;
    impl Harness for Fake {
        fn command(&self) -> Command {
            Command::new(env!("CARGO_BIN_EXE_elver-connector-fake"))
        }
        fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
            Ok(Box::new(Files { dir: dir.into(), fault: None }))
        }
    }
    let options = Options { only: vec!["merge upserts".into()], ..Options::default() };
    let report = conformance::run(&Fake, &options);
    let limit = conformance::Outcome::Limit("only totals are kept".into());
    assert_eq!(report.checks[0].outcome, limit);
    assert!(report.to_string().contains("merge           limit: only totals are kept"), "{report}");
}
