//! The setting `run` with a format that is read from its end.

mod common;

use common::encode;
use elver_sdk::arrow::array::{ArrayRef, Int64Array};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_testkit::files::elver;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::fs::{self, File};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use tempfile::tempdir;

const CONNECTOR: &str = env!("CARGO_BIN_EXE_elver-connector-parquet");

#[test]
fn rows_come_from_a_program_and_go_to_one() {
    let dir = tempdir().unwrap();
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10_000));
    let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
    fs::write(dir.path().join("in.parquet"), encode(std::slice::from_ref(&batch), 1000).unwrap())
        .unwrap();
    let pipeline = "from: { parquet: { run: [cat, in.parquet], stream: ids } }\n\
                    to: { parquet: { run: [sh, -c, \"cat > got.parquet\"] } }\n\
                    streams: [ids]\nsettings: { parallelism: 1 }\n";
    fs::write(dir.path().join("p.yaml"), pipeline).unwrap();
    let mut run = Command::new(elver(CONNECTOR));
    run.args(["run", "p.yaml"]).current_dir(dir.path());
    run.env("ELVER_CONNECTORS", Path::new(CONNECTOR).parent().unwrap());
    let said = run.output().unwrap();
    assert!(said.status.success(), "{}", String::from_utf8_lossy(&said.stderr));
    let got = File::open(dir.path().join("got.parquet")).unwrap();
    let got = ParquetRecordBatchReaderBuilder::try_new(got).unwrap();
    let got = got.with_batch_size(10_000).build().unwrap().next().unwrap().unwrap();
    assert_eq!(got.column(0), batch.column(0));
}
