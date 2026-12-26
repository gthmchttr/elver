//! Reads one file to lanes nobody looks at, and prints time, CPU and peak memory. Linux only.
//!
//! ELVER_CSV_FILE=lineitem.csv ELVER_CSV_LANES=4 \
//!     cargo test --release --test speed -- --ignored --nocapture

#[test]
#[ignore = "needs a large file and a quiet machine"]
fn speed() {
    let file = std::env::var("ELVER_CSV_FILE").expect("set ELVER_CSV_FILE");
    let lanes = std::env::var("ELVER_CSV_LANES").map_or(1, |n| n.parse().unwrap());
    let program = env!("CARGO_BIN_EXE_elver-connector-csv");
    elver_testkit::files::print_read_speed(program, &file, lanes);
}
