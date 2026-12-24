//! Runs a pipeline over the table connector in a process of its own, so tests can kill it.
//! Arguments: directory, stream, read, write.

#[path = "../common/mod.rs"]
mod common;

use common::*;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = std::path::Path::new(&args[0]);
    let write = if args[3] == "append" { WriteMode::Append } else { WriteMode::Merge };
    let mut p = pipeline("table", dir, "table", dir, &[&args[1]]);
    p.streams[0].read = Some(cursor(&args[2]));
    p.streams[0].write = Some(write);
    p.options.profile = Profile::Large;
    p.source.settings["slow"] = 5.into();
    let report = runner(dir).run(&p, &Cancel::default(), &mut |_| {});
    std::process::exit(i32::from(!report.is_ok_and(|r| r.succeeded())));
}
