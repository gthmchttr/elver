//! Links DuckDB's official static libraries: downloaded once, pinned by SHA-256 and kept in Cargo's
//! home directory. To build offline, put the archive there yourself.

use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const VERSION: &str = "v2.0.1";

/// Target, DuckDB's name for the platform, SHA-256 of its archive.
const ARCHIVES: [(&str, &str, &str); 4] = [
    (
        "x86_64-unknown-linux-gnu",
        "linux-amd64",
        "2d5655fd5948dfb0cd16df5fc8f7cdf0b37948374cf0629af995cf4a5e3a4c82",
    ),
    (
        "aarch64-unknown-linux-gnu",
        "linux-arm64",
        "3d581ff935f1836363cc459e640737cdc1892ab3ed69e74853e93f01d9d071f0",
    ),
    (
        "x86_64-apple-darwin",
        "osx-amd64",
        "c4458122a44182f8e790d2b1e731139d7f8437ce0b14fe5a0e461612979db76b",
    ),
    (
        "aarch64-apple-darwin",
        "osx-arm64",
        "adaada35202db67d010b06277320aa700f1313d9997b549a948349c9fd749a41",
    ),
];

/// Built into DuckDB's own program too. Without them a database that uses JSON, time zones,
/// collations or Parquet views could not be read, and they are never downloaded at run time.
const EXTENSIONS: [&str; 4] = ["core_functions", "icu", "json", "parquet"];

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let target = env::var("TARGET").expect("set by cargo");
    let Some((_, platform, sha)) = ARCHIVES.iter().find(|a| a.0 == target) else {
        panic!("DuckDB publishes no static library for {target}");
    };
    let out = PathBuf::from(env::var("OUT_DIR").expect("set by cargo"));
    let archive = fetch(platform, sha);

    let extension = |name: &&str| format!("lib{name}_extension.a");
    let members: Vec<_> = EXTENSIONS.iter().map(extension).collect();
    run(Command::new("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(&out)
        .arg("libduckdb_static.a")
        .args(&members));
    // The Rust bindings ask for `-lduckdb`.
    fs::rename(out.join("libduckdb_static.a"), out.join("libduckdb.a")).expect("just extracted");
    println!("cargo:rustc-link-search=native={}", out.display());

    // Statically linked extensions must be registered before the first database is opened.
    let mut shim = String::from(
        "#include <stdint.h>\n\
         typedef int32_t (*describe_t)(void *);\n\
         int32_t duckdb_register_static_extension(describe_t);\n",
    );
    for name in EXTENSIONS {
        shim += &format!("int32_t duckdb_extension_{name}_describe(void *);\n");
    }
    shim += "__attribute__((constructor)) static void elver_register_extensions(void) {\n";
    for name in EXTENSIONS {
        shim +=
            &format!("  duckdb_register_static_extension(duckdb_extension_{name}_describe);\n");
    }
    shim += "}\n";
    let source = out.join("extensions.c");
    fs::write(&source, shim).expect("OUT_DIR is writable");
    let objects = cc::Build::new().file(&source).cargo_metadata(false).compile_intermediates();

    // Handed to the linker directly: DuckDB and its extensions need each other, and nothing refers
    // to the registration, which would therefore be dropped from a library.
    let linux = target.contains("linux");
    let arg = |a: &str| println!("cargo:rustc-link-arg={a}");
    objects.iter().for_each(|o| arg(&o.display().to_string()));
    if linux {
        arg("-Wl,--start-group");
    }
    for library in members.iter().map(String::as_str).chain(["libduckdb.a"]) {
        arg(&out.join(library).display().to_string());
    }
    let system: &[&str] = if linux {
        &["-Wl,--end-group", "-lstdc++", "-lm", "-ldl", "-lpthread"]
    } else {
        &["-lc++"]
    };
    system.iter().for_each(|a| arg(a));
}

/// The verified archive, downloading it if needed. `curl` follows the usual proxy and certificate
/// variables, and always checks certificates here.
fn fetch(platform: &str, sha: &str) -> PathBuf {
    let home = env::var_os("CARGO_HOME").map(PathBuf::from).unwrap_or_else(|| {
        PathBuf::from(env::var_os("HOME").expect("HOME or CARGO_HOME")).join(".cargo")
    });
    let dir = home.join("elver-duckdb").join(VERSION);
    let name = format!("duckdb-static-libs-{platform}.tar.gz");
    let archive = dir.join(&name);
    if digest(&archive).as_deref() == Some(sha) {
        return archive;
    }
    fs::create_dir_all(&dir).expect("cannot create the download cache");
    let partial = dir.join(format!("{name}.{}", std::process::id()));
    let url = format!("https://github.com/duckdb/duckdb/releases/download/{VERSION}/{name}");
    run(Command::new("curl")
        .args(["--fail", "--silent", "--show-error", "--location", "--retry", "3", "--output"])
        .arg(&partial)
        .arg(&url));
    let got = digest(&partial).unwrap_or_default();
    if got != sha {
        let _ = fs::remove_file(&partial);
        panic!("{url} has SHA-256 {got}, expected {sha}");
    }
    fs::rename(&partial, &archive).expect("cannot move the download into place");
    archive
}

fn digest(path: &Path) -> Option<String> {
    let mut file = fs::File::open(path).ok()?;
    let mut hash = Sha256::new();
    std::io::copy(&mut file, &mut hash).ok()?;
    Some(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

fn run(command: &mut Command) {
    let status = command.status();
    assert!(status.as_ref().is_ok_and(|s| s.success()), "{command:?} failed: {status:?}");
}
