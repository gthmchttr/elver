//! `elver install` and `elver upgrade`, against releases served from this machine. The programs in
//! them are small scripts that answer as elver and connectors do.

use elver_protocol::{Capabilities, ConnectorInfo, Error, Response, ResponseEnvelope, Version};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const OWN: &str = env!("CARGO_PKG_VERSION");
/// The protocol of this elver.
const NOW: u32 = elver_protocol::PROTOCOL.minor;
const NEXT: u32 = NOW + 1;

/// Held while a program is written, and while one is started. A process that another test starts just
/// then would hold the file open for writing for a moment, and such a file cannot be run.
static PROGRAMS: Mutex<()> = Mutex::new(());

fn programs() -> MutexGuard<'static, ()> {
    PROGRAMS.lock().unwrap_or_else(PoisonError::into_inner)
}

type Files = Arc<Mutex<HashMap<String, Vec<u8>>>>;

struct Place {
    dir: tempfile::TempDir,
    url: String,
    files: Files,
    list: Value,
    /// What was asked for.
    asked: Arc<Mutex<Vec<String>>>,
}

struct Output {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Output {
    #[track_caller]
    fn code(self, code: i32) -> Self {
        assert_eq!(self.code, Some(code), "\nstdout: {}\nstderr: {}", self.out, self.err);
        self
    }
    #[track_caller]
    fn has(self, parts: &[&str]) -> Self {
        let all = format!("{}{}", self.out, self.err);
        let words = all.split_whitespace().collect::<Vec<_>>().join(" ");
        for part in parts {
            assert!(words.contains(part), "{part:?} is not in:\n{all}");
        }
        self
    }
}

fn target() -> String {
    let system = if cfg!(target_os = "macos") { "apple-darwin" } else { "unknown-linux-gnu" };
    format!("{}-{system}", std::env::consts::ARCH)
}

fn program(name: &str) -> String {
    if name == "elver" {
        name.into()
    } else {
        format!("elver-connector-{name}")
    }
}

/// A connector that speaks one protocol, or an elver.
fn script(name: &str, version: &str, protocol: u32) -> String {
    if name == "elver" {
        return format!("#!/bin/sh\necho elver {version}\n");
    }
    let info = ConnectorInfo {
        name: name.into(),
        version: version.into(),
        protocol: Version { major: 0, minor: protocol },
        capabilities: Capabilities::default(),
    };
    let answer = |result| serde_json::to_string(&ResponseEnvelope { id: 1, result }).unwrap();
    let (yes, no) = (answer(Ok(Response::Hello(info))), answer(Err(Error::config("incompatible"))));
    format!(
        "#!/bin/sh\nread -r hello\ncase \"$hello\" in *'\"minor\":{protocol}'*) echo '{yes}' ;;\n\
         *) echo '{no}' ;; esac\nread -r bye\n"
    )
}

fn archive(program: &str, data: &[u8]) -> Vec<u8> {
    let gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    let mut tar = tar::Builder::new(gz);
    for (name, data) in [("README.md", &b"read me"[..]), (program, data)] {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        tar.append_data(&mut header, format!("{program}-x/{name}"), data).unwrap();
    }
    tar.into_inner().unwrap().finish().unwrap()
}

/// Answers 404 for what is not there, and 503 to the first request for a file named `.../flaky`.
fn serve(files: Files, asked: Arc<Mutex<Vec<String>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let (files, asked) = (files.clone(), asked.clone());
            std::thread::spawn(move || {
                let mut lines = BufReader::new(&stream).lines().map_while(Result::ok);
                let Some(first) = lines.next() else { return };
                let path = first.split(' ').nth(1).unwrap().to_owned();
                lines.find(String::is_empty);
                let again = asked.lock().unwrap().contains(&path);
                asked.lock().unwrap().push(path.clone());
                let found = files.lock().unwrap().get(&path).cloned();
                let (status, body) = match found {
                    Some(_) if path.contains("flaky") && !again => ("503 Busy", vec![]),
                    Some(body) => ("200 OK", body),
                    None => ("404 Not Found", vec![]),
                };
                let size = body.len();
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
                );
                let _ = (&stream).write_all(&[head.as_bytes(), &body].concat());
            });
        }
    });
    url
}

impl Place {
    /// With this elver installed in `bin`.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (files, asked) = (Files::default(), Arc::default());
        let url = serve(files.clone(), Arc::clone(&asked));
        let place = Self { dir, url, files, asked, list: json!({"format": 1, "programs": {}}) };
        std::fs::create_dir(place.bin()).unwrap();
        let _alone = programs();
        std::fs::copy(env!("CARGO_BIN_EXE_elver"), place.bin().join("elver")).unwrap();
        place.publish();
        place
    }
    fn bin(&self) -> PathBuf {
        self.dir.path().join("bin")
    }
    fn publish(&self) {
        let list = serde_json::to_vec(&self.list).unwrap();
        self.files.lock().unwrap().insert("/connectors.json".into(), list);
    }
    fn release(&mut self, name: &str, version: &str, protocol: u32) {
        self.release_of(name, version, protocol, &script(name, version, protocol));
    }
    fn release_of(&mut self, name: &str, version: &str, protocol: u32, text: &str) {
        let data = archive(&program(name), text.as_bytes());
        let hash: String = Sha256::digest(&data).iter().map(|b| format!("{b:02x}")).collect();
        let (tag, file) = (format!("{name}-v{version}"), format!("{name}-{version}.tar.gz"));
        self.files.lock().unwrap().insert(format!("/download/{tag}/{file}"), data);
        let entry = json!({"version": version, "tag": tag,
            "protocol": {"major": 0, "minor": protocol},
            "files": {target(): {"name": file, "sha256": hash}}});
        let all = &mut self.list["programs"][name];
        if all.is_null() {
            *all = json!([]);
        }
        all.as_array_mut().unwrap().push(entry);
        self.publish();
    }
    fn put(&self, dir: &Path, name: &str, version: &str, protocol: u32) {
        std::fs::create_dir_all(dir).unwrap();
        let path = dir.join(program(name));
        let _alone = programs();
        std::fs::write(&path, script(name, version, protocol)).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(self.bin().join("elver"));
        c.args(args).current_dir(self.dir.path()).env_clear();
        // Where a measured program writes what it ran.
        c.envs(std::env::vars_os().filter(|(name, _)| name == "LLVM_PROFILE_FILE"));
        c.env("PATH", "/usr/bin:/bin").env("ELVER_BASE_URL", format!("{}/", self.url));
        c
    }
    fn elver(&self, args: &[&str]) -> Output {
        output(&mut self.command(args))
    }
    /// The version of an installed connector.
    fn version(&self, name: &str) -> Option<String> {
        let text = std::fs::read_to_string(self.bin().join(program(name))).ok()?;
        let (_, rest) = text.split_once("\"version\":\"")?;
        Some(rest.split('"').next()?.to_owned())
    }
    /// Everything in `bin`, so that nothing half finished goes unnoticed.
    fn there(&self) -> Vec<String> {
        let entries = std::fs::read_dir(self.bin()).unwrap().flatten();
        let mut names: Vec<_> = entries.map(|e| e.file_name().into_string().unwrap()).collect();
        names.sort();
        names
    }
}

fn output(command: &mut Command) -> Output {
    command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let started = {
        let _alone = programs();
        command.spawn().unwrap()
    };
    let said = started.wait_with_output().unwrap();
    Output {
        code: said.status.code(),
        out: String::from_utf8(said.stdout).unwrap(),
        err: String::from_utf8(said.stderr).unwrap(),
    }
}

#[test]
fn installs_the_newest_version_that_fits() {
    let mut p = Place::new();
    for (version, protocol) in [("0.9.0", NOW), ("0.10.0", NOW), ("0.11.0", NEXT)] {
        p.release("csv", version, protocol);
    }
    p.release("json", "0.1.0", NOW);
    p.elver(&["install", "csv", "json"]).code(0).has(&["csv - 0.10.0", "json - 0.1.0"]);
    assert_eq!(p.version("csv").unwrap(), "0.10.0");
    assert_eq!(p.there(), ["elver", "elver-connector-csv", "elver-connector-json"]);
    // It is found from now on, and there is nothing to do twice.
    p.elver(&["connectors"]).code(0).has(&["csv 0.10.0", "json 0.1.0"]);
    p.elver(&["install", "csv"]).code(0).has(&["csv 0.10.0 up to date"]);
    let downloads = p.asked.lock().unwrap().iter().filter(|a| a.contains("csv-0.10.0")).count();
    assert_eq!(downloads, 1);
}

#[test]
fn installs_the_version_that_is_asked_for() {
    let mut p = Place::new();
    p.release("csv", "0.1.0", NOW);
    p.release("csv", "0.2.0", NOW);
    p.release("csv", "0.3.0", NEXT);
    p.elver(&["install", "csv"]).code(0);
    p.elver(&["install", "csv@0.1.0"]).code(0).has(&["csv 0.2.0 0.1.0"]);
    assert_eq!(p.version("csv").unwrap(), "0.1.0");
    p.elver(&["install", "csv@0.3.0"]).code(2).has(&["0.3.0 does not work with this elver"]);
    p.elver(&["install", "csv@7.0.0"]).code(2).has(&["no version 7.0.0", "0.3.0, 0.2.0, 0.1.0"]);
    p.elver(&["install", "csv@new"]).code(2).has(&["is not a version", "csv@0.1.0"]);
    p.elver(&["install", "csv", "csv@0.1.0"]).code(2).has(&["two versions of csv"]);
    assert_eq!(p.version("csv").unwrap(), "0.1.0");
}

#[test]
fn one_that_cannot_be_installed_keeps_the_others_out() {
    let mut p = Place::new();
    p.release("csv", "0.1.0", NOW);
    p.release("late", "0.1.0", NEXT);
    p.list["programs"]["mac"] = json!([{"version": "0.1.0", "tag": "x", "protocol": {"major": 0, "minor": NOW}, "files": {}}]);
    p.publish();
    let said = p.elver(&["install", "csv", "oracle", "late", "mac", "elver"]).code(2);
    said.has(&[
        "there is no connector \"oracle\"",
        "choose one of these: csv, late",
        "no version of late works with this elver",
        "mac has no release for this system",
        "elver is not a connector",
    ]);
    assert_eq!(p.there(), ["elver"]);
}

#[test]
fn what_is_damaged_or_does_not_run_changes_nothing() {
    let mut p = Place::new();
    p.release("csv", "0.1.0", NOW);
    p.elver(&["install", "csv"]).code(0);
    p.release("csv", "0.2.0", NOW);
    p.release("json", "0.1.0", NOW);
    let path = "/download/json-v0.1.0/json-0.1.0.tar.gz";
    let good = p.files.lock().unwrap()[path].clone();

    let mut bad = good.clone();
    bad[20] ^= 1;
    p.files.lock().unwrap().insert(path.into(), bad);
    p.elver(&["install", "csv", "json"]).code(1).has(&["is damaged", "the list has"]);
    p.files.lock().unwrap().remove(path);
    p.elver(&["install", "csv", "json"]).code(1).has(&["cannot download", "404"]);
    p.files.lock().unwrap().insert(path.into(), good);

    let wrong_version = script("odd", "0.0.9", NOW);
    for (name, text, why) in [
        ("odd", wrong_version.as_str(), "it says it is version 0.0.9"),
        ("mute", "#!/bin/sh\nexit 1\n", "does not run here"),
        ("other", "#!/no/such/shell\n", "does not run here"),
    ] {
        p.release_of(name, "0.1.0", NOW, text);
        p.elver(&["install", "csv", name]).code(1).has(&[why, "Nothing was changed"]);
    }
    assert_eq!(p.version("csv").unwrap(), "0.1.0");
    assert_eq!(p.there(), ["elver", "elver-connector-csv"]);
}

#[test]
fn an_archive_without_the_program_is_refused() {
    let mut p = Place::new();
    p.release("csv", "0.1.0", NOW);
    p.release("json", "0.1.0", NOW);
    // The list is right about the hash, so only the content is wrong.
    p.list["programs"]["csv"][0]["files"] = p.list["programs"]["json"][0]["files"].clone();
    p.list["programs"]["csv"][0]["tag"] = json!("json-v0.1.0");
    p.publish();
    p.elver(&["install", "csv"]).code(1).has(&["there is no elver-connector-csv in it"]);
}

#[test]
fn a_busy_server_is_asked_again_and_a_missing_list_explained() {
    let mut p = Place::new();
    p.release("flaky", "0.1.0", NOW);
    p.elver(&["install", "flaky"]).code(0);
    assert_eq!(p.version("flaky").unwrap(), "0.1.0");

    p.list["format"] = json!(2);
    p.publish();
    p.elver(&["install", "csv"]).code(2).has(&["too old to read the list", "install.sh"]);
    p.files.lock().unwrap().insert("/connectors.json".into(), b"<html>".to_vec());
    p.elver(&["upgrade"]).code(2).has(&["the list of releases at", "cannot be read"]);
    p.files.lock().unwrap().remove("/connectors.json");
    p.elver(&["install", "csv"]).code(1).has(&["cannot download", "HTTPS_PROXY"]);
}

#[test]
fn a_directory_that_is_not_used_is_said() {
    let mut p = Place::new();
    p.release("csv", "0.1.0", NOW);
    let said = p.elver(&["install", "csv", "--dir", "new/place"]).code(0);
    said.has(&["is not used, as elver does not look there", "ELVER_CONNECTORS"]);
    assert!(p.dir.path().join("new/place/elver-connector-csv").exists());
    p.elver(&["install", "csv"]).code(0);
    let said = p.elver(&["install", "csv", "--dir", "new/place"]).code(0);
    assert!(!said.err.contains("warning"), "nothing was installed: {}", said.err);
    std::fs::remove_dir_all(p.dir.path().join("new")).unwrap();
    p.elver(&["install", "csv", "--dir", "new/place"]).code(0).has(&["is found first"]);
}

#[test]
fn a_directory_that_cannot_be_written_is_explained() {
    let mut p = Place::new();
    p.release("csv", "0.1.0", NOW);
    std::fs::write(p.dir.path().join("file"), "").unwrap();
    let said = p.elver(&["install", "csv", "--dir", "file/bin"]).code(2);
    said.has(&["cannot write to file/bin", "--dir"]);
}

#[test]
fn a_connector_is_upgraded_where_it_is() {
    let mut p = Place::new();
    p.release("csv", "0.2.0", NOW);
    let theirs = p.dir.path().join("theirs");
    p.put(&theirs, "csv", "0.1.0", NOW);
    let mut c = p.command(&["upgrade", "csv"]);
    output(c.env("ELVER_CONNECTORS", &theirs)).code(0).has(&["csv 0.1.0 0.2.0"]);
    let text = std::fs::read_to_string(theirs.join("elver-connector-csv")).unwrap();
    assert!(text.contains("0.2.0"));
    assert_eq!(p.there(), ["elver"]);
    p.elver(&["upgrade", "csv"])
        .code(2)
        .has(&["elver-connector-csv was not found", "elver install csv"]);
}

#[test]
fn everything_is_upgraded_together() {
    let mut p = Place::new();
    p.release("elver", "99.0.0", NEXT);
    p.release("elver", OWN, NOW);
    p.release("csv", "0.1.0", NOW);
    p.release("csv", "0.2.0", NEXT);
    p.release("json", "0.1.0", NOW);
    p.elver(&["install", "csv"]).code(0);
    let said = p.elver(&["upgrade"]).code(0);
    said.has(&[&format!("elver {OWN} 99.0.0"), "csv 0.1.0 0.2.0"]);
    assert_eq!(p.version("csv").unwrap(), "0.2.0");
    assert_eq!(p.elver(&["--version"]).out, "elver 99.0.0\n");
    assert_eq!(p.there(), ["elver", "elver-connector-csv"]);
}

#[test]
fn elver_waits_for_a_connector_that_has_no_version_for_it() {
    let mut p = Place::new();
    p.release("elver", "99.0.0", NEXT);
    p.release("elver", "98.0.0", NOW);
    p.release("csv", "0.1.0", NOW);
    p.release("json", "0.2.0", NEXT);
    p.release("json", "0.1.0", NOW);
    p.elver(&["install", "csv", "json"]).code(0);
    p.elver(&["upgrade"]).code(0).has(&[
        &format!("elver {OWN} 98.0.0"),
        "json 0.1.0 up to date",
        "elver 99.0.0 is out, but these connectors have no version for it yet: csv",
    ]);
}

/// As Homebrew installs it.
#[test]
fn a_link_leads_to_the_program_and_homebrews_are_left_alone() {
    let mut p = Place::new();
    p.release("elver", "99.0.0", NOW);
    p.release("csv", "0.1.0", NOW);
    p.release("csv", "0.2.0", NOW);
    let links = p.dir.path().join("links");
    std::fs::create_dir(&links).unwrap();
    let linked = |p: &Place, dir: &Path, args: &[&str]| {
        let _ = std::fs::remove_file(links.join("elver"));
        std::os::unix::fs::symlink(dir.join("elver"), links.join("elver")).unwrap();
        let c = p.command(args);
        let env: Vec<_> =
            c.get_envs().map(|(k, v)| (k.to_owned(), v.unwrap().to_owned())).collect();
        output(Command::new(links.join("elver")).args(args).env_clear().envs(env))
    };
    linked(&p, &p.bin(), &["install", "csv@0.1.0"]).code(0);
    assert_eq!(p.there(), ["elver", "elver-connector-csv"]);

    let keg = p.dir.path().join("Cellar/elver/0.1.0/bin");
    std::fs::create_dir_all(&keg).unwrap();
    std::fs::rename(p.bin().join("elver"), keg.join("elver")).unwrap();
    std::fs::remove_file(p.bin().join("elver-connector-csv")).unwrap();
    for args in [&["install", "csv"][..], &["upgrade"]] {
        linked(&p, &keg, args).code(2).has(&["belongs to Homebrew", "brew upgrade", "--dir"]);
    }
    assert_eq!(keg.read_dir().unwrap().count(), 1);

    // A connector from Homebrew is found without PATH, and left alone too.
    let other = p.dir.path().join("Cellar/elver-csv/0.1.0/bin");
    p.put(&other, "csv", "0.1.0", NOW);
    let (own, link) = (other.join(program("csv")), p.bin().join(program("csv")));
    std::os::unix::fs::symlink(&own, &link).unwrap();
    linked(&p, &keg, &["connectors"]).code(0).has(&["csv 0.1.0"]);
    linked(&p, &keg, &["upgrade", "csv"]).code(2).has(&["belongs to Homebrew"]);
    assert!(link.is_symlink());
}

#[test]
fn what_is_not_in_the_list_is_left_alone() {
    let mut p = Place::new();
    p.release("csv", "0.1.0", NOW);
    p.release("late", "0.2.0", NEXT);
    p.put(&p.bin(), "mine", "0.5.0", NOW);
    p.put(&p.bin(), "late", "0.2.0", NEXT);
    p.put(&p.bin(), "csv", "0.4.0", NOW);
    p.elver(&["upgrade"]).code(0).has(&[
        "csv 0.4.0 up to date",
        "mine is not in the list of releases",
        "no version of late works with this elver",
    ]);
    assert_eq!(p.version("csv").unwrap(), "0.4.0");
}
