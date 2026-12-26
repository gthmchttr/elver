//! `elver install` and `elver upgrade`: programs from the releases, found through a list of them.

use crate::connectors::{failure, this_program, Connectors, PREFIX};
use crate::ui::{clean, table, text_column, Style, Ui};
use crate::Outcome;
use elver_protocol::client::Client;
use elver_protocol::{ErrorClass, Request, Response, Version as Protocol, PROTOCOL};
use elver_runner::{Cancel, Failure};
use semver::Version;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

const RELEASES: &str = "https://github.com/gthmchttr/elver/releases";
const LIST: &str =
    "https://raw.githubusercontent.com/gthmchttr/elver/connector-list/connectors.json";
/// Names a mirror laid out like the releases page, with the list as `connectors.json` at its top.
const VARIABLE: &str = "ELVER_BASE_URL";
/// The format of the list that this program understands.
const FORMAT: u32 = 1;
const ELVER: &str = "elver";
/// More than any release has. A server that never stops sending must not fill the memory.
const MOST: u64 = 512 << 20;
const TRIES: u32 = 3;
const AT_ONCE: usize = 4;

/// Every release of every program.
#[derive(Deserialize)]
struct List {
    programs: BTreeMap<String, Vec<Release>>,
}

#[derive(Clone, Deserialize)]
struct Release {
    version: Version,
    tag: String,
    protocol: Protocol,
    /// By target, such as x86_64-unknown-linux-gnu.
    files: BTreeMap<String, File>,
}

#[derive(Clone, Deserialize)]
struct File {
    name: String,
    sha256: String,
}

fn speaks(a: Protocol, b: Protocol) -> bool {
    a.negotiate(b).is_some()
}

fn target() -> String {
    let system = match std::env::consts::OS {
        "linux" => "unknown-linux-gnu",
        "macos" => "apple-darwin",
        other => other,
    };
    format!("{}-{system}", std::env::consts::ARCH)
}

fn program(name: &str) -> String {
    if name == ELVER {
        name.into()
    } else {
        format!("{PREFIX}{name}")
    }
}

fn wrong(what: impl Into<String>, next: impl Into<String>) -> Failure {
    failure(what, ErrorClass::Config, next)
}

impl List {
    /// Releases for this system, newest first.
    fn releases(&self, name: &str) -> Vec<&Release> {
        let target = target();
        let all = self.programs.get(name).into_iter().flatten();
        let mut found: Vec<_> = all.filter(|r| r.files.contains_key(&target)).collect();
        found.sort_by(|a, b| b.version.cmp(&a.version));
        found
    }

    /// The newest one that works with an elver that speaks `protocol`.
    fn newest(&self, name: &str, protocol: Protocol) -> Option<&Release> {
        self.releases(name).into_iter().find(|r| speaks(r.protocol, protocol))
    }

    /// The release that `postgres` or `postgres@0.1.0` asks for.
    fn choose(&self, name: &str, version: Option<&Version>) -> Result<&Release, Failure> {
        let releases = self.releases(name);
        if name == ELVER || releases.is_empty() {
            return Err(self.unknown(name));
        }
        let Some(version) = version else {
            return self.newest(name, PROTOCOL).ok_or_else(|| {
                wrong(
                    format!("no version of {name} works with this elver"),
                    "elver upgrade, which finds versions that work together",
                )
            });
        };
        let Some(found) = releases.iter().find(|r| r.version == *version) else {
            let all: Vec<_> = releases.iter().map(|r| r.version.to_string()).collect();
            return Err(wrong(
                format!("{name} has no version {version}"),
                format!("choose one of these: {}", all.join(", ")),
            ));
        };
        if !speaks(found.protocol, PROTOCOL) {
            return Err(wrong(
                format!("{name} {version} does not work with this elver"),
                format!("elver install {name}, for the newest version that does"),
            ));
        }
        Ok(found)
    }

    fn unknown(&self, name: &str) -> Failure {
        if name == ELVER {
            return wrong("elver is not a connector", "elver upgrade, to upgrade elver itself");
        }
        if self.programs.contains_key(name) {
            return wrong(
                format!("{name} has no release for this system, {}", target()),
                "build it from source",
            );
        }
        let all = self.programs.keys().filter(|n| *n != ELVER);
        let all: Vec<_> = all.filter(|n| !self.releases(n).is_empty()).map(|n| clean(n)).collect();
        wrong(
            format!("there is no connector {:?}", clean(name)),
            format!("choose one of these: {}", all.join(", ")),
        )
    }
}

/// Where releases come from.
struct Site {
    agent: ureq::Agent,
    mirror: Option<String>,
    cancel: Cancel,
}

impl Site {
    fn new(cancel: &Cancel) -> Self {
        let mirror = std::env::var(VARIABLE).ok().filter(|v| !v.is_empty());
        let found = rustls_native_certs::load_native_certs().certs;
        let certs: Vec<_> =
            found.iter().map(|c| ureq::tls::Certificate::from_der(c).to_owned()).collect();
        let tls = ureq::tls::TlsConfig::builder()
            .root_certs(ureq::tls::RootCerts::new_with_certs(&certs))
            .unversioned_rustls_crypto_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ));
        let config = ureq::Agent::config_builder()
            .tls_config(tls.build())
            .user_agent(concat!("elver/", env!("CARGO_PKG_VERSION")))
            .timeout_connect(Some(Duration::from_secs(10)))
            .timeout_recv_response(Some(Duration::from_secs(30)))
            .timeout_recv_body(Some(Duration::from_secs(900)));
        Self {
            agent: config.build().into(),
            mirror: mirror.map(|m| m.trim_end_matches('/').to_owned()),
            cancel: cancel.clone(),
        }
    }

    fn get(&self, url: &str) -> Result<Vec<u8>, Failure> {
        let mut tries = 1;
        loop {
            let error = match self.once(url) {
                Ok(data) => return Ok(data),
                Err(e) => e,
            };
            let lasting = matches!(error, ureq::Error::StatusCode(s) if s < 500 && s != 429);
            if tries == TRIES || lasting || self.cancel.is_set() {
                return Err(failure(
                    format!("cannot download {url}: {error}"),
                    ErrorClass::Transient,
                    "check the connection and try again. A proxy is taken from HTTPS_PROXY",
                ));
            }
            std::thread::sleep(Duration::from_millis(500) * tries);
            tries += 1;
        }
    }

    fn once(&self, url: &str) -> Result<Vec<u8>, ureq::Error> {
        let mut body = self.agent.get(url).call()?.into_body();
        let mut reader = body.as_reader().take(MOST);
        let (mut data, mut part) = (vec![], vec![0; 64 << 10]);
        while !self.cancel.is_set() {
            match reader.read(&mut part)? {
                0 => return Ok(data),
                n => data.extend_from_slice(&part[..n]),
            }
        }
        Err(std::io::Error::other("cancelled").into())
    }

    fn list(&self) -> Result<List, Failure> {
        let url = match &self.mirror {
            Some(mirror) => format!("{mirror}/connectors.json"),
            None => LIST.into(),
        };
        #[derive(Deserialize)]
        struct Head {
            format: u32,
        }
        let data = self.get(&url)?;
        let unreadable = |e: serde_json::Error| {
            wrong(format!("the list of releases at {url} cannot be read: {e}"), "try again later")
        };
        // Known before anything else in it has to make sense.
        let head: Head = serde_json::from_slice(&data).map_err(unreadable)?;
        if head.format != FORMAT {
            return Err(wrong(
                "this elver is too old to read the list of releases",
                format!("install the newest one with install.sh, from {RELEASES}/latest"),
            ));
        }
        serde_json::from_slice(&data).map_err(unreadable)
    }

    /// The program inside the archive of a release, as the list describes it.
    fn program(&self, name: &str, release: &Release) -> Result<Vec<u8>, Failure> {
        let file = &release.files[&target()];
        let base = self.mirror.as_deref().unwrap_or(RELEASES);
        let url = format!("{base}/download/{}/{}", release.tag, file.name);
        let data = self.get(&url)?;
        let hash: String = Sha256::digest(&data).iter().map(|b| format!("{b:02x}")).collect();
        if hash != file.sha256 {
            return Err(failure(
                format!(
                    "{url} is damaged: its SHA-256 is {hash}, but the list has {}",
                    file.sha256
                ),
                ErrorClass::Transient,
                "try again",
            ));
        }
        unpack(&data, &program(name)).map_err(|e| {
            failure(format!("cannot unpack {url}: {e}"), ErrorClass::Fatal, "report this")
        })
    }
}

fn unpack(archive: &[u8], program: &str) -> std::io::Result<Vec<u8>> {
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(archive));
    for entry in archive.entries()? {
        let mut entry = entry?;
        if entry.header().entry_type().is_file()
            && entry.path()?.file_name().is_some_and(|n| n == program)
        {
            let mut data = vec![];
            entry.read_to_end(&mut data)?;
            return Ok(data);
        }
    }
    Err(std::io::Error::other(format!("there is no {program} in it")))
}

/// One program to put in place.
struct Change<'a> {
    name: String,
    release: &'a Release,
    path: PathBuf,
}

/// Homebrew keeps each version of a program in a directory of its own, below one with this name.
/// The next `brew upgrade` deletes whatever else is in there.
fn homebrews(path: &Path) -> bool {
    path.components().any(|part| part.as_os_str() == "Cellar")
}

/// Downloads, checks and tries all of them before the first is put in place.
fn apply(
    ui: &Arc<Ui>,
    site: &Site,
    changes: &[Change],
    cancel: &Cancel,
) -> Result<(), Vec<Failure>> {
    let names: Vec<_> = changes.iter().map(|c| c.name.as_str()).collect();
    if let Some(change) = changes.iter().find(|c| homebrews(&c.path)) {
        return Err(vec![wrong(
            format!("{} belongs to Homebrew", change.path.display()),
            "brew upgrade, for what brew installed. For another connector, elver install --dir \
             with a directory in your PATH",
        )]);
    }
    let waiting = ui.waiting(format!("downloading {}", names.join(", ")));
    let (mut programs, mut failures) = (vec![], vec![]);
    for some in changes.chunks(AT_ONCE) {
        let got: Vec<_> = std::thread::scope(|s| {
            let all: Vec<_> =
                some.iter().map(|c| s.spawn(|| site.program(&c.name, c.release))).collect();
            all.into_iter().map(|t| t.join().expect("downloading does not panic")).collect()
        });
        for result in got {
            match result {
                Ok(data) => programs.push(data),
                Err(e) => failures.push(e),
            }
        }
        if !failures.is_empty() || cancel.is_set() {
            return Err(failures);
        }
    }
    drop(waiting);

    // All are written before any is started: a program that is open for writing cannot be, and a
    // process started meanwhile would hold it open.
    let staged = changes.iter().zip(&programs).map(|(c, data)| stage(&c.path, data));
    let staged = staged.collect::<Result<Vec<_>, _>>().map_err(|e| vec![e])?;
    let _waiting = ui.waiting("trying the new programs".into());
    for (change, new) in changes.iter().zip(&staged) {
        attempt(change, new).map_err(|why| {
            vec![failure(
                format!("{} {} does not run here: {why}", change.name, change.release.version),
                ErrorClass::Fatal,
                "report this. Nothing was changed",
            )]
        })?;
        if cancel.is_set() {
            return Err(vec![]);
        }
    }
    for (change, new) in changes.iter().zip(staged) {
        new.persist(&change.path).map_err(|e| {
            vec![wrong(
                format!("cannot replace {}: {}", change.path.display(), e.error),
                "try again",
            )]
        })?;
    }
    Ok(())
}

/// Writes a program next to where it belongs, so that it can be moved there in one step.
fn stage(path: &Path, data: &[u8]) -> Result<tempfile::TempPath, Failure> {
    let dir = path.parent().unwrap_or(Path::new("."));
    let write = || {
        std::fs::create_dir_all(dir)?;
        let file = tempfile::Builder::new().prefix(".elver-new-").tempfile_in(dir)?;
        std::fs::write(file.path(), data)?;
        std::fs::set_permissions(file.path(), std::fs::Permissions::from_mode(0o755))?;
        Ok(file.into_temp_path())
    };
    write().map_err(|e: std::io::Error| {
        wrong(
            format!("cannot write to {}: {e}", dir.display()),
            "choose another directory with `elver install --dir`, or use an account that may write \
             there",
        )
    })
}

/// Does it start, and is it what the list says?
fn attempt(change: &Change, new: &Path) -> Result<(), String> {
    let wanted = &change.release.version;
    let found = if change.name == ELVER {
        let said = Command::new(new).arg("--version").output().map_err(|e| e.to_string())?;
        if !said.status.success() {
            return Err(String::from_utf8_lossy(&said.stderr).trim().into());
        }
        String::from_utf8_lossy(&said.stdout).trim().trim_start_matches("elver ").to_owned()
    } else {
        // In its own protocol: a new elver may be installed along with it.
        let hello = Request::Hello { protocol: change.release.protocol };
        let client = Client::start(Command::new(new)).map_err(|e| e.message)?;
        let answer = client.send(hello).map_err(|e| e.message)?;
        match answer.wait_timeout(Duration::from_secs(20)) {
            Some(Ok(Response::Hello(info))) => info.version,
            Some(Err(e)) => return Err(e.message),
            Some(Ok(_)) | None => return Err("it does not answer".into()),
        }
    };
    if found == wanted.to_string() {
        Ok(())
    } else {
        Err(format!("it says it is version {found}"))
    }
}

/// What an installed connector says about itself. `None` if it does not work.
fn ask(path: &Path) -> Option<(Version, Protocol)> {
    let mut command = Command::new(path);
    command.stderr(std::process::Stdio::null());
    let client = Client::spawn(command, Duration::from_secs(20)).ok()?;
    Some((client.info.version.parse().ok()?, client.info.protocol))
}

fn show(ui: &Ui, rows: &[(String, Option<Version>, Option<Version>)]) -> bool {
    let columns = [
        text_column("program").paint(Style::name),
        text_column("before"),
        text_column("now").paint(|style, text| match text {
            "up to date" => style.dim(text),
            _ => style.good(text),
        }),
    ];
    let rows: Vec<_> = rows
        .iter()
        .map(|(name, before, now)| {
            let before = before.as_ref().map_or("-".into(), Version::to_string);
            let now = now.as_ref().map_or("up to date".into(), Version::to_string);
            vec![Some(clean(name)), Some(before), Some(now)]
        })
        .collect();
    ui.print(&table(ui.out(), &columns, &rows).0)
}

pub fn install(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    wanted: &[String],
    dir: Option<PathBuf>,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let mut names: BTreeMap<&str, Option<Version>> = BTreeMap::new();
    for word in wanted {
        let (name, version) = match word.split_once('@') {
            None => (word.as_str(), None),
            Some((name, text)) => match text.parse() {
                Ok(version) => (name, Some(version)),
                Err(_) => {
                    let what = format!("{:?} is not a version", clean(text));
                    return Err(vec![wrong(what, format!("write it as in {}@0.1.0", clean(name)))]);
                }
            },
        };
        if names.insert(name, version.clone()).is_some_and(|before| before != version) {
            return Err(vec![wrong(
                format!("two versions of {} were asked for", clean(name)),
                "name each connector once",
            )]);
        }
    }

    let site = Site::new(cancel);
    let list = site.list().map_err(|e| vec![e])?;
    let (mut changes, mut rows, mut failures) = (vec![], vec![], vec![]);
    for (name, version) in &names {
        let release = match list.choose(name, version.as_ref()) {
            Ok(release) => release,
            Err(e) => {
                failures.push(e);
                continue;
            }
        };
        let place = match (&dir, connectors.find(name)) {
            (Some(dir), _) => Some(dir.join(program(name))),
            (None, Some(path)) => Some(path),
            (None, None) => connectors.own().map(|own| own.join(program(name))),
        };
        let Some(path) = place else {
            let next = "say where to install with --dir";
            return Err(vec![wrong("cannot tell where elver is", next)]);
        };
        let before = ask(&path).map(|(version, _)| version);
        if before.as_ref() == Some(&release.version) {
            rows.push(((*name).to_owned(), before, None));
        } else {
            rows.push(((*name).to_owned(), before, Some(release.version.clone())));
            changes.push(Change { name: (*name).into(), release, path });
        }
    }
    if !failures.is_empty() {
        return Err(failures);
    }
    apply(ui, &site, &changes, cancel)?;
    let printed = show(ui, &rows);
    for change in &changes {
        let used = connectors.find(&change.name);
        if used.as_ref().is_none_or(|used| !same(used, &change.path)) {
            let why = match used {
                Some(used) => format!("{} is found first", used.display()),
                None => "elver does not look there".into(),
            };
            let path = change.path.display();
            let variable = crate::connectors::VARIABLE;
            crate::ui::warn(
                ui,
                &format!(
                    "{path} is not used, as {why}. To use it, set {variable} to its directory"
                ),
            );
        }
    }
    Ok(Outcome::said(printed))
}

fn same(a: &Path, b: &Path) -> bool {
    matches!((a.canonicalize(), b.canonicalize()), (Ok(a), Ok(b)) if a == b)
}

/// An installed connector.
struct Installed {
    name: String,
    path: PathBuf,
    /// `None` if it does not work, or not with this elver.
    says: Option<(Version, Protocol)>,
}

impl Installed {
    /// Is there a version of it for an elver that speaks `protocol`?
    fn fits(&self, list: &List, protocol: Protocol) -> bool {
        self.says.as_ref().is_some_and(|(_, p)| speaks(*p, protocol))
            || list.newest(&self.name, protocol).is_some()
    }
    /// What to replace it with, if there is something better.
    fn better<'a>(&self, list: &'a List, protocol: Protocol) -> Option<&'a Release> {
        let newest = list.newest(&self.name, protocol)?;
        match &self.says {
            Some((version, p)) if speaks(*p, protocol) && *version >= newest.version => None,
            _ => Some(newest),
        }
    }
}

pub fn upgrade(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    names: &[String],
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let site = Site::new(cancel);
    let mut chosen = names.to_vec();
    if names.is_empty() {
        chosen = connectors.installed();
    } else {
        connectors.require(&names.iter().map(String::as_str).collect::<Vec<_>>())?;
        chosen.sort();
        chosen.dedup();
    }
    let list = site.list().map_err(|e| vec![e])?;
    let installed: Vec<_> = chosen
        .into_iter()
        .filter_map(|name| {
            let path = connectors.find(&name)?;
            Some(Installed { says: ask(&path), name, path })
        })
        .collect();

    let own: Version = env!("CARGO_PKG_VERSION").parse().expect("cargo checks it");
    let newer = list.releases(ELVER).into_iter().filter(|r| r.version > own);
    let newer: Vec<_> = if names.is_empty() { newer.collect() } else { vec![] };
    // One that no elver can help holds nothing back.
    let counts = |i: &&Installed| i.fits(&list, PROTOCOL);
    let elver = newer
        .iter()
        .find(|r| installed.iter().filter(counts).all(|i| i.fits(&list, r.protocol)))
        .copied();
    let protocol = elver.map_or(PROTOCOL, |r| r.protocol);

    let (mut changes, mut rows, mut notes) = (vec![], vec![], vec![]);
    if names.is_empty() {
        rows.push((ELVER.to_owned(), Some(own), elver.map(|r| r.version.clone())));
        if let Some(release) = elver {
            let path = this_program().map_err(|e| {
                vec![wrong(
                    format!("cannot tell where elver is: {e}"),
                    "install it with install.sh",
                )]
            })?;
            changes.push(Change { name: ELVER.into(), release, path });
        }
        if let Some(first) = newer.first().filter(|r| elver.is_none_or(|e| e.version != r.version))
        {
            let behind = installed.iter().filter(counts).filter(|i| !i.fits(&list, first.protocol));
            let behind: Vec<_> = behind.map(|i| clean(&i.name)).collect();
            notes.push(format!(
                "elver {} is out, but these connectors have no version for it yet: {}",
                first.version,
                behind.join(", ")
            ));
        }
    }
    for connector in &installed {
        let before = connector.says.as_ref().map(|(version, _)| version.clone());
        let better = connector.better(&list, protocol);
        if better.is_none() && !list.programs.contains_key(&connector.name) {
            notes.push(format!("{} is not in the list of releases", clean(&connector.name)));
            continue;
        }
        if better.is_none() && before.is_none() {
            notes.push(format!("no version of {} works with this elver", clean(&connector.name)));
            continue;
        }
        rows.push((connector.name.clone(), before, better.map(|r| r.version.clone())));
        if let Some(release) = better {
            let (name, path) = (connector.name.clone(), connector.path.clone());
            changes.push(Change { name, release, path });
        }
    }
    apply(ui, &site, &changes, cancel)?;
    let printed = rows.is_empty() || show(ui, &rows);
    notes.iter().for_each(|note| crate::ui::warn(ui, note));
    Ok(Outcome::said(printed))
}
