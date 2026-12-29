//! What there is in an object store, looked through like folders on disk, and files on the web.

use crate::layout::unescape;
use crate::list::{is_pattern, stem, whole, Meta};
use crate::settings::Find;
use elver_cloud::parallel::{each, heads, AT_ONCE};
use elver_cloud::web::{Page, Web};
use elver_cloud::{look, Address, Cloud, Look, Object, Objects, Problem, Stores, Target};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Where a file is and which content it had when it was listed.
#[derive(Clone)]
pub(crate) enum Origin {
    /// Device and number. Replacing a file by renaming changes only these and maybe the time.
    Disk {
        modified: i64,
        id: (u64, u64),
        /// Standard input, which has no name to open it by.
        open: Option<Arc<File>>,
    },
    Object(Object, Arc<Bucket>),
    /// On a web server that does not give parts of it.
    Web(Page, Arc<(Web, Address)>),
}

#[derive(Clone)]
pub(crate) struct Bucket {
    pub store: Arc<dyn Objects>,
    pub address: Address,
}

/// Whether the content is the same.
impl PartialEq for Origin {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Disk { modified: a, id: x, .. }, Self::Disk { modified: b, id: y, .. }) => {
                (a, x) == (b, y)
            }
            (Self::Object(a, _), Self::Object(b, _)) => a == b,
            (Self::Web(a, _), Self::Web(b, _)) => a == b,
            _ => false,
        }
    }
}

impl std::fmt::Debug for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disk { modified, id, .. } => write!(f, "Disk({modified}, {id:?})"),
            Self::Object(object, _) => write!(f, "{object:?}"),
            Self::Web(page, _) => write!(f, "{page:?}"),
        }
    }
}

/// Everything a path in a store can lead to, found with as few requests as possible.
pub(crate) struct Listing {
    /// As in the address, without the bucket.
    path: String,
    files: BTreeMap<PathBuf, Meta>,
    folders: BTreeSet<PathBuf>,
}

/// A name that a pattern does not change, up to its first wildcard.
fn literal(pattern: &str) -> &str {
    &pattern[..pattern.find(['*', '?', '[']).unwrap_or(pattern.len())]
}

impl Listing {
    pub fn new(
        stores: &Stores,
        address: &Address,
        find: &Find,
        endings: &[&str],
        cancel: &Cancel,
    ) -> Result<Self> {
        if address.cloud == Cloud::Web {
            return Self::web(stores, address, find, endings, cancel);
        }
        let bucket = Bucket { store: stores.at(address, cancel)?, address: address.store() };
        let (store, key) = (&*bucket.store, &address.key);
        let failed = |e: Problem| e.reading(address);
        let head = || match store.head(key, cancel) {
            Ok(found) => Ok(Some(found.object)),
            Err(Problem::Missing) => Ok(None),
            Err(e) => Err(failed(e)),
        };
        let one = |object: Object| Ok(Self::of(key, vec![object], bucket.clone()));
        // Which of the two it is most likely comes first.
        let named = stem(key, endings).is_some() && !is_pattern(key) || key.contains('[');
        if named {
            if let Some(object) = head()? {
                return one(object);
            }
        }
        let prefix = match literal(key) {
            "" => String::new(),
            _ if !is_pattern(key) => format!("{key}/"),
            some => some.into(),
        };
        let mut objects = store.list(&prefix, cancel).map_err(failed)?;
        if objects.is_empty() && !named && !is_pattern(key) && !key.is_empty() {
            if let Some(object) = head()? {
                return one(object);
            }
        }
        settled(&bucket, &prefix, &mut objects, cancel)?;
        Ok(Self::of(key, objects, bucket))
    }

    fn of(path: &str, objects: Vec<Object>, bucket: Bucket) -> Self {
        let bucket = Arc::new(bucket);
        let file = |o: Object| {
            (PathBuf::from(&o.key), Meta::File(o.size, Origin::Object(o, bucket.clone())))
        };
        Self::from(path, objects.into_iter().map(file).collect())
    }

    fn from(path: &str, files: BTreeMap<PathBuf, Meta>) -> Self {
        let mut folders = BTreeSet::new();
        for file in files.keys() {
            for folder in file.ancestors().skip(1) {
                if !folders.insert(folder.to_path_buf()) {
                    break;
                }
            }
        }
        Self { path: path.into(), files, folders }
    }

    /// One file, as nobody can list a web server.
    fn web(
        stores: &Stores,
        address: &Address,
        find: &Find,
        endings: &[&str],
        cancel: &Cancel,
    ) -> Result<Self> {
        if is_pattern(&address.key) {
            let why = "a web address is exactly one file, so it cannot be a pattern";
            return Err(Error::config(format!("{address}: {why}")));
        }
        let name = address.key.rsplit('/').next().unwrap_or_default();
        if find.stream.is_none() && stem(name, endings).is_none_or(str::is_empty) {
            let why = "this web address does not name a file, so set `stream` to give it a name";
            return Err(Error::config(format!("{address}: {why}")));
        }
        let web = stores.web(address)?;
        let page = web.find(cancel).map_err(|e| missing(e, address))?;
        let path = match &*address.key {
            "" => "file".into(), // it needs some name
            key => unescape(key).unwrap_or_else(|| key.into()),
        };
        let meta = match page {
            Page { size: Some(size), parts: true, version } => {
                let version =
                    elver_cloud::Version { tag: version.unwrap_or_default(), generation: None };
                let object = Object { key: address.key.clone(), size, version };
                let bucket = Bucket { store: Arc::new(web), address: address.store() };
                Meta::File(size, Origin::Object(object, Arc::new(bucket)))
            }
            page => {
                let size = page.size.unwrap_or(0);
                Meta::File(size, Origin::Web(page, Arc::new((web, address.clone()))))
            }
        };
        Ok(Self::from(&path, BTreeMap::from([(PathBuf::from(&path), meta)])))
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    /// Whether the path is the name of a file.
    pub fn exact(&self) -> bool {
        self.files.contains_key(Path::new(&self.path))
    }

    /// Stores have no empty folders, so what is not there is one.
    pub fn meta(&self, path: &Path) -> Meta {
        self.files.get(path).cloned().unwrap_or(Meta::Folder)
    }

    pub fn children(&self, folder: &Path) -> Vec<(String, PathBuf, Meta)> {
        let direct = |path: &&PathBuf| path.parent() == Some(folder);
        let below = (Bound::Excluded(folder), Bound::Unbounded);
        let named = |path: &PathBuf, meta| {
            let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
            (name, path.clone(), meta)
        };
        let files = self.files.range::<Path, _>(below).take_while(|(p, _)| p.starts_with(folder));
        let files = files.filter(|(p, _)| direct(p)).map(|(p, m)| named(p, m.clone()));
        let folders = self.folders.range::<Path, _>(below).take_while(|p| p.starts_with(folder));
        files.chain(folders.filter(direct).map(|p| named(p, Meta::Folder))).collect()
    }

    pub fn matching(
        &self,
        pattern: &str,
        options: glob::MatchOptions,
    ) -> std::result::Result<Vec<(PathBuf, Meta)>, glob::PatternError> {
        let matcher = glob::Pattern::new(pattern)?;
        let fits = |p: &Path| matcher.matches_path_with(p, options);
        let folders = self.folders.iter().filter(|p| !p.as_os_str().is_empty() && fits(p));
        let mut out: Vec<_> = folders.map(|p| (p.clone(), Meta::Folder)).collect();
        // As on disk, where `**` at the end stands for folders only.
        if !pattern.ends_with("**") {
            let files = self.files.iter().filter(|(p, _)| fits(p));
            out.extend(files.map(|(p, m)| (p.clone(), m.clone())));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }
}

fn missing(problem: Problem, address: &Address) -> Error {
    match problem {
        Problem::Missing => Error::config(format!("there is nothing at {address}")),
        other => other.reading(address),
    }
}

/// Leaves out what a load that is just becoming visible, or was interrupted while it did, has
/// there or is about to remove. Files are deleted only when all new ones can be seen, so either
/// everything from before that load is still there or everything new is.
fn settled(
    bucket: &Bucket,
    prefix: &str,
    objects: &mut Vec<Object>,
    cancel: &Cancel,
) -> Result<()> {
    let states: HashSet<&str> =
        objects.iter().map(|o| o.key.as_str()).filter(|k| k.contains(".elver/")).collect();
    let folders: BTreeSet<&Path> =
        objects.iter().filter_map(|o| Some(whole(Path::new(&o.key).parent()?))).collect();
    let targets: Vec<Address> = folders
        .into_iter()
        .filter_map(|folder| {
            let name = folder.file_name()?.to_str()?;
            let around = folder.parent()?.to_str()?;
            let base = if around.is_empty() { String::new() } else { format!("{around}/") };
            // If it was listed, it is known whether there is one.
            let state = format!("{base}.elver/{name}/state");
            let ask = states.contains(&*state) || !state.starts_with(prefix);
            ask.then(|| bucket.address.at(folder.to_str().unwrap_or_default()))
        })
        .collect();
    drop(states);
    let looks = each(&targets, AT_ONCE, |address| {
        let target = Target { store: bucket.store.clone(), address: address.clone() };
        match look(&target, cancel) {
            // Whoever may read the files may still not be allowed to read this.
            Err(e) if e.class == ErrorClass::Config => Ok(None),
            other => other,
        }
    })?;
    for Look { adding, removing, .. } in looks.into_iter().flatten() {
        if adding.is_empty() && removing.is_empty() {
            continue;
        }
        let there: HashSet<&str> = objects.iter().map(|o| o.key.as_str()).collect();
        let listed = |key: &String| there.contains(&**key);
        let (inside, outside): (Vec<_>, Vec<_>) =
            adding.iter().cloned().partition(|key| key.starts_with(prefix));
        let all = inside.iter().all(listed)
            && heads(&*bucket.store, &outside, cancel)
                .map_err(|e| e.reading(&bucket.address))?
                .iter()
                .all(Option::is_some);
        let hide: HashSet<String> = if all { removing } else { adding }.into_iter().collect();
        objects.retain(|o| !hide.contains(&o.key));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::list::{list, Stamp};
    use elver_cloud::memory::Memory;
    use elver_cloud::{Commit, Held, Options, When};
    use elver_sdk::protocol::CommitReceipt;
    use serde_json::json;

    const ENDINGS: &[&str] = &[".csv", ".tsv"];

    fn bucket() -> (Arc<Memory>, Address) {
        (Arc::new(Memory::default()), Address::parse("s3://lake").unwrap())
    }

    fn find(store: &Arc<Memory>, path: &str) -> Find {
        let mut find = Find::new(&json!({ "path": path })).unwrap();
        find.stores = Arc::new(Stores::with(&Address::parse("s3://lake").unwrap(), store.clone()));
        find
    }

    type Found = std::result::Result<Vec<(String, Vec<String>)>, String>;

    /// The streams with their files and what the folders say, or why there are none.
    fn found(find: &Find, base: &str) -> Found {
        let streams = list(find, ENDINGS, &Cancel::default()).map_err(|e| {
            // The same words, but for the place.
            e.message.replace(base, "").replace("s3://lake", "").replace('/', "")
        })?;
        let shown = |e: crate::list::Entry| format!("{} {} {:?}", e.name, e.size, e.folders);
        Ok(streams.into_iter().map(|(s, f)| (s, f.into_iter().map(shown).collect())).collect())
    }

    /// Whatever a path finds in a folder on disk, it finds in a bucket.
    #[test]
    fn buckets_are_looked_through_like_folders() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = bucket();
        for name in [
            "top.csv",
            "in/a.csv",
            "in/b.csv.gz",
            "in/notes.txt",
            "in/.hidden.csv",
            "in/_part.csv",
            "in/orders/1.csv",
            "in/orders/2.tsv",
            "in/orders/day=2024-01-01/3.csv",
            "in/orders/day=2024-01-02/hour=07/4.csv",
            "in/orders/.old/5.csv",
            "in/sales.orders/x.csv",
            "in/a[1].csv",
            "in/ä b/c d.csv",
            "deep/x/y/z.csv",
            "deep/x/y.csv",
            "deep/w/y.csv/odd.csv",
        ] {
            let path = dir.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, name).unwrap();
            store.put(name, name.into(), When::Always, &Cancel::default()).unwrap();
        }
        let base = dir.path().to_str().unwrap();
        let mut good = 0;
        for path in [
            "in",
            "in/",
            "in/a.csv",
            "in/a",
            "in/notes.txt",
            "in/*",
            "in/*.csv",
            "in/?.csv",
            "in/a[1].csv",
            "in/[ab].csv",
            "in/[ab]*",
            "in/orders",
            "in/orders/*",
            "in/orders/*.csv",
            "in/orders/day=*/*.csv",
            "in/orders/day=2024-01-02",
            "in/or*",
            "in/*/*.csv",
            "*/a.csv",
            "deep/**",
            "deep/**/*.csv",
            "deep/**/y.csv",
            "**/y*",
            "deep/*/y.csv",
            "deep/x",
            "*",
            "**",
            "none",
            "none.csv",
            "none/*",
            "in/.old/*",
            "in/ä b",
            "in/ä*/*",
            "in/_*",
            "in/orders/**",
            "top.csv",
            "t*",
            "in/orders/day=2024-01-02/**/4.csv",
            "***",
            "in/[",
        ] {
            let disk = found(&Find::new(&json!({"path": format!("{base}/{path}")})).unwrap(), base);
            let store = found(&find(&store, &format!("s3://lake/{path}")), base);
            match (&disk, &store) {
                (Err(_), Err(_)) => {}
                // A folder without files is not there.
                (Err(_), Ok(none)) if none.is_empty() => {}
                _ => assert_eq!(store, disk, "{path}"),
            }
            good += usize::from(disk.is_ok());
        }
        assert!(good >= 28, "{good}");
        let all = found(&find(&store, "s3://lake"), base).unwrap();
        assert!(all.iter().any(|(s, _)| s == "top"), "{all:?}");
    }

    #[test]
    fn few_requests_are_enough() {
        let (store, _) = bucket();
        for i in 0..100 {
            let name = format!("in/orders/{i}.csv");
            store.put(&name, "x".into(), When::Always, &Cancel::default()).unwrap();
        }
        for (path, most) in
            [("in/orders/1.csv", 1), ("in", 3), ("in/orders", 3), ("in/orders/*", 3)]
        {
            let before = store.calls();
            found(&find(&store, &format!("s3://lake/{path}")), "").unwrap();
            assert!(store.calls() - before <= most, "{path}: {}", store.calls() - before);
        }
    }

    #[test]
    fn settings_do_not_show_secrets() {
        let mut storage = elver_sdk::protocol::storage::Storage::default();
        let keys = json!({"access_key_id": "hunter2-id", "secret_access_key": "hunter2-key"});
        storage.add("s3://lake", keys).unwrap();
        storage.add("https://x.org", json!({"headers": {"x-key": "hunter2-web"}})).unwrap();
        let mut find = Find::new(&json!({"path": "s3://lake/in"})).unwrap();
        find.stores = Arc::new(Stores::new(Arc::new(storage)));
        assert!(!format!("{find:?}").contains("hunter2"), "{find:?}");
    }

    #[test]
    fn a_position_remembers_the_version() {
        let (store, _) = bucket();
        store.put("a.csv", "x".into(), When::Always, &Cancel::default()).unwrap();
        let find = find(&store, "s3://lake/a.csv");
        let stamp = || {
            let all = list(&find, ENDINGS, &Cancel::default()).unwrap();
            all.values().next().unwrap()[0].stamp()
        };
        let first = stamp();
        assert!(matches!(&first, Stamp::Version(v) if !v.is_empty()));
        assert_eq!(stamp(), first);
        store.put("a.csv", "x".into(), When::Always, &Cancel::default()).unwrap();
        assert_ne!(stamp(), first);
        // One from a position of a file on disk, as it always was.
        assert_eq!(serde_json::from_value::<Stamp>(json!(12)).unwrap(), Stamp::Time(12));
    }

    /// A load that is interrupted while its files become visible is seen as a whole or not at all.
    #[test]
    fn half_visible_loads_are_not_read() {
        use elver_cloud::memory::{faulty, Fate};
        let (mut old, mut new) = (0, 0);
        for at in 0..80 {
            let (store, address) = bucket();
            let c = &Cancel::default();
            store.put("in/t/1.csv", "a".into(), When::Always, c).unwrap();
            store.put("in/t/v=1/2.csv", "b".into(), When::Always, c).unwrap();
            let fate = if at % 2 == 0 { Fate::CrashBefore } else { Fate::CrashAfter };
            let client = faulty(&store, at / 2, fate);
            let target = Target { store: client, address: address.at("in/t") };
            let options = Options {
                parts: 0,
                at_once: 1,
                beat: std::time::Duration::MAX,
                ..Options::default()
            };
            let load = || -> Result<()> {
                let held = Held::lock(&target, "p", "r", options.clone(), c)?;
                let mut files = vec![];
                for key in ["in/t/3.csv", "in/t/v=1/4.csv", "in/t/v=2/5.csv"] {
                    let mut file = held.upload(key, false, 0, c);
                    file.write(b"new")?;
                    files.push(file.finish()?);
                }
                let state = json!(null);
                let receipt =
                    CommitReceipt { run_id: "r".into(), chunk: 0, last: true, rows: 3, state };
                let replaces = Some(vec!["in/t/1.csv".into(), "in/t/v=1/2.csv".into()]);
                held.commit(Commit { receipt, data: json!({}), files, replaces }).map(drop)
            };
            let _ = load();
            let (before, after) = (["1.csv", "v=1/2.csv"], ["3.csv", "v=1/4.csv", "v=2/5.csv"]);
            for path in
                ["s3://lake/in", "s3://lake/in/t", "s3://lake/in/t/*", "s3://lake/in/t/**/*.csv"]
            {
                let mut find = find(&store, path);
                find.stream = Some("t".into());
                let all = list(&find, ENDINGS, c).unwrap();
                let names: Vec<_> = all
                    .values()
                    .flatten()
                    .map(|e| e.path.strip_prefix("in/t").unwrap().to_str().unwrap())
                    .collect();
                assert!(names == before || names == after, "{at} {path}: {names:?}");
                *(if names == before { &mut old } else { &mut new }) += 1;
            }
            // Only a part of the new files matches here, and the others count nevertheless.
            let part = list(&find(&store, "s3://lake/in/t/v=1"), ENDINGS, c).unwrap();
            let names: Vec<_> = part.values().flatten().map(|e| e.path.to_str().unwrap()).collect();
            assert!(
                [["in/t/v=1/2.csv"], ["in/t/v=1/4.csv"]].iter().any(|one| names == one),
                "{names:?}"
            );
        }
        assert!(old > 20 && new > 20, "{old} {new}");
    }
}
