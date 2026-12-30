//! The files of a table, wherever its metadata says they are. The catalog may hand out credentials
//! for them, which it does for some time only.

use crate::catalog::{Ident, Loaded};
use crate::config::Place;
use bytes::Bytes;
use elver_cloud::{
    Address, Cloud, Found, Object, Objects, Problem, Storage, Stores, Upload, Version, When,
};
use elver_files::handle::Handle;
use elver_lake::fatal;
use elver_lake::folder::Folder;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// How long credentials are good for, if nobody says.
const LASTS: Duration = Duration::from_secs(600);

#[derive(Clone)]
pub struct Files(Arc<Inner>);

struct Inner {
    folder: Folder,
    /// As the metadata has it, and as Elver does.
    location: String,
    known: String,
    /// For files outside of it, in this bucket and in others.
    near: Option<(Address, Stores)>,
    far: Arc<Stores>,
}

/// An address as Elver writes it. Programs use several names for the same place.
fn known(path: &str) -> String {
    let path = path.trim_end_matches('/');
    let Some((scheme, rest)) = path.split_once(':') else { return path.into() };
    let bare = rest.trim_start_matches('/');
    match scheme {
        "file" => format!("/{bare}"),
        "s3a" | "s3n" => format!("s3://{bare}"),
        "gcs" => format!("gs://{bare}"),
        "abfs" | "wasb" | "wasbs" => {
            format!(
                "abfss://{}",
                bare.replacen(".blob.core.windows.net", ".dfs.core.windows.net", 1)
            )
        }
        _ => path.into(),
    }
}

/// Settings of a store with a login from the catalog, and when that ends. `None` if it gave none.
fn vended(loaded: &Loaded, address: &Address, own: &Value) -> Option<(Value, Option<u64>)> {
    let place = known(&loaded.metadata.location);
    // The credentials for the longest prefix come before those for everything.
    let fits = loaded.storage_credentials.iter().filter(|v| place.starts_with(&known(&v.prefix)));
    let mut all: Vec<_> = fits.collect();
    all.sort_by_key(|v| std::cmp::Reverse(v.prefix.len()));
    let mut sets = all.into_iter().map(|v| &v.config).chain([&loaded.config]);
    sets.find_map(|config| login(config, address, own, &loaded.config))
}

fn login(
    config: &BTreeMap<String, String>,
    address: &Address,
    own: &Value,
    more: &BTreeMap<String, String>,
) -> Option<(Value, Option<u64>)> {
    let get = |name: &str| config.get(name).filter(|v| !v.is_empty());
    let when = |text: Option<&String>| text.and_then(|t| t.parse().ok());
    let mut out: Map<String, Value> = own.as_object().cloned().unwrap_or_default();
    let mut set = |name: &str, value: &str| drop(out.insert(name.into(), value.into()));
    let until = match address.cloud {
        Cloud::S3 => {
            let (id, secret) = (get("s3.access-key-id")?, get("s3.secret-access-key")?);
            set("access_key_id", id);
            set("secret_access_key", secret);
            let token = get("s3.session-token").cloned();
            for name in ["profile", "role", "session_token"] {
                out.remove(name);
            }
            out.extend(token.map(|t| ("session_token".into(), t.into())));
            // What the user says about the server comes first, as there may be another way to it.
            let any = |names: [&str; 2]| {
                names.iter().find_map(|n| get(n).or(more.get(*n).filter(|v| !v.is_empty())))
            };
            for (name, value) in [
                ("region", any(["s3.region", "client.region"])),
                ("endpoint", any(["s3.endpoint", "s3.endpoint"])),
            ] {
                if let Some(value) = value.filter(|_| !out.contains_key(name)) {
                    out.insert(name.into(), value.clone().into());
                }
            }
            when(get("s3.session-token-expires-at-ms"))
        }
        Cloud::Azure => {
            let account = address.account.as_deref().or(own["account"].as_str())?;
            let of = |name: &str| {
                let long = format!("{name}.{account}.dfs.core.windows.net");
                get(&long).or_else(|| get(&format!("{name}.{account}")))
            };
            set("sas_token", of("adls.sas-token")?.trim_start_matches('?'));
            for name in ["account_key", "tenant_id", "client_id", "client_secret"] {
                out.remove(name);
            }
            when(of("adls.sas-token-expires-at-ms"))
        }
        _ => return None,
    };
    Some((out.into(), until))
}

/// The store with a login from the catalog, if it gave one.
fn store(
    loaded: &Loaded,
    address: &Address,
    place: &Place,
    cancel: &Cancel,
) -> Result<Option<(Arc<dyn Objects>, Instant)>> {
    let own = place.storage.of(address);
    let Some((settings, until)) = vended(loaded, address, own) else { return Ok(None) };
    let mut storage = Storage::default();
    storage
        .add(&address.store().to_string(), settings)
        .map_err(|e| e.context("the credentials that the catalog hands out"))?;
    let store = Stores::new(Arc::new(storage)).at(address, cancel)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let left = until.map_or(LASTS, |ms| Duration::from_millis(ms).saturating_sub(now));
    // New ones before a long request ends too late.
    Ok(Some((store, Instant::now() + left * 3 / 4)))
}

type Again = dyn Fn(&Cancel) -> Result<Option<(Arc<dyn Objects>, Instant)>> + Send + Sync;

/// A store whose login is asked for again in time.
struct Renewed {
    again: Box<Again>,
    now: Mutex<(Arc<dyn Objects>, Instant)>,
}

impl Renewed {
    fn now(&self, cancel: &Cancel) -> Result<Arc<dyn Objects>, Problem> {
        let mut now = self.now.lock().unwrap();
        if now.1 <= Instant::now() {
            let failed = |error| Problem::Failed { error, maybe: false };
            let new = (self.again)(cancel).map_err(failed)?;
            let why = "the catalog no longer hands out credentials for the table";
            *now = new.ok_or_else(|| failed(Error::new(ErrorClass::Transient, why)))?;
        }
        Ok(now.0.clone())
    }
}

type Done<T> = Result<T, Problem>;

impl Objects for Renewed {
    fn list(&self, prefix: &str, cancel: &Cancel) -> Done<Vec<Object>> {
        self.now(cancel)?.list(prefix, cancel)
    }
    fn head(&self, key: &str, cancel: &Cancel) -> Done<Found> {
        self.now(cancel)?.head(key, cancel)
    }
    fn get(&self, key: &str, cancel: &Cancel) -> Done<(Bytes, Version)> {
        self.now(cancel)?.get(key, cancel)
    }
    fn read(&self, object: &Object, range: Range<u64>, cancel: &Cancel) -> Done<Bytes> {
        self.now(cancel)?.read(object, range, cancel)
    }
    fn put(&self, key: &str, body: Bytes, when: When<'_>, cancel: &Cancel) -> Done<Version> {
        self.now(cancel)?.put(key, body, when, cancel)
    }
    fn begin(&self, key: &str, load: &str, cancel: &Cancel) -> Done<String> {
        self.now(cancel)?.begin(key, load, cancel)
    }
    fn part(
        &self,
        key: &str,
        id: &str,
        number: usize,
        body: Bytes,
        cancel: &Cancel,
    ) -> Done<String> {
        self.now(cancel)?.part(key, id, number, body, cancel)
    }
    fn finish(&self, upload: &Upload, cancel: &Cancel) -> Done<()> {
        self.now(cancel)?.finish(upload, cancel)
    }
    fn give_up(&self, key: &str, id: &str, cancel: &Cancel) -> Done<()> {
        self.now(cancel)?.give_up(key, id, cancel)
    }
    fn delete(&self, key: &str, cancel: &Cancel) -> Done<()> {
        self.now(cancel)?.delete(key, cancel)
    }
}

impl Files {
    pub fn new(place: &Place, table: &Ident, loaded: &Loaded, cancel: &Cancel) -> Result<Self> {
        let location = loaded.metadata.location.trim_end_matches('/').to_string();
        let path = known(&location);
        let named = |e: Error| e.context(format!("the location of table {table}, {location}"));
        let mut near = None;
        if Address::looks_like(&path) {
            let address = Address::parse(&path).map_err(named)?;
            if let Some(now) = store(loaded, &address, place, cancel).map_err(named)? {
                let (of, at, table) = (place.clone(), address.clone(), table.clone());
                let again = move |cancel: &Cancel| {
                    let loaded = match of.catalog.load(&table, cancel)? {
                        Some(loaded) => loaded,
                        // It is still being made.
                        None => of.catalog.stage(&table, cancel)?,
                    };
                    store(&loaded, &at, &of, cancel)
                };
                let renewed = Renewed { again: Box::new(again), now: Mutex::new(now) };
                near = Some((address.store(), Stores::with(&address, Arc::new(renewed))));
            }
        }
        let far = place.stores.clone();
        let stores = near.as_ref().map_or(&*far, |(_, stores)| stores);
        let folder = Folder::new(&path, stores, cancel).map_err(named)?;
        Ok(Self(Arc::new(Inner { folder, location, known: path, near, far })))
    }

    /// Where the table is.
    pub fn folder(&self) -> &Folder {
        &self.0.folder
    }

    /// Whether the metadata still says that it is there.
    pub fn is_at(&self, location: &str) -> bool {
        known(location) == self.0.known
    }

    /// What the metadata calls a file in the folder of the table.
    pub fn path(&self, name: &str) -> String {
        format!("{}/{name}", self.0.location)
    }

    /// The folder and the name of a file.
    fn find(&self, path: &str) -> Result<(Folder, String)> {
        let at = known(path);
        let inside = at.strip_prefix(&self.0.known).and_then(|rest| rest.strip_prefix('/'));
        if let Some(name) = inside {
            return Ok((self.0.folder.clone(), name.into()));
        }
        let (above, name) =
            at.rsplit_once('/').ok_or_else(|| fatal(format!("{path:?} is no file")))?;
        let here = Address::looks_like(above).then(|| Address::parse(above)).transpose()?;
        let stores = match (&self.0.near, here) {
            (Some((bucket, stores)), Some(here)) if here.store() == *bucket => stores,
            _ => &self.0.far,
        };
        Ok((Folder::new(above, stores, self.0.folder.cancel())?, name.into()))
    }

    pub fn open(&self, path: &str) -> Result<(Handle, u64)> {
        let (folder, name) = self.find(path)?;
        folder.open(&name)?.ok_or_else(|| gone(path))
    }

    pub fn read(&self, path: &str, range: Option<Range<u64>>) -> Result<Bytes> {
        let (folder, name) = self.find(path)?;
        folder.read(&name, range)?.ok_or_else(|| gone(path))
    }
}

/// A file that the metadata names and that is not there.
fn gone(path: &str) -> Error {
    let why = "is gone, though the metadata of the table has it; the snapshot may have expired";
    Error::new(ErrorClass::Transient, format!("{path} {why}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn places_have_one_name() {
        for (path, want) in [
            ("s3a://a/b/", "s3://a/b"),
            ("s3://a/b", "s3://a/b"),
            ("file:/tmp/a", "/tmp/a"),
            ("file:///tmp/a", "/tmp/a"),
            ("/tmp/a/", "/tmp/a"),
            ("gcs://a/b", "gs://a/b"),
            ("wasbs://c@acc.blob.core.windows.net/x", "abfss://c@acc.dfs.core.windows.net/x"),
        ] {
            assert_eq!(known(path), want);
        }
    }

    fn loaded(location: &str, config: Value, credentials: Value) -> Loaded {
        serde_json::from_value(json!({
            "metadata": {"format-version": 2, "location": location, "last-column-id": 0},
            "config": config, "storage-credentials": credentials,
        }))
        .unwrap()
    }

    #[test]
    fn a_login_of_the_catalog_takes_the_place_of_the_users() {
        let address = Address::parse("s3://b/t").unwrap();
        let own = json!({"endpoint": "http://mine", "role": "r", "access_key_id": "old"});
        let table = loaded(
            "s3://b/t",
            json!({"s3.endpoint": "http://theirs", "client.region": "eu-west-1",
                   "s3.access-key-id": "all", "s3.secret-access-key": "all"}),
            json!([
                {"prefix": "s3://b/", "config": {
                    "s3.access-key-id": "short", "s3.secret-access-key": "x"}},
                {"prefix": "s3://b/t", "config": {
                    "s3.access-key-id": "long", "s3.secret-access-key": "y",
                    "s3.session-token": "z", "s3.session-token-expires-at-ms": "12"}},
                {"prefix": "s3://other", "config": {}},
            ]),
        );
        let (settings, until) = vended(&table, &address, &own).unwrap();
        let want = json!({"endpoint": "http://mine", "region": "eu-west-1",
            "access_key_id": "long", "secret_access_key": "y", "session_token": "z"});
        assert_eq!((settings, until), (want, Some(12)));
        let none = loaded("s3://b/t", json!({"s3.endpoint": "x"}), json!([]));
        assert!(vended(&none, &address, &own).is_none());

        let location = "abfss://c@acc.dfs.core.windows.net/t";
        let address = Address::parse(location).unwrap();
        let name = "adls.sas-token.acc.dfs.core.windows.net";
        let table = loaded(location, json!({name: "?sig=1"}), json!([]));
        let own = json!({"account_key": "k"});
        let (settings, until) = vended(&table, &address, &own).unwrap();
        assert_eq!((settings, until), (json!({"sas_token": "sig=1"}), None));
        let google = Address::parse("gs://b/t").unwrap();
        let table = loaded("gs://b/t", json!({"gcs.oauth2.token": "x"}), json!([]));
        assert!(vended(&table, &google, &Value::Null).is_none());
    }
}
