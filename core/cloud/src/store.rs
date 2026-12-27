//! Real stores, through the library.

use crate::connect::{connect, Client, Env, Two};
use crate::objects::{Found, Object, Objects, Upload, Version, When};
use crate::parallel::each;
use crate::problem::{Problem, Seen, What};
use crate::request::{Patience, Sender};
use crate::web::Web;
use bytes::Bytes;
use elver_sdk::protocol::storage::{Address, Cloud, Storage};
use elver_sdk::{Cancel, Error, Result as Done};
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutResult, UpdateVersion,
};
use serde_json::Value;
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// The name under which [`Objects::begin`] keeps the load.
const LOAD: &str = "elver-load";

type Opened = (Address, Value, Arc<dyn Objects>);

/// Every store a connector uses, each opened once.
pub struct Stores {
    storage: Arc<Storage>,
    open: Mutex<Vec<Opened>>,
}

impl std::fmt::Debug for Stores {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Stores({:?})", self.storage)
    }
}

impl Stores {
    /// `storage` is what [`Config`](elver_sdk::Config) has.
    pub fn new(storage: Arc<Storage>) -> Self {
        Self { storage, open: Mutex::default() }
    }

    /// For tests: a bucket that is this store.
    pub fn with(bucket: &Address, store: Arc<dyn Objects>) -> Self {
        let this = Self::new(Arc::default());
        let settings = this.storage.of(bucket).clone();
        this.open.lock().unwrap().push((bucket.store(), settings, store));
        this
    }

    /// The bucket of this address, or the file of a web address. Finds credentials but sends nothing to it yet.
    pub fn at(&self, address: &Address, cancel: &Cancel) -> Done<Arc<dyn Objects>> {
        self.at_with(address, &|name| std::env::var(name).ok(), Patience::default(), cancel)
    }

    /// The file at a web address, for a server that may not give parts of it.
    pub fn web(&self, address: &Address) -> Done<Web> {
        Web::open(&self.storage, address)
    }

    pub(crate) fn at_with(
        &self,
        address: &Address,
        env: Env<'_>,
        patience: Patience,
        cancel: &Cancel,
    ) -> Done<Arc<dyn Objects>> {
        if address.cloud == Cloud::Web {
            return Ok(Arc::new(Web::open_with(&self.storage, address, patience)?));
        }
        let (bucket, settings) = (address.store(), self.storage.of(address));
        let mut open = self.open.lock().unwrap();
        if let Some((.., store)) = open.iter().find(|(b, s, _)| *b == bucket && s == settings) {
            return Ok(store.clone());
        }
        let store: Arc<dyn Objects> =
            Arc::new(Store::open(&bucket, settings, env, patience, cancel)?);
        open.push((bucket, settings.clone(), store.clone()));
        Ok(store)
    }
}

pub(crate) struct Store {
    client: Client,
    sender: Sender,
}

/// Runs an expression for whichever cloud it is. `$c` is an `Arc` of the client.
macro_rules! on {
    ($client:expr, $which:ident, $c:ident => $do:expr) => {
        match $client {
            Client::S3(Two { $which: $c, .. }) => $do,
            Client::Gcs(Two { $which: $c, .. }) => $do,
            Client::Azure(Two { $which: $c, .. }) => $do,
        }
    };
}

impl Store {
    fn open(
        bucket: &Address,
        settings: &Value,
        env: Env<'_>,
        patience: Patience,
        cancel: &Cancel,
    ) -> Done<Self> {
        let connected = connect(bucket, settings, env, cancel)?;
        let sender = Sender::new(bucket.clone(), connected.login, patience);
        Ok(Self { client: connected.client, sender })
    }

    fn path(&self, key: &str) -> Result<Path, Problem> {
        // Not `from`, which would encode what is encoded already.
        let path = Path::parse(key).ok().filter(|p| p.as_ref() == key && !key.is_empty());
        path.ok_or_else(|| {
            let why = format!("{} is a name that cannot be used", self.sender.store.at(key));
            Problem::Failed { error: Error::config(why), maybe: false }
        })
    }

    /// Asks for credentials first, so that having none is told from a store that is silent.
    fn send<T, F>(
        &self,
        what: What,
        cancel: &Cancel,
        request: impl Fn(Client) -> F,
    ) -> Result<T, Problem>
    where
        T: Send + 'static,
        F: Future<Output = object_store::Result<T>> + Send + 'static,
    {
        self.sender.send(what, cancel, || {
            let (client, request) = (self.client.clone(), request(self.client.clone()));
            async move {
                let done = match signed_in(&client).await {
                    Ok(()) => request.await,
                    Err(e) => Err(e),
                };
                done.map_err(|e| Seen::new(&e))
            }
        })
    }

    fn version(&self, tag: Option<String>, generation: Option<String>) -> Result<Version, Problem> {
        let Some(mut tag) = tag else {
            let why = format!("{} does not say which version an object has", self.sender.store);
            return Err(Problem::Failed { error: Error::fatal(why), maybe: true });
        };
        // Azure leaves the quotes out in a listing.
        if self.sender.store.cloud == Cloud::Azure && !tag.starts_with('"') {
            tag = format!("{tag:?}");
        }
        let generation = generation.filter(|_| self.sender.store.cloud == Cloud::Gcs);
        Ok(Version { tag, generation })
    }

    fn object(&self, meta: ObjectMeta) -> Result<Object, Problem> {
        let version = self.version(meta.e_tag, meta.version)?;
        Ok(Object { key: meta.location.into(), size: meta.size, version })
    }

    fn page(
        &self,
        prefix: &str,
        folders: bool,
        token: Option<String>,
        cancel: &Cancel,
    ) -> Result<PaginatedListResult, Problem> {
        self.send(What::List, cancel, |client| {
            let prefix = prefix.to_owned();
            let options = PaginatedListOptions {
                delimiter: folders.then(|| "/".into()),
                page_token: token.clone(),
                ..PaginatedListOptions::default()
            };
            async move {
                let prefix = Some(prefix.as_str()).filter(|p| !p.is_empty());
                on!(&client, quick, c => c.list_paginated(prefix, options).await)
            }
        })
    }

    /// Page after page, beginning with one that is there already.
    fn rest(
        &self,
        prefix: &str,
        first: PaginatedListResult,
        cancel: &Cancel,
    ) -> Result<Vec<ObjectMeta>, Problem> {
        let mut all = first.result.objects;
        let mut token = first.page_token;
        while token.is_some() {
            let mut page = self.page(prefix, false, token, cancel)?;
            all.append(&mut page.result.objects);
            token = page.page_token;
        }
        Ok(all)
    }

    fn get_with(
        &self,
        key: &str,
        options: GetOptions,
        cancel: &Cancel,
    ) -> Result<(ObjectMeta, Attributes, Bytes), Problem> {
        let path = self.path(key)?;
        self.send(What::Read, cancel, |client| {
            let (path, options) = (path.clone(), options.clone());
            async move {
                let got = on!(&client, quick, c => c.get_opts(&path, options.clone()).await)?;
                let (meta, attributes) = (got.meta.clone(), got.attributes.clone());
                let body = if options.head { Bytes::new() } else { got.bytes().await? };
                Ok((meta, attributes, body))
            }
        })
    }
}

async fn signed_in(client: &Client) -> object_store::Result<()> {
    let result = match client {
        Client::S3(c) => c.quick.credentials().get_credential().await.map(drop),
        Client::Gcs(c) => c.quick.credentials().get_credential().await.map(drop),
        Client::Azure(c) => c.quick.credentials().get_credential().await.map(drop),
    };
    result.map_err(crate::problem::login)
}

impl Objects for Store {
    fn list(&self, prefix: &str, cancel: &Cancel) -> Result<Vec<Object>, Problem> {
        let first = self.page(prefix, false, None, cancel)?;
        let mut metas = if first.page_token.is_none() {
            first.result.objects
        } else {
            // More than one page. Folders can be listed side by side, if there are not so many
            // that listing them takes as long.
            let level = self.page(prefix, true, None, cancel)?;
            if level.page_token.is_some() || level.result.common_prefixes.len() < 2 {
                self.rest(prefix, first, cancel)?
            } else {
                let below = each(&level.result.common_prefixes, 16, |folder| {
                    let folder = format!("{folder}/");
                    let first = self.page(&folder, false, None, cancel)?;
                    self.rest(&folder, first, cancel)
                })?;
                let mut all = level.result.objects;
                below.into_iter().for_each(|mut more| all.append(&mut more));
                all
            }
        };
        // Some tools make an empty object to stand for a folder, with a `/` at its end that the
        // library removes.
        let marker = |m: &ObjectMeta| {
            let name = m.location.as_ref();
            m.size == 0 && prefix.strip_suffix('/') == Some(name)
        };
        metas.retain(|m| !marker(m));
        let mut folders: Vec<_> = metas.iter().filter(|m| m.size == 0).collect();
        if !folders.is_empty() {
            let parents: std::collections::HashSet<_> = metas
                .iter()
                .flat_map(|m| {
                    let name = m.location.as_ref();
                    name.match_indices('/').map(|(at, _)| &name[..at])
                })
                .collect();
            folders.retain(|m| parents.contains(m.location.as_ref()));
            let folders: std::collections::HashSet<_> =
                folders.iter().map(|m| m.location.clone()).collect();
            metas.retain(|m| m.size > 0 || !folders.contains(&m.location));
        }
        let mut found: Vec<_> =
            metas.into_iter().map(|m| self.object(m)).collect::<Result<_, _>>()?;
        if self.sender.store.cloud == Cloud::Azure && !prefix.is_empty() && !prefix.ends_with('/') {
            // There the library leaves out an object that has exactly this name.
            match self.head(prefix, cancel) {
                Ok(one) if found.iter().all(|o| o.key != prefix) => found.push(one.object),
                Ok(_) | Err(Problem::Missing) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(found)
    }

    fn head(&self, key: &str, cancel: &Cancel) -> Result<Found, Problem> {
        let options = GetOptions { head: true, ..GetOptions::default() };
        let (meta, attributes, _) = self.get_with(key, options, cancel)?;
        let load = attributes.get(&Attribute::Metadata(LOAD.into())).map(|v| v.to_string());
        Ok(Found { object: self.object(meta)?, load })
    }

    fn get(&self, key: &str, cancel: &Cancel) -> Result<(Bytes, Version), Problem> {
        let (meta, _, body) = self.get_with(key, GetOptions::default(), cancel)?;
        Ok((body, self.version(meta.e_tag, meta.version)?))
    }

    fn read(&self, object: &Object, range: Range<u64>, cancel: &Cancel) -> Result<Bytes, Problem> {
        // Stores refuse a range without a byte.
        let range = range.start..range.end.min(object.size);
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let options = GetOptions {
            if_match: Some(object.version.tag.clone()),
            range: Some(range.clone().into()),
            ..GetOptions::default()
        };
        let (.., body) = self.get_with(&object.key, options, cancel)?;
        if body.len() as u64 != range.end - range.start {
            let why = format!("{} sent less than asked for", self.sender.store.at(&object.key));
            return Err(Problem::Failed { error: Error::fatal(why), maybe: false });
        }
        Ok(body)
    }

    fn put(
        &self,
        key: &str,
        body: Bytes,
        when: When<'_>,
        cancel: &Cancel,
    ) -> Result<Version, Problem> {
        let path = self.path(key)?;
        let mode = match when {
            When::Always => PutMode::Overwrite,
            When::Absent => PutMode::Create,
            When::Same(v) => PutMode::Update(UpdateVersion {
                e_tag: Some(v.tag.clone()),
                version: v.generation.clone(),
            }),
        };
        let put: Result<PutResult, _> =
            self.send(What::Write, cancel, |client| {
                let (path, mode, body) = (path.clone(), mode.clone(), body.clone());
                async move {
                    on!(&client, patient, c => c.put_opts(&path, body.into(), mode.into()).await)
                }
            });
        match put {
            Ok(put) => self.version(put.e_tag, put.version),
            // It was to be replaced, and is gone.
            Err(Problem::Missing) if matches!(when, When::Same(_)) => Err(Problem::Changed),
            Err(e) => Err(e),
        }
    }

    fn begin(&self, key: &str, load: &str, cancel: &Cancel) -> Result<String, Problem> {
        let path = self.path(key)?;
        if let Client::Azure(_) = self.client {
            // There an upload is nothing but its parts, and has no id.
            return Ok(String::new());
        }
        let mut attributes = Attributes::new();
        attributes.insert(Attribute::Metadata(LOAD.into()), load.to_owned().into());
        self.send(What::Write, cancel, |client| {
            let options =
                PutMultipartOptions { attributes: attributes.clone(), ..Default::default() };
            let path = path.clone();
            async move { on!(&client, quick, c => c.create_multipart_opts(&path, options).await) }
        })
    }

    fn part(
        &self,
        key: &str,
        id: &str,
        number: usize,
        body: Bytes,
        cancel: &Cancel,
    ) -> Result<String, Problem> {
        let (path, id) = (self.path(key)?, id.to_owned());
        let part: PartId =
            self.send(What::Write, cancel, |client| {
                let (path, id, body) = (path.clone(), id.clone(), body.clone());
                async move {
                    on!(&client, patient, c => c.put_part(&path, &id, number, body.into()).await)
                }
            })?;
        Ok(part.content_id)
    }

    fn finish(&self, upload: &Upload, cancel: &Cancel) -> Result<(), Problem> {
        let (path, id) = (self.path(&upload.key)?, upload.id.clone());
        let parts: Vec<_> =
            upload.parts.iter().map(|id| PartId { content_id: id.clone() }).collect();
        self.send(What::Write, cancel, |client| {
            let (path, id, parts) = (path.clone(), id.clone(), parts.clone());
            async move {
                on!(&client, patient, c => c.complete_multipart(&path, &id, parts).await).map(drop)
            }
        })
    }

    fn give_up(&self, key: &str, id: &str, cancel: &Cancel) -> Result<(), Problem> {
        if let Client::Azure(_) = self.client {
            return Ok(());
        }
        let (path, id) = (self.path(key)?, id.to_owned());
        let done = self.send(What::GiveUp, cancel, |client| {
            let (path, id) = (path.clone(), id.clone());
            async move { on!(&client, quick, c => c.abort_multipart(&path, &id).await) }
        });
        gone(done)
    }

    fn delete(&self, key: &str, cancel: &Cancel) -> Result<(), Problem> {
        let path = self.path(key)?;
        gone(self.send(What::Delete, cancel, |client| {
            let path = path.clone();
            async move { on!(&client, quick, c => c.delete(&path).await) }
        }))
    }
}

fn gone(done: Result<(), Problem>) -> Result<(), Problem> {
    match done {
        Err(Problem::Missing) => Ok(()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{serve, Reply, Request};
    use serde_json::json;
    use std::sync::Mutex;
    use std::time::Duration;

    fn open(
        cloud: &str,
        answer: impl Fn(&Request) -> Reply + Send + Sync + 'static,
    ) -> Arc<dyn Objects> {
        let endpoint = serve(move |r| answer(&r));
        let settings = match cloud {
            "az" => {
                json!({"account": "a", "account_key": "aGk=", "endpoint": format!("{endpoint}/a")})
            }
            _ => json!({"access_key_id": "k", "secret_access_key": "s", "endpoint": endpoint}),
        };
        let mut storage = Storage::default();
        storage.add(&format!("{cloud}://b"), settings).unwrap();
        let ms = Duration::from_millis;
        let patience = Patience { first: ms(1), longest: ms(2), total: ms(100), unknown: ms(100) };
        let address = Address::parse(&format!("{cloud}://b")).unwrap();
        let stores = Stores::new(storage.into());
        let store = stores.at_with(&address, &|_| None, patience, &Cancel::default()).unwrap();
        let again = stores.at_with(&address, &|_| None, patience, &Cancel::default()).unwrap();
        assert!(Arc::ptr_eq(&store, &again), "one for all lanes");
        store
    }

    fn listing(keys: &[(&str, u64)], folders: &[&str], next: Option<&str>) -> Reply {
        let mut out = String::from("<ListBucketResult>");
        for (key, size) in keys {
            out += &format!(
                "<Contents><Key>{key}</Key><Size>{size}</Size><ETag>\"1\"</ETag>\
                 <LastModified>2024-01-01T00:00:00Z</LastModified></Contents>"
            );
        }
        for folder in folders {
            out += &format!("<CommonPrefixes><Prefix>{folder}</Prefix></CommonPrefixes>");
        }
        if let Some(next) = next {
            out += &format!("<NextContinuationToken>{next}</NextContinuationToken>");
        }
        Reply::new(200, out + "</ListBucketResult>")
    }

    fn keys(store: &dyn Objects, prefix: &str) -> Vec<String> {
        let mut keys: Vec<_> =
            store.list(prefix, &Cancel::default()).unwrap().into_iter().map(|o| o.key).collect();
        keys.sort();
        keys
    }

    #[test]
    fn a_long_listing_is_read_folder_by_folder_or_page_by_page() {
        let store = open("s3", |r| {
            let has = |part: &str| r.target.contains(part);
            match () {
                _ if has("continuation-token=2") => listing(&[("t/a/2", 1)], &[], None),
                _ if has("prefix=t%2Fa%2F") => listing(&[("t/a/1", 1)], &[], Some("2")),
                _ if has("prefix=t%2Fb%2F") => listing(&[("t/b/1", 1)], &[], None),
                _ if has("delimiter") => listing(&[("t/x", 1)], &["t/a/", "t/b/"], None),
                _ => listing(&[("t/a/1", 1)], &[], Some("never asked for")),
            }
        });
        assert_eq!(keys(&*store, "t/"), ["t/a/1", "t/a/2", "t/b/1", "t/x"]);

        let store = open("s3", |r| match r.target.contains("continuation-token=next") {
            true => listing(&[("t/2", 1)], &[], None),
            false => listing(&[("t/1", 1)], &[], Some("next")),
        });
        assert_eq!(keys(&*store, "t/"), ["t/1", "t/2"]);
    }

    #[test]
    fn objects_that_stand_for_folders_are_left_out() {
        let store = open("s3", |_| {
            let all = [("t/", 0), ("t/day=1/", 0), ("t/day=1/x", 5), ("t/empty", 0)];
            listing(&all, &[], None)
        });
        assert_eq!(keys(&*store, "t/"), ["t/day=1/x", "t/empty"]);
    }

    #[test]
    fn an_upload_is_made_of_requests_without_conditions() {
        let log = Arc::new(Mutex::new(vec![]));
        let seen = log.clone();
        let store = open("s3", move |r| {
            seen.lock().unwrap().push(r.clone());
            match (r.method.as_str(), r.target.contains("uploadId")) {
                ("POST", false) => Reply::new(200, "<InitiateMultipartUploadResult><UploadId>7</UploadId></InitiateMultipartUploadResult>"),
                ("PUT", true) => Reply::new(200, "").with("etag", "\"part\""),
                ("POST", true) => Reply::new(
                    200,
                    "<CompleteMultipartUploadResult><ETag>\"all\"</ETag></CompleteMultipartUploadResult>",
                ),
                _ => Reply::new(204, ""),
            }
        });
        let c = &Cancel::default();
        let id = store.begin("x y", "load 1", c).unwrap();
        assert_eq!(id, "7");
        let part = store.part("x y", &id, 0, Bytes::from_static(b"b"), c).unwrap();
        store.finish(&Upload { key: "x y".into(), id: id.clone(), parts: vec![part] }, c).unwrap();
        store.give_up("x y", &id, c).unwrap();
        store.delete("x y", c).unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.len(), 5);
        assert_eq!(log[0].header("x-amz-meta-elver-load"), "load 1");
        assert!(log.iter().all(|r| r.headers.keys().all(|h| !h.starts_with("if-"))));
    }

    #[test]
    fn what_is_gone_need_not_be_deleted() {
        let c = &Cancel::default();
        let store = open("s3", |_| Reply::new(404, "<Error><Code>NoSuchUpload</Code></Error>"));
        store.give_up("x", "7", c).unwrap();
        store.delete("x", c).unwrap();
        let upload = Upload { key: "x".into(), id: "7".into(), parts: vec!["\"1\"".into()] };
        assert!(matches!(store.finish(&upload, c), Err(Problem::Missing)));
        let version = Version { tag: "\"1\"".into(), generation: None };
        let replaced = store.put("x", Bytes::new(), When::Same(&version), c);
        assert!(matches!(replaced, Err(Problem::Changed)), "{replaced:?}");
        for name in ["", "a//b", "a/", "/a"] {
            let Err(Problem::Failed { error, .. }) = store.head(name, c) else { panic!("{name}") };
            assert!(error.message.contains("is a name that cannot be used"), "{error}");
        }
    }

    #[test]
    fn half_a_range_and_a_store_without_versions_are_refused() {
        let c = &Cancel::default();
        let version = Version { tag: "\"1\"".into(), generation: None };
        let object = Object { key: "x".into(), size: 9, version };
        let store = open("s3", |_| {
            Reply::new(206, "ab")
                .with("etag", "\"1\"")
                .with("content-range", "bytes 0-1/2")
                .with("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT")
        });
        let short = store.read(&object, 0..9, c);
        assert!(matches!(short, Err(Problem::Failed { .. })), "{short:?}");
        let store = open("s3", |_| Reply::new(200, ""));
        assert!(matches!(
            store.put("x", Bytes::new(), When::Always, c),
            Err(Problem::Failed { .. })
        ));
    }

    /// Azure has no id for an upload, and leaves out an object that has just the name asked for.
    #[test]
    fn azure_is_a_little_different() {
        let c = &Cancel::default();
        let store = open("az", |r| match r.method.as_str() {
            "GET" => Reply::new(200, "<EnumerationResults><Blobs></Blobs></EnumerationResults>"),
            _ => Reply::new(200, "")
                .with("etag", "\"1\"")
                .with("content-length", "3")
                .with("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
        });
        assert_eq!(store.begin("x", "load", c).unwrap(), "");
        store.give_up("x", "", c).unwrap();
        assert_eq!(keys(&*store, "x"), ["x"]);
        assert_eq!(keys(&*store, "x/"), [""; 0]);
    }
}
