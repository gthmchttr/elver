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
    Attribute, Attributes, GetOptions, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutResult, UpdateVersion,
};
use serde_json::Value;
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// The name under which [`Objects::begin`] keeps the load.
const LOAD: &str = "elver-load";

type Opened = (Address, Value, Arc<Store>);

/// Every store a connector uses, each opened once.
pub struct Stores {
    storage: Arc<Storage>,
    open: Mutex<Vec<Opened>>,
}

impl Stores {
    /// `storage` is what [`Config`](elver_sdk::Config) has.
    pub fn new(storage: Arc<Storage>) -> Self {
        Self { storage, open: Mutex::default() }
    }

    /// The bucket of this address, or the file of a web address. Finds credentials but sends nothing to it yet.
    pub fn at(&self, address: &Address, cancel: &Cancel) -> Done<Arc<dyn Objects>> {
        self.at_with(address, &|name| std::env::var(name).ok(), Patience::default(), cancel)
    }

    fn at_with(
        &self,
        address: &Address,
        env: Env<'_>,
        patience: Patience,
        cancel: &Cancel,
    ) -> Done<Arc<dyn Objects>> {
        if address.cloud == Cloud::Web {
            return Ok(Arc::new(Web::open(&self.storage, address)?));
        }
        let (bucket, settings) = (address.store(), self.storage.of(address));
        let mut open = self.open.lock().unwrap();
        if let Some((.., store)) = open.iter().find(|(b, s, _)| *b == bucket && s == settings) {
            return Ok(store.clone());
        }
        let store = Arc::new(Store::open(&bucket, settings, env, patience, cancel)?);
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
                let got = on!(&client, quick, c => c.get_opts(&path, options).await)?;
                Ok((got.meta.clone(), got.attributes.clone(), got.bytes().await?))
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
        metas.into_iter().map(|m| self.object(m)).collect()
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

    fn read(
        &self,
        object: &Object,
        range: Range<u64>,
        cancel: &Cancel,
    ) -> Result<Bytes, Problem> {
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
        let put: Result<PutResult, _> = self.send(What::Write, cancel, |client| {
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
        let part: PartId = self.send(What::Write, cancel, |client| {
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

    fn kill(&self, key: &str, id: &str, cancel: &Cancel) -> Result<(), Problem> {
        if let Client::Azure(_) = self.client {
            // Writing an object throws away all parts that were sent for one of that name.
            self.put(key, Bytes::new(), When::Always, cancel)?;
            return self.delete(key, cancel);
        }
        self.give_up(key, id, cancel)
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
