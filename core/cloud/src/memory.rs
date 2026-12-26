//! A store in memory for tests, and a [`Client`] through which everything goes wrong with any store:
//! requests and answers are lost or late, and the process ends.

use crate::objects::{Found, Object, Objects, Upload, Version, When};
use crate::Problem;
use bytes::Bytes;
use elver_sdk::{Cancel, Error, ErrorClass};
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// How stores differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Quirks {
    /// Finishing an upload again says that it worked, in place of that there is none.
    pub finish_again: bool,
    /// As on Azure: an upload cannot be given up, objects do not know their load, and writing an
    /// object throws away all unfinished uploads of that name.
    pub azure: bool,
    /// The version only depends on the content, as on S3.
    pub same_tag: bool,
    /// Conditions are ignored, as by some servers that claim to be like S3.
    pub careless: bool,
}

#[derive(Debug, Clone)]
struct Stored {
    body: Bytes,
    tag: String,
    load: Option<String>,
}

#[derive(Debug, Clone)]
struct Begun {
    key: String,
    load: String,
    parts: BTreeMap<usize, (String, Bytes)>,
}

#[derive(Debug, Default)]
struct World {
    objects: BTreeMap<String, Stored>,
    begun: BTreeMap<String, Begun>,
    finished: Vec<String>,
    count: u64,
}

/// One bucket. Itself it makes no mistakes.
#[derive(Debug, Default)]
pub struct Memory {
    pub quirks: Quirks,
    world: Mutex<World>,
    calls: AtomicU64,
}

/// A request that changes something.
#[derive(Debug, Clone)]
enum Request {
    Put { key: String, body: Bytes, when: Condition },
    Begin { key: String, load: String },
    Part { key: String, id: String, number: usize, body: Bytes },
    Finish(Upload),
    GiveUp { key: String, id: String },
    Kill { key: String, id: String },
    Delete { key: String },
}

#[derive(Debug, Clone)]
enum Condition {
    Always,
    Absent,
    Same(Version),
}

impl Memory {
    pub fn new(quirks: Quirks) -> Self {
        Self { quirks, ..Self::default() }
    }

    /// How many requests were made.
    pub fn calls(&self) -> u64 {
        self.calls.load(SeqCst)
    }

    /// All objects by name.
    pub fn objects(&self) -> BTreeMap<String, Bytes> {
        let world = self.world.lock().unwrap();
        world.objects.iter().map(|(key, o)| (key.clone(), o.body.clone())).collect()
    }

    /// How many uploads are neither finished nor given up.
    pub fn unfinished(&self) -> usize {
        self.world.lock().unwrap().begun.len()
    }

    /// Forgets all unfinished uploads, as stores do after some days.
    pub fn expire(&self) {
        self.world.lock().unwrap().begun.clear();
    }

    fn call(&self, cancel: &Cancel) -> Result<(), Problem> {
        self.calls.fetch_add(1, SeqCst);
        cancel.check().map_err(|error| Problem::Failed { error, maybe: false })
    }

    /// What is done, and the id, part or version that it is answered with.
    fn apply(&self, request: Request) -> Result<String, Problem> {
        let quirks = self.quirks;
        let mut world = self.world.lock().unwrap();
        world.count += 1;
        let number = world.count;
        let tag = |body: &Bytes| {
            let mut hash = DefaultHasher::new();
            body.hash(&mut hash);
            if !quirks.same_tag {
                number.hash(&mut hash);
            }
            format!("\"{:016x}\"", hash.finish())
        };
        let store = |world: &mut World, key: String, body: Bytes, load: Option<String>| {
            if quirks.azure {
                world.begun.retain(|_, b| b.key != key);
            }
            let load = load.filter(|_| !quirks.azure);
            let tag = tag(&body);
            world.objects.insert(key, Stored { body, tag: tag.clone(), load });
            Ok(tag)
        };
        match request {
            Request::Put { key, body, when } => {
                let now = world.objects.get(&key).map(|o| &o.tag);
                let met = match &when {
                    Condition::Always => true,
                    Condition::Absent => now.is_none(),
                    Condition::Same(v) => now == Some(&v.tag),
                };
                if !met && !quirks.careless {
                    return Err(Problem::Changed);
                }
                store(&mut world, key, body, None)
            }
            Request::Begin { key, load } => {
                let id = format!("upload-{number}");
                world.begun.insert(id.clone(), Begun { key, load, parts: BTreeMap::new() });
                Ok(id)
            }
            Request::Part { id, number: at, body, .. } => {
                let upload = world.begun.get_mut(&id).ok_or(Problem::Missing)?;
                let part = format!("part-{number}");
                upload.parts.insert(at, (part.clone(), body));
                Ok(part)
            }
            Request::Finish(upload) => {
                if quirks.finish_again && world.finished.contains(&upload.id) {
                    return Ok(String::new());
                }
                let begun = world.begun.get(&upload.id).ok_or(Problem::Missing)?;
                let sent = begun.parts.values();
                if !sent.clone().map(|(id, _)| id).eq(&upload.parts) || begun.key != upload.key {
                    return Err(Problem::Missing);
                }
                let body: Vec<u8> = sent.flat_map(|(_, b)| b.iter().copied()).collect();
                let load = begun.load.clone();
                world.begun.remove(&upload.id);
                world.finished.push(upload.id);
                store(&mut world, upload.key, body.into(), Some(load))
            }
            Request::GiveUp { id, .. } => {
                if !quirks.azure {
                    world.begun.remove(&id);
                }
                Ok(String::new())
            }
            Request::Kill { key, id } => {
                if quirks.azure {
                    store(&mut world, key.clone(), Bytes::new(), None)?;
                    world.objects.remove(&key);
                }
                world.begun.remove(&id);
                Ok(String::new())
            }
            Request::Delete { key } => {
                world.objects.remove(&key);
                Ok(String::new())
            }
        }
    }

    fn found(&self, key: &str) -> Result<(Stored, Found), Problem> {
        let world = self.world.lock().unwrap();
        let stored = world.objects.get(key).ok_or(Problem::Missing)?.clone();
        let version = version(stored.tag.clone());
        let object = Object { key: key.into(), size: stored.body.len() as u64, version };
        let load = stored.load.clone();
        Ok((stored, Found { object, load }))
    }
}

fn version(tag: String) -> Version {
    Version { tag, generation: None }
}

/// The calls that change something become a [`Request`], which `$send` takes.
macro_rules! changes {
    ($send:ident) => {
        fn put(
            &self,
            key: &str,
            body: Bytes,
            when: When<'_>,
            cancel: &Cancel,
        ) -> Result<Version, Problem> {
            let when = match when {
                When::Always => Condition::Always,
                When::Absent => Condition::Absent,
                When::Same(v) => Condition::Same(v.clone()),
            };
            self.$send(Request::Put { key: key.into(), body, when }, cancel).map(Answer::version)
        }
        fn begin(&self, key: &str, load: &str, cancel: &Cancel) -> Result<String, Problem> {
            self.$send(Request::Begin { key: key.into(), load: load.into() }, cancel).map(Answer::text)
        }
        fn part(
            &self,
            key: &str,
            id: &str,
            number: usize,
            body: Bytes,
            cancel: &Cancel,
        ) -> Result<String, Problem> {
            self.$send(Request::Part { key: key.into(), id: id.into(), number, body }, cancel).map(Answer::text)
        }
        fn finish(&self, upload: &Upload, cancel: &Cancel) -> Result<(), Problem> {
            self.$send(Request::Finish(upload.clone()), cancel).map(drop)
        }
        fn give_up(&self, key: &str, id: &str, cancel: &Cancel) -> Result<(), Problem> {
            self.$send(Request::GiveUp { key: key.into(), id: id.into() }, cancel).map(drop)
        }
        fn kill(&self, key: &str, id: &str, cancel: &Cancel) -> Result<(), Problem> {
            self.$send(Request::Kill { key: key.into(), id: id.into() }, cancel).map(drop)
        }
        fn delete(&self, key: &str, cancel: &Cancel) -> Result<(), Problem> {
            self.$send(Request::Delete { key: key.into() }, cancel).map(drop)
        }
    };
}

impl Memory {
    fn change(&self, request: Request, cancel: &Cancel) -> Result<Answer, Problem> {
        self.call(cancel)?;
        let writes = matches!(request, Request::Put { .. });
        let answer = self.apply(request)?;
        Ok(if writes { Answer::Version(version(answer)) } else { Answer::Text(answer) })
    }
}

impl Objects for Memory {
    fn list(&self, prefix: &str, cancel: &Cancel) -> Result<Vec<Object>, Problem> {
        self.call(cancel)?;
        let keys: Vec<_> =
            self.objects().into_keys().filter(|key| key.starts_with(prefix)).collect();
        keys.iter().map(|key| Ok(self.found(key)?.1.object)).collect()
    }
    fn head(&self, key: &str, cancel: &Cancel) -> Result<Found, Problem> {
        self.call(cancel)?;
        Ok(self.found(key)?.1)
    }
    fn get(&self, key: &str, cancel: &Cancel) -> Result<(Bytes, Version), Problem> {
        self.call(cancel)?;
        let (stored, found) = self.found(key)?;
        Ok((stored.body, found.object.version))
    }
    fn read(
        &self,
        object: &Object,
        range: Range<u64>,
        cancel: &Cancel,
    ) -> Result<Bytes, Problem> {
        self.call(cancel)?;
        let (stored, found) = self.found(&object.key)?;
        if found.object.version != object.version {
            return Err(Problem::Changed);
        }
        let end = range.end.min(object.size) as usize;
        Ok(stored.body.slice((range.start as usize).min(end)..end))
    }
    changes!(change);
}

/// The way to a store, on which requests can stay for long.
pub struct Network {
    pub store: Arc<dyn Objects>,
    late: Mutex<Vec<Request>>,
}

impl Network {
    pub fn new(store: Arc<dyn Objects>) -> Self {
        Self { store, late: Mutex::default() }
    }

    /// Lets one of the late requests arrive. `false` if there is none.
    pub fn arrive(&self, pick: u64) -> bool {
        let request = {
            let mut late = self.late.lock().unwrap();
            let count = late.len() as u64;
            if count == 0 {
                return false;
            }
            late.swap_remove((pick % count) as usize)
        };
        let _ = self.send(request, &Cancel::default());
        true
    }

    fn send(&self, request: Request, cancel: &Cancel) -> Result<Answer, Problem> {
        let store = &self.store;
        let text = Answer::Text;
        match request {
            Request::Put { key, body, when } => {
                let when = match &when {
                    Condition::Always => When::Always,
                    Condition::Absent => When::Absent,
                    Condition::Same(v) => When::Same(v),
                };
                store.put(&key, body, when, cancel).map(Answer::Version)
            }
            Request::Begin { key, load } => store.begin(&key, &load, cancel).map(text),
            Request::Part { key, id, number, body } => {
                store.part(&key, &id, number, body, cancel).map(text)
            }
            Request::Finish(upload) => store.finish(&upload, cancel).map(|()| Answer::Done),
            Request::GiveUp { key, id } => {
                store.give_up(&key, &id, cancel).map(|()| Answer::Done)
            }
            Request::Kill { key, id } => store.kill(&key, &id, cancel).map(|()| Answer::Done),
            Request::Delete { key } => store.delete(&key, cancel).map(|()| Answer::Done),
        }
    }
}

enum Answer {
    Version(Version),
    Text(String),
    Done,
}

impl Answer {
    fn text(self) -> String {
        match self {
            Self::Text(text) => text,
            _ => unreachable!("the store answers what was asked"),
        }
    }
    fn version(self) -> Version {
        match self {
            Self::Version(version) => version,
            _ => unreachable!("the store answers what was asked"),
        }
    }
}

/// What happens to one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    Fine,
    /// The process ends before the request is sent.
    CrashBefore,
    /// It ends after the store has done it.
    CrashAfter,
    /// It ends, and the request arrives some time later.
    CrashLate,
    /// The answer is lost, and it is sent again.
    AnswerLost,
    /// It seems lost, is sent again, and arrives some time later as well.
    Late,
    /// The store asks to slow down for so long that the request fails.
    Busy,
    /// The answer is lost, and so are those to all further tries.
    NoAnswer,
}

type Decide = dyn Fn(bool) -> Fate + Send + Sync;

/// One process that uses the store.
pub struct Client {
    pub network: Arc<Network>,
    /// Decides about each request, and is told whether it changes something.
    fate: Box<Decide>,
    dead: AtomicBool,
}

impl Client {
    pub fn new(
        network: Arc<Network>,
        fate: impl Fn(bool) -> Fate + Send + Sync + 'static,
    ) -> Self {
        Self { network, fate: Box::new(fate), dead: AtomicBool::new(false) }
    }

    /// Whether the process has ended. Nothing it still tries reaches the store.
    pub fn dead(&self) -> bool {
        self.dead.load(SeqCst)
    }

    fn die<T>(&self) -> Result<T, Problem> {
        self.dead.store(true, SeqCst);
        Err(Problem::Failed { error: Error::fatal("the process has ended"), maybe: true })
    }

    /// For requests that change nothing, being lost and being late make no difference.
    fn look(&self) -> Result<(), Problem> {
        if self.dead() {
            return self.die();
        }
        match (self.fate)(false) {
            Fate::CrashBefore | Fate::CrashAfter | Fate::CrashLate => self.die(),
            Fate::Busy | Fate::NoAnswer => Err(busy(false)),
            _ => Ok(()),
        }
    }

    fn send(&self, request: Request, cancel: &Cancel) -> Result<Answer, Problem> {
        // An earlier try may have done it.
        let mut maybe = false;
        loop {
            if self.dead() {
                return self.die();
            }
            let late = || self.network.late.lock().unwrap().push(request.clone());
            match (self.fate)(true) {
                Fate::Fine => return self.network.send(request, cancel),
                Fate::CrashBefore => return self.die(),
                Fate::CrashAfter => {
                    let _ = self.network.send(request, cancel);
                    return self.die();
                }
                Fate::CrashLate => {
                    late();
                    return self.die();
                }
                Fate::AnswerLost => drop(self.network.send(request.clone(), cancel)),
                Fate::Late => late(),
                Fate::Busy => return Err(busy(maybe)),
                Fate::NoAnswer => {
                    late();
                    return Err(busy(true));
                }
            }
            maybe = true;
        }
    }
}

fn busy(maybe: bool) -> Problem {
    Problem::Failed { error: Error::new(ErrorClass::Transient, "the store is busy"), maybe }
}

impl Objects for Client {
    fn list(&self, prefix: &str, cancel: &Cancel) -> Result<Vec<Object>, Problem> {
        self.look()?;
        self.network.store.list(prefix, cancel)
    }
    fn head(&self, key: &str, cancel: &Cancel) -> Result<Found, Problem> {
        self.look()?;
        self.network.store.head(key, cancel)
    }
    fn get(&self, key: &str, cancel: &Cancel) -> Result<(Bytes, Version), Problem> {
        self.look()?;
        self.network.store.get(key, cancel)
    }
    fn read(
        &self,
        object: &Object,
        range: Range<u64>,
        cancel: &Cancel,
    ) -> Result<Bytes, Problem> {
        self.look()?;
        self.network.store.read(object, range, cancel)
    }
    changes!(send);
}
