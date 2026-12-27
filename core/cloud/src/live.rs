//! The same tests on real servers: RustFS, MinIO, Azurite, the local R2 of Cloudflare and Google's
//! test bench. `ELVER_TEST_CLOUD` has the `storage` section for them, as JSON, and every address in
//! it is tested. See `tools/cloud_service.py`.

use crate::commit::histories::{history_on, Dice};
use crate::commit::{random, Options};
use crate::parallel::{each, heads};
use crate::request::Patience;
use crate::testing::{forward, proxy, serve, Log, Reply, Request, Way};
use crate::*;
use bytes::Bytes;
use elver_sdk::protocol::CommitReceipt;
use elver_sdk::{Cancel, ErrorClass};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Server {
    address: Address,
    settings: Value,
}

fn servers() -> Vec<Server> {
    let Ok(text) = std::env::var("ELVER_TEST_CLOUD") else {
        eprintln!("skipped, as ELVER_TEST_CLOUD is not set");
        return vec![];
    };
    let all: BTreeMap<String, Value> = serde_json::from_str(&text).unwrap();
    let server = |(address, mut settings): (String, Value)| {
        let address = Address::parse(&address).unwrap();
        if address.cloud == Cloud::Gcs {
            settings["endpoint"] = google(settings["endpoint"].as_str().unwrap()).into();
        }
        Server { address, settings }
    };
    all.into_iter().map(server).collect()
}

fn patience() -> Patience {
    let ms = Duration::from_millis;
    Patience { first: ms(20), longest: ms(500), total: ms(20_000), unknown: ms(5_000) }
}

impl Server {
    fn open(&self) -> Arc<dyn Objects> {
        self.open_at(self.settings["endpoint"].as_str().unwrap())
    }

    fn open_at(&self, endpoint: &str) -> Arc<dyn Objects> {
        let mut settings = self.settings.clone();
        settings["endpoint"] = endpoint.into();
        let mut storage = Storage::default();
        storage.add(&self.address.store().to_string(), settings).unwrap();
        let stores = Stores::new(storage.into());
        stores.at_with(&self.address, &|_| None, patience(), &Cancel::default()).unwrap()
    }

    /// The same store behind a line that breaks.
    fn behind(
        &self,
        way: impl Fn(&Request) -> Way + Send + Sync + 'static,
    ) -> (Arc<dyn Objects>, Log) {
        let endpoint = self.settings["endpoint"].as_str().unwrap();
        let (front, log) = proxy(endpoint, way);
        let path = endpoint.splitn(4, '/').nth(3).unwrap_or_default();
        (self.open_at(format!("{front}/{path}").trim_end_matches('/')), log)
    }
}

fn folder() -> String {
    format!("elver-test-{:016x}/", random())
}

fn rounds() -> u64 {
    std::env::var("ELVER_TEST_CLOUD_ROUNDS").ok().and_then(|n| n.parse().ok()).unwrap_or(10)
}

#[test]
fn stores_do_what_is_asked() {
    for server in servers() {
        eprintln!("{}", server.address);
        let store = server.open();
        let cancel = Cancel::default();
        let c = &cancel;
        let at = folder();
        let key = |name: &str| format!("{at}{name}");
        let missing = |r: Result<(), Problem>| assert!(matches!(r, Err(Problem::Missing)), "{r:?}");
        let changed = |r: Result<(), Problem>| assert!(matches!(r, Err(Problem::Changed)), "{r:?}");

        assert_eq!(store.list(&at, c).unwrap(), []);
        missing(store.head(&key("a"), c).map(drop));
        missing(store.get(&key("a"), c).map(drop));
        store.delete(&key("a"), c).unwrap();

        // Conditions.
        let put = |name: &str, body: &'static [u8], when: When<'_>| {
            store.put(&key(name), Bytes::from_static(body), when, c)
        };
        changed(put("a", b"0", When::Same(&other_version())).map(drop));
        let first = put("a", b"0123456789", When::Absent).unwrap();
        changed(put("a", b"x", When::Absent).map(drop));
        assert_eq!(
            store.get(&key("a"), c).unwrap(),
            (Bytes::from_static(b"0123456789"), first.clone())
        );
        let second = put("a", b"abcdefghij", When::Same(&first)).unwrap();
        changed(put("a", b"x", When::Same(&first)).map(drop));
        assert_ne!(first, second);

        // Reading.
        let object = store.head(&key("a"), c).unwrap().object;
        assert_eq!((object.size, &object.version), (10, &second));
        let read = |object: &Object, range| store.read(object, range, c);
        assert_eq!(read(&object, 2..5).unwrap(), "cde");
        assert_eq!(read(&object, 8..99).unwrap(), "ij");
        assert_eq!(read(&object, 5..5).unwrap(), "");
        let listed = store.list(&at, c).unwrap().remove(0);
        assert_eq!((listed.size, &listed.version.tag), (10, &object.version.tag));
        assert_eq!(read(&listed, 0..1).unwrap(), "a");
        put("a", b"new", When::Always).unwrap();
        changed(read(&object, 2..5).map(drop));
        changed(read(&listed, 2..5).map(drop));

        // Uploads: with several parts, out of order, and without any.
        let large = Bytes::from(vec![7; 5 << 20]);
        let id = store.begin(&key("up"), "load 1", c).unwrap();
        let last = store.part(&key("up"), &id, 1, Bytes::from_static(b"end"), c).unwrap();
        let begin = store.part(&key("up"), &id, 0, large.clone(), c).unwrap();
        missing(store.head(&key("up"), c).map(drop));
        assert_eq!(store.list(&key("up"), c).unwrap(), []);
        let upload = Upload { key: key("up"), id, parts: vec![begin, last] };
        store.finish(&upload, c).unwrap();
        let found = store.head(&key("up"), c).unwrap();
        assert_eq!(found.object.size, (5 << 20) + 3);
        assert_eq!(read(&found.object, 5 << 20..(5 << 20) + 3).unwrap(), "end");
        let keeps = server.address.cloud != Cloud::Azure;
        assert_eq!(found.load, keeps.then(|| "load 1".into()));
        // A second time it says one of these, and nothing changes.
        let again = store.finish(&upload, c);
        assert!(matches!(again, Ok(()) | Err(Problem::Missing)), "{again:?}");
        assert_eq!(store.head(&key("up"), c).unwrap().object.size, (5 << 20) + 3);
        store.give_up(&upload.key, &upload.id, c).unwrap();

        let id = store.begin(&key("empty"), "load 2", c).unwrap();
        store.finish(&Upload { key: key("empty"), id, parts: vec![] }, c).unwrap();
        assert_eq!(store.head(&key("empty"), c).unwrap().object.size, 0);

        let id = store.begin(&key("gone"), "load 3", c).unwrap();
        let part = store.part(&key("gone"), &id, 0, Bytes::from_static(b"x"), c).unwrap();
        store.give_up(&key("gone"), &id, c).unwrap();
        if keeps {
            missing(store.finish(&Upload { key: key("gone"), id, parts: vec![part] }, c));
        }
        // An upload that takes the place of an object.
        let id = store.begin(&key("a"), "load 4", c).unwrap();
        let part = store.part(&key("a"), &id, 0, Bytes::from_static(b"upload"), c).unwrap();
        assert_eq!(store.get(&key("a"), c).unwrap().0, "new");
        store.finish(&Upload { key: key("a"), id, parts: vec![part] }, c).unwrap();
        assert_eq!(store.get(&key("a"), c).unwrap().0, "upload");

        // Names, and a folder of its own for each.
        let names = ["day=2024-01-01/x y.csv", "a%20b", "ü/日本", "plus+&'(1)", "a#b", "x~y@z:1"];
        for name in names {
            put(name, b"x", When::Absent).unwrap_or_else(|e| panic!("{name}: {e}"));
            let one = store.list(&key(name), c).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(one.len(), 1, "{name}");
            assert_eq!(one[0].key, key(name));
            assert_eq!(read(&one[0], 0..1).unwrap(), "x", "{name}");
        }

        // More than one page.
        let many: Vec<_> = (0..1100).map(|i| key(&format!("many/{}/{i:04}", i % 3))).collect();
        each(&many, 32, |k| store.put(k, Bytes::new(), When::Always, c)).unwrap();
        let mut found: Vec<_> =
            store.list(&key("many/"), c).unwrap().into_iter().map(|o| o.key).collect();
        found.sort();
        let mut expected = many.clone();
        expected.sort();
        assert_eq!(found, expected);
        assert!(heads(&*store, &many, c).unwrap().iter().all(Option::is_some));

        let all = store.list(&at, c).unwrap();
        each(&all, 32, |o| store.delete(&o.key, c)).unwrap();
        assert_eq!(store.list(&at, c).unwrap(), []);
    }
}

fn other_version() -> Version {
    let tag = "\"d41d8cd98f00b204e9800998ecf8427e\"".into();
    Version { tag, generation: Some("12345".into()) }
}

/// The one thing that everything depends on.
#[test]
fn one_of_many_writers_wins() {
    for server in servers() {
        let (store, at, cancel) = (server.open(), folder(), Cancel::default());
        for round in 0..20 {
            let key = format!("{at}race-{round}");
            let race = |when: When<'_>| {
                let writers: Vec<usize> = (0..16).collect();
                let results = each(&writers, 16, |i| {
                    let body = format!("{i} {}", random());
                    let done = store.put(&key, body.clone().into(), when, &cancel);
                    Ok::<_, ()>(done.map(|v| (body, v)))
                });
                let mut results: Vec<_> = results.unwrap().into_iter().enumerate().collect();
                results.retain(|(_, r)| !matches!(r, Err(Problem::Changed)));
                let [(_, Ok((written, version)))] = &results[..] else { panic!("{results:?}") };
                let (body, now) = store.get(&key, &cancel).unwrap();
                assert_eq!((body, &now), (Bytes::from(written.clone()), version));
                now
            };
            let first = race(When::Absent);
            race(When::Same(&first));
            store.delete(&key, &cancel).unwrap();
        }
    }
}

#[test]
fn wrong_credentials_and_buckets_are_explained() {
    for server in servers() {
        let cancel = Cancel::default();
        let mut wrong =
            Server { address: server.address.clone(), settings: server.settings.clone() };
        for name in ["secret_access_key", "account_key"] {
            if wrong.settings.get(name).is_some() {
                // Azure wants base64.
                wrong.settings[name] = "aHVudGVyMg==".into();
                let error = |r: Result<(), Problem>| match r {
                    Err(Problem::Failed { error, .. }) => error,
                    other => panic!("{other:?}"),
                };
                let store = wrong.open();
                for e in [
                    error(store.list("x/", &cancel).map(drop)),
                    error(store.get("x", &cancel).map(drop)),
                    error(store.put("x", Bytes::new(), When::Always, &cancel).map(drop)),
                ] {
                    eprintln!("{}", e.message);
                    assert_eq!(e.class, ErrorClass::Config, "{e}");
                    assert!(e.message.contains("credentials"), "{e}");
                    assert!(e.message.contains("from `storage`"), "{e}");
                    assert!(!e.message.contains("aHVud"));
                }
            }
        }
        let address = Address { bucket: "elver-no-such-bucket".into(), ..server.address.clone() };
        let store = Server { address, settings: server.settings.clone() }.open();
        for e in [
            store.list("x/", &cancel).map(drop).unwrap_err(),
            store.put("x", Bytes::new(), When::Absent, &cancel).map(drop).unwrap_err(),
        ] {
            let Problem::Failed { error, .. } = &e else { panic!("{e:?}") };
            eprintln!("{}", error.message);
            assert!(error.message.contains("does not exist"), "{error}");
        }
    }
}

/// Crashes, late requests and runs that take over from each other, decided by us.
#[test]
fn histories_end_well_on_real_servers() {
    for server in servers() {
        let (store, at) = (server.open(), folder());
        let bad = Mutex::new(vec![]);
        let seeds: Vec<u64> = (0..rounds()).collect();
        let _ = each(&seeds, 4, |seed| {
            let dice = Dice(seed * 7919 + 1);
            let done =
                history_on(store.clone(), &format!("{at}{seed}/"), dice, None, 0, &|_| {}, true);
            done.map_err(|e| bad.lock().unwrap().push((*seed, e)))
        });
        let bad = bad.into_inner().unwrap();
        assert!(bad.is_empty(), "{}: {bad:?}", server.address);
    }
}

/// The same with connections that really break, and no condition where stores may ignore it.
#[test]
fn histories_end_well_on_a_bad_line() {
    for server in servers() {
        let dice = Mutex::new(Dice(42));
        let (store, log) = server.behind(move |_| match dice.lock().unwrap().below(1000) {
            0..20 => Way::CutBefore,
            20..50 => Way::CutAfter,
            50..70 => Way::Late,
            70..90 => Way::Busy,
            90..100 => Way::Slow,
            _ => Way::Fine,
        });
        let at = folder();
        let bad = Mutex::new(vec![]);
        let seeds: Vec<u64> = (0..rounds()).collect();
        let _ = each(&seeds, 4, |seed| {
            let dice = Dice(seed * 104_729 + 1);
            let done =
                history_on(store.clone(), &format!("{at}{seed}/"), dice, None, 0, &|_| {}, false);
            done.map_err(|e| bad.lock().unwrap().push((*seed, e)))
        });
        let bad = bad.into_inner().unwrap();
        assert!(bad.is_empty(), "{}: {bad:?}", server.address);
        check_conditions(&log);
    }
}

/// Some stores silently ignore conditions on these, so nothing may depend on them.
fn check_conditions(log: &Log) {
    let log = log.lock().unwrap();
    // Azure and Google take several deletes in the body of one request.
    let batch =
        |r: &&Request| r.target.contains("comp=batch") || r.target.ends_with("/batch/storage/v1");
    let conditional = |r: &&Request| {
        let body = String::from_utf8_lossy(&r.body).to_ascii_lowercase();
        r.headers.keys().any(|h| h.starts_with("if-") || h.contains("generation-match"))
            || (batch(r) && (body.contains("\nif-") || body.contains("generationmatch")))
    };
    let finishes = |r: &&Request| {
        (r.method == "POST" && r.target.contains("uploadId="))
            || (r.method == "PUT" && r.target.contains("comp=blocklist"))
    };
    let deletes = |r: &&Request| r.method == "DELETE" || batch(r);
    assert!(log.iter().filter(finishes).count() > 0 && log.iter().filter(deletes).count() > 0);
    let wrong = log.iter().filter(|r| finishes(r) || deletes(r)).find(conditional);
    assert!(wrong.is_none(), "{wrong:?}");
    // And everywhere else the only objects with conditional writes are states and probes.
    let writes = log.iter().filter(|r| r.method == "PUT").filter(conditional);
    for r in writes {
        let target = unescaped(&r.target);
        assert!(target.contains("/state") || target.contains("/probe-"), "{target}");
    }
}

/// Loads that run at the same time, with real clocks, heartbeats and waiting.
#[test]
fn competing_loads_add_every_row_once() {
    for server in servers() {
        let (store, at) = (server.open(), folder());
        let address = server.address.at(format!("{at}t"));
        let target = Target { store: store.clone(), address };
        let next = AtomicU64::new(0);
        let cancel = Cancel::default();
        let options = Options {
            beat: Duration::from_millis(200),
            patience: Duration::from_millis(1500),
            poll: Duration::from_millis(50),
            ..Options::default()
        };
        let load = |run: &str, row: u64| -> elver_sdk::Result<()> {
            let held = Held::lock(&target, "p", run, options.clone(), &cancel)?;
            if held.lookup(run, 0)?.is_some() {
                return Ok(());
            }
            let mut rows: Vec<u64> = serde_json::from_value(held.data()?).unwrap_or_default();
            let mut files = vec![];
            for i in 0..2 {
                let key = format!("{at}t/{run}-{:x}-{i}", random());
                let mut file = held.upload(&key, false, 0, &cancel);
                file.write(format!("{row}.{i}").as_bytes())?;
                files.push(file.finish()?);
            }
            rows.push(row);
            let state = Value::Null;
            let receipt =
                CommitReceipt { run_id: run.into(), chunk: 0, last: true, rows: 1, state };
            held.commit(Commit { receipt, data: json!(rows), files, replaces: None })?;
            Ok(())
        };
        std::thread::scope(|s| {
            for _ in 0..3 {
                s.spawn(|| loop {
                    let row = next.fetch_add(1, SeqCst);
                    if row >= 12 {
                        return;
                    }
                    let run = format!("run{row}");
                    // Again until it works, as the runner does.
                    while let Err(e) = load(&run, row) {
                        let class = e.class;
                        assert!(
                            [ErrorClass::Transient, ErrorClass::CommitUnknown].contains(&class),
                            "{e}"
                        );
                        std::thread::sleep(Duration::from_millis(100));
                    }
                });
            }
        });
        let found = look(&target, &cancel).unwrap().unwrap();
        let mut rows: Vec<u64> = serde_json::from_value(found.data).unwrap();
        rows.sort();
        assert_eq!(rows, (0..12).collect::<Vec<_>>());
        let files = store.list(&format!("{at}t/"), &cancel).unwrap();
        let mut bodies: Vec<_> = files
            .iter()
            .map(|f| String::from_utf8(store.get(&f.key, &cancel).unwrap().0.to_vec()).unwrap())
            .collect();
        bodies.sort();
        let mut expected: Vec<_> =
            (0..12).flat_map(|r| [format!("{r}.0"), format!("{r}.1")]).collect();
        expected.sort();
        assert_eq!(bodies, expected);
    }
}

// Google's test bench checks conditions with Google's own code, but it has no list and no uploads
// in parts in the dialect of S3, which `object_store` speaks, and no batches, which it uses to
// delete. These three are translated here to what the bench has: another list, objects that are
// composed, and single deletes. Its answers name no ETag, and those to a write no generation, so
// writes go the way that tells it, and the ETag is made of the generation. The conditions are left
// to the bench, but for the ETag of a read.

struct Parts {
    key: String,
    load: Vec<(String, String)>,
}

fn unescaped(text: &str) -> String {
    let mut out = vec![];
    let mut bytes = text.bytes();
    while let Some(b) = bytes.next() {
        match b {
            b'%' => {
                let hex = [bytes.next().unwrap(), bytes.next().unwrap()];
                out.push(u8::from_str_radix(std::str::from_utf8(&hex).unwrap(), 16).unwrap());
            }
            b'+' => out.push(b' '),
            b => out.push(b),
        }
    }
    String::from_utf8(out).unwrap()
}

fn escaped(text: &str) -> String {
    text.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

fn xml(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

/// For tests of others with the test bench. Run it by hand, and it goes on until it is stopped.
#[test]
#[ignore]
fn stand_before_the_test_bench() {
    let bench = std::env::var("ELVER_TEST_BENCH").unwrap();
    std::fs::write(std::env::var("ELVER_TEST_BENCH_AT").unwrap(), google(&bench)).unwrap();
    loop {
        std::thread::park();
    }
}

fn google(bench: &str) -> String {
    let host = bench.trim_start_matches("http://").to_owned();
    let uploads: Mutex<HashMap<String, Parts>> = Mutex::default();
    serve(move |request| translate(&host, &uploads, request))
}

fn translate(host: &str, uploads: &Mutex<HashMap<String, Parts>>, r: Request) -> Reply {
    let (path, query) = r.target.split_once('?').unwrap_or((&r.target, ""));
    let query: HashMap<String, String> = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| p.split_once('=').unwrap_or((p, "")))
        .map(|(k, v)| (k.to_owned(), unescaped(v)))
        .collect();
    let (bucket, key) = path[1..].split_once('/').unwrap_or((&path[1..], ""));
    let key = unescaped(key);
    let call = |method: &str, target: String, body: Vec<u8>| {
        let host_header = ("host".to_owned(), host.to_owned());
        let kind = ("content-type".to_owned(), "application/json".to_owned());
        let headers = [host_header, kind].into();
        forward(host, &Request { method: method.into(), target, headers, body }).unwrap_or_default()
    };
    let api = format!("/storage/v1/b/{bucket}/o");
    let tag = |generation: &str| format!("\"g{generation}\"");
    let put = |key: &str, body: Vec<u8>| {
        let mut target = format!("/upload{api}?uploadType=media&name={}", escaped(key));
        if let Some(only) = r.headers.get("x-goog-if-generation-match") {
            target += &format!("&ifGenerationMatch={only}");
        }
        let reply = call("POST", target, body);
        if reply.status == 404 {
            return Reply::new(404, "<Error><Code>NoSuchBucket</Code></Error>");
        }
        if reply.status != 200 {
            return reply;
        }
        let made: Value = serde_json::from_slice(&reply.body).unwrap();
        let generation = made["generation"].as_str().unwrap();
        Reply::new(200, "").with("etag", tag(generation)).with("x-goog-generation", generation)
    };
    let part_name = |id: &str, n: &str| format!("parts-{id}/{n:0>5}");
    match (r.method.as_str(), query.get("uploadId")) {
        ("GET", _) if query.contains_key("list-type") => {
            let mut target = format!("{api}?");
            for name in ["prefix", "delimiter"] {
                if let Some(value) = query.get(name) {
                    target += &format!("&{name}={}", escaped(value));
                }
            }
            let reply = call("GET", target, vec![]);
            if reply.status != 200 {
                let code = if reply.status == 404 { "NoSuchBucket" } else { "Unknown" };
                return Reply::new(reply.status, format!("<Error><Code>{code}</Code></Error>"));
            }
            let found: Value = serde_json::from_slice(&reply.body).unwrap();
            let text = |v: &Value| xml(v.as_str().unwrap_or_default());
            let mut out = String::from("<?xml version='1.0'?><ListBucketResult>");
            // The bench has no pages.
            let from = query.get("continuation-token").map_or(0, |t| t.parse().unwrap());
            let items = found["items"].as_array().into_iter().flatten();
            let mut items =
                items.filter(|o| !o["name"].as_str().unwrap().starts_with("parts-")).skip(from);
            for o in items.by_ref().take(1000) {
                out += &format!(
                    "<Contents><Key>{}</Key><Size>{}</Size><ETag>{}</ETag>\
                     <LastModified>2024-01-01T00:00:00Z</LastModified></Contents>",
                    text(&o["name"]),
                    o["size"].as_str().unwrap_or("0"),
                    tag(o["generation"].as_str().unwrap())
                );
            }
            for p in found["prefixes"].as_array().into_iter().flatten() {
                out += &format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", text(p));
            }
            if items.next().is_some() {
                let next = from + 1000;
                out += &format!("<NextContinuationToken>{next}</NextContinuationToken>");
            }
            Reply::new(200, out + "</ListBucketResult>")
        }
        ("PUT", None) => put(&key, r.body.clone()),
        ("POST", _) if path == "/batch/storage/v1" => {
            let body = String::from_utf8(r.body.clone()).unwrap();
            let ids = body.lines().filter_map(|l| l.strip_prefix("Content-ID: <"));
            let deletes = body.lines().filter_map(|l| l.strip_prefix("DELETE "));
            let mut out = String::new();
            for (id, target) in ids.zip(deletes) {
                let target = target.split_whitespace().next().unwrap().to_owned();
                let status = call("DELETE", target, vec![]).status;
                out += &format!(
                    "--b\r\nContent-Type: application/http\r\nContent-ID: <response-{id}\r\n\r\n\
                     HTTP/1.1 {status} Answer\r\nContent-Length: 0\r\n\r\n\r\n"
                );
            }
            Reply::new(200, out + "--b--\r\n").with("content-type", "multipart/mixed; boundary=b")
        }
        ("POST", None) if query.contains_key("uploads") => {
            let id = format!("{:016x}", random());
            let load = r
                .headers
                .iter()
                .filter_map(|(k, v)| Some((k.strip_prefix("x-goog-meta-")?.to_owned(), v.clone())));
            uploads.lock().unwrap().insert(id.clone(), Parts { key, load: load.collect() });
            Reply::new(
                200,
                format!(
                    "<InitiateMultipartUploadResult><UploadId>{id}</UploadId>\
                     </InitiateMultipartUploadResult>"
                ),
            )
        }
        (method, Some(id)) => {
            let gone = || Reply::new(404, "<Error><Code>NoSuchUpload</Code></Error>");
            let mut all = uploads.lock().unwrap();
            if !all.contains_key(id) {
                return gone();
            }
            match method {
                "PUT" => {
                    drop(all);
                    put(&part_name(id, &query["partNumber"]), r.body.clone())
                }
                "DELETE" => {
                    all.remove(id);
                    Reply::new(204, "")
                }
                _ => {
                    let upload = &all[id];
                    let body = String::from_utf8(r.body.clone()).unwrap();
                    let numbers = body.split("<PartNumber>").skip(1);
                    let numbers = numbers.map(|n| n.split('<').next().unwrap());
                    let sources: Vec<_> =
                        numbers.map(|n| json!({ "name": part_name(id, n) })).collect();
                    let load: serde_json::Map<_, _> =
                        upload.load.iter().map(|(k, v)| (k.clone(), json!(v))).collect();
                    let body = json!({"sourceObjects": sources, "destination": {"metadata": load}});
                    let target = format!("{api}/{}/compose", escaped(&upload.key));
                    let reply = call("POST", target, serde_json::to_vec(&body).unwrap());
                    if reply.status != 200 {
                        return reply;
                    }
                    all.remove(id);
                    let made: Value = serde_json::from_slice(&reply.body).unwrap();
                    let generation = made["generation"].as_str().unwrap().to_owned();
                    let etag = tag(&generation);
                    let done = format!(
                        "<CompleteMultipartUploadResult><ETag>{etag}</ETag>\
                         </CompleteMultipartUploadResult>"
                    );
                    Reply::new(200, done).with("x-goog-generation", generation)
                }
            }
        }
        _ => {
            let mut headers = r.headers.clone();
            headers.insert("host".into(), host.into());
            let only = r.headers.get("if-match").cloned();
            let mut reply = forward(host, &Request { headers, ..r.clone() }).unwrap_or_default();
            let generation = reply.headers.iter().find(|(n, _)| n == "x-goog-generation");
            if let Some(tag) = generation.map(|(_, g)| tag(g)) {
                if only.is_some_and(|only| only != tag) {
                    return Reply::new(412, "");
                }
                reply =
                    reply.with("etag", tag).with("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                // Nor does it tell what the object was given when the upload began.
                if r.method == "HEAD" {
                    let about = call("GET", format!("{api}/{}", escaped(&key)), vec![]).body;
                    let about: Value = serde_json::from_slice(&about).unwrap_or_default();
                    for (name, value) in about["metadata"].as_object().into_iter().flatten() {
                        let value = value.as_str().unwrap_or_default();
                        reply = reply.with(&format!("x-goog-meta-{name}"), value);
                    }
                }
            }
            if reply.status == 404 && reply.body.windows(6).any(|w| w == b"Bucket") {
                return Reply::new(404, "<Error><Code>NoSuchBucket</Code></Error>");
            }
            reply
        }
    }
}
