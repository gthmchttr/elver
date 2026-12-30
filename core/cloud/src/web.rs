//! One file at a web address. It can only be read.
//!
//! A web server need not say how large a file is, which version it has, or give parts of it.
//! [`Web::find`] finds out what this one does.

use crate::objects::{Found, Object, Objects, Upload, Version, When};
use crate::problem::{Problem, Seen, What};
use crate::request::{Patience, Sender};
use crate::runtime::wait;
use bytes::Bytes;
use elver_sdk::protocol::storage::{Address, Cloud, Storage};
use elver_sdk::{Cancel, Error, Result as Done};
use reqwest::header::{self, HeaderMap, HeaderName, HeaderValue};
use reqwest::{redirect::Policy, Client, Response, StatusCode, Url};
use serde_json::Value;
use std::io::Read;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

const REDIRECTS: usize = 10;

#[derive(Clone)]
pub struct Web(Arc<Inner>);

struct Inner {
    client: Client,
    url: Url,
    /// Only for the server of `url`.
    login: HeaderMap,
    sender: Sender,
    address: Address,
}

/// What a server says about a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// Needed to read parts.
    pub size: Option<u64>,
    /// Parts can be read, so that several lanes can share the file.
    pub parts: bool,
    /// The ETag, or else when it was changed. Without one, a change is only noticed if the size
    /// differs, or not at all.
    pub version: Option<String>,
}

impl Web {
    pub fn open(storage: &Storage, address: &Address) -> Done<Self> {
        Self::open_with(storage, address, Patience::default())
    }

    pub(crate) fn open_with(
        storage: &Storage,
        address: &Address,
        patience: Patience,
    ) -> Done<Self> {
        let settings = storage.of(address);
        let http = address.bucket.starts_with("http://");
        if http && settings.get("allow_http") != Some(&Value::Bool(true)) {
            return Err(Error::config(format!(
                "{address} is not encrypted: anybody on the way can read and change it. Use \
                 https://, or set `allow_http: true` for {} under `storage`",
                address.store()
            )));
        }
        let secret =
            settings.get("query").and_then(Value::as_str).map(|q| q.trim_start_matches('?'));
        let query: Vec<_> = address.query.as_deref().into_iter().chain(secret).collect();
        let mut text = address.to_string();
        if !query.is_empty() {
            text = format!("{text}?{}", query.join("&"));
        }
        let bad = |what: &str| Error::config(format!("{what} for {address} cannot be used"));
        let url = Url::parse(&text).map_err(|_| bad("the address or `query`"))?;
        let mut login = HeaderMap::new();
        let headers = settings.get("headers").and_then(Value::as_object);
        for (name, value) in headers.into_iter().flatten() {
            let value = value.as_str().unwrap_or_default();
            let (Ok(name), Ok(mut value)) =
                (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(value))
            else {
                return Err(bad("one of the `headers`"));
            };
            value.set_sensitive(true);
            login.insert(name, value);
        }
        // Redirects are followed by us, as the library would take the headers along.
        crate::connect::tls();
        let client = Client::builder()
            .user_agent(concat!("elver/", env!("CARGO_PKG_VERSION")))
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| Error::fatal("cannot prepare connections to the web"))?;
        let hint = format!(
            "put it into `headers` for {} under `storage`, as in Authorization: Bearer ${{TOKEN}}",
            address.store()
        );
        let sender = Sender::new(address.clone(), hint, patience);
        Ok(Self(Arc::new(Inner { client, url, login, sender, address: address.clone() })))
    }

    fn get(&self, range: Option<Range<u64>>, cancel: &Cancel) -> Result<Answer, Problem> {
        self.0.sender.send(What::Read, cancel, || {
            let (web, range) = (self.0.clone(), range.clone());
            async move { web.get(range).await }
        })
    }

    fn failed(&self, why: &str) -> Problem {
        let error = Error::config(format!("{} {why}", self.0.address));
        Problem::Failed { error, maybe: false }
    }

    /// Asks for the first byte, because some servers do not answer to a question without content.
    pub fn find(&self, cancel: &Cancel) -> Result<Page, Problem> {
        let answer = self.get(Some(0..1), cancel)?;
        if answer.kind.starts_with("text/html") {
            return Err(self.failed(
                "is a web page and not a file. It may need a login, which goes into `headers` \
                 under `storage`; a sheet must be published as CSV",
            ));
        }
        let gz = self.0.address.key.ends_with(".gz") || self.0.address.key.ends_with(".zst");
        if answer.encoded && !gz {
            return Err(self.failed("is sent compressed although that was not asked for"));
        }
        Ok(answer.page)
    }

    /// Reads all of it from front to back, for servers that give no parts. If the connection breaks
    /// this cannot go on where it was.
    pub fn stream(&self, page: &Page, cancel: &Cancel) -> Result<Stream, Problem> {
        let answer = self.get(None, cancel)?;
        if answer.page.version != page.version
            || page.size.is_some_and(|size| answer.page.size != Some(size))
        {
            return Err(Problem::Changed);
        }
        let (web, cancel) = (self.0.clone(), cancel.clone());
        Ok(Stream { answer: Some(answer.response), current: Bytes::new(), web, cancel })
    }
}

struct Answer {
    page: Page,
    /// The media type.
    kind: String,
    encoded: bool,
    response: Response,
}

/// The total of `bytes 0-0/1234`.
fn total(range: &str) -> Option<u64> {
    range.rsplit_once('/')?.1.trim().parse().ok()
}

impl Inner {
    async fn get(&self, range: Option<Range<u64>>) -> Result<Answer, Seen> {
        let mut url = self.url.clone();
        for _ in 0..=REDIRECTS {
            let mut request = self.client.get(url.clone());
            // Also not to another port, or without encryption.
            if url.origin() == self.url.origin() {
                request = request.headers(self.login.clone());
            }
            request = request.header(header::ACCEPT_ENCODING, "identity");
            if let Some(range) = &range {
                let range = format!("bytes={}-{}", range.start, range.end - 1);
                request = request.header(header::RANGE, range);
            }
            let response = request.send().await.map_err(|e| Seen::web(&e))?;
            let status = response.status();
            let text = |name| response.headers().get(name).and_then(|v| v.to_str().ok());
            if status.is_redirection() {
                let next = text(header::LOCATION).and_then(|to| url.join(to).ok());
                let next = next.ok_or_else(|| Seen::status(status.as_u16()))?;
                if url.scheme() == "https" && next.scheme() != "https" {
                    return Err(Seen::refused("it leads to an address without encryption"));
                }
                url = next;
                continue;
            }
            // A file without a byte has no first one.
            let empty = status == StatusCode::RANGE_NOT_SATISFIABLE
                && text(header::CONTENT_RANGE).and_then(total) == Some(0);
            if !status.is_success() && !empty {
                let seen = Seen::status(status.as_u16());
                return Err(seen.pause(text(header::RETRY_AFTER)));
            }
            let parts = status == StatusCode::PARTIAL_CONTENT || empty;
            let size = match parts {
                true => text(header::CONTENT_RANGE).and_then(total),
                false => response.content_length(),
            };
            let version = text(header::ETAG).or(text(header::LAST_MODIFIED)).map(String::from);
            let page = Page { size, parts: parts && size.is_some(), version };
            let kind = text(header::CONTENT_TYPE).unwrap_or_default().to_ascii_lowercase();
            let encoded = text(header::CONTENT_ENCODING).is_some_and(|e| e != "identity");
            return Ok(Answer { page, kind, encoded, response });
        }
        Err(Seen::refused("it leads from one address to the next without end"))
    }
}

/// A file read from front to back.
pub struct Stream {
    answer: Option<Response>,
    current: Bytes,
    web: Arc<Inner>,
    cancel: Cancel,
}

impl Read for Stream {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.current.is_empty() {
            let Some(mut answer) = self.answer.take() else { return Ok(0) };
            // Also if more has arrived already.
            if self.cancel.is_set() {
                return Err(std::io::Error::other(Problem::cancelled(false)));
            }
            let next = wait(&self.cancel, async move {
                let chunk = answer.chunk().await;
                (answer, chunk)
            });
            let Some((answer, chunk)) = next else {
                return Err(std::io::Error::other(Problem::cancelled(false)));
            };
            match chunk {
                Ok(Some(bytes)) => (self.answer, self.current) = (Some(answer), bytes),
                Ok(None) => return Ok(0),
                Err(e) => {
                    let sender = &self.web.sender;
                    let seen = Seen::web(&e);
                    let problem = seen.problem(&sender.store, What::Read, &sender.login);
                    return Err(std::io::Error::other(problem));
                }
            }
        }
        let n = out.len().min(self.current.len());
        out[..n].copy_from_slice(&self.current.split_to(n));
        Ok(n)
    }
}

/// Of the one file at the address, whatever `key` says.
impl Objects for Web {
    fn list(&self, _: &str, _: &Cancel) -> Result<Vec<Object>, Problem> {
        Err(self.failed("cannot be listed: a web address is exactly one file, without patterns"))
    }

    /// Only for servers that give parts; see [`Web::find`] for others.
    fn head(&self, key: &str, cancel: &Cancel) -> Result<Found, Problem> {
        let page = self.find(cancel)?;
        let Page { size: Some(size), parts: true, version } = page else {
            return Err(self.failed("cannot be read in parts"));
        };
        let version = Version { tag: version.unwrap_or_default(), generation: None };
        Ok(Found { object: Object { key: key.into(), size, version }, load: None })
    }

    fn get(&self, key: &str, cancel: &Cancel) -> Result<(Bytes, Version), Problem> {
        let object = self.head(key, cancel)?.object;
        Ok((self.read(&object, 0..object.size, cancel)?, object.version))
    }

    fn read(&self, object: &Object, range: Range<u64>, cancel: &Cancel) -> Result<Bytes, Problem> {
        let range = range.start..range.end.min(object.size);
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let (page, body) = self.0.sender.send(What::Read, cancel, || {
            let (web, range) = (self.0.clone(), range.clone());
            async move {
                let answer = web.get(Some(range)).await?;
                let body = match answer.page.parts {
                    true => answer.response.bytes().await.map_err(|e| Seen::web(&e))?,
                    // All of it, which nobody wants.
                    false => Bytes::new(),
                };
                Ok((answer.page, body))
            }
        })?;
        // Compared here, as many servers do not understand a condition.
        let same = page.size == Some(object.size)
            && page.version.unwrap_or_default() == object.version.tag
            && body.len() as u64 == range.end - range.start;
        if same {
            Ok(body)
        } else {
            Err(Problem::Changed)
        }
    }

    fn put(&self, _: &str, _: Bytes, _: When<'_>, _: &Cancel) -> Result<Version, Problem> {
        Err(self.read_only())
    }
    fn begin(&self, _: &str, _: &str, _: &Cancel) -> Result<String, Problem> {
        Err(self.read_only())
    }
    fn part(&self, _: &str, _: &str, _: usize, _: Bytes, _: &Cancel) -> Result<String, Problem> {
        Err(self.read_only())
    }
    fn finish(&self, _: &Upload, _: &Cancel) -> Result<(), Problem> {
        Err(self.read_only())
    }
    fn give_up(&self, _: &str, _: &str, _: &Cancel) -> Result<(), Problem> {
        Err(self.read_only())
    }
    fn delete(&self, _: &str, _: &Cancel) -> Result<(), Problem> {
        Err(self.read_only())
    }
}

impl Web {
    fn read_only(&self) -> Problem {
        let error = writable(&self.0.address).expect_err("it is one");
        Problem::Failed { error, maybe: false }
    }
}

/// Fails early where rows are to be loaded to a web address.
pub fn writable(address: &Address) -> Done<()> {
    if address.cloud != Cloud::Web {
        return Ok(());
    }
    let why = "is a web address, and those can only be read; load to a file or a bucket";
    Err(Error::config(format!("{address} {why}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parallel::ReadAhead;
    use crate::testing::{serve, Reply, Request};
    use elver_sdk::ErrorClass;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use std::sync::Mutex;

    const BODY: &str = "id,name\n1,a\n2,b\n";

    fn open(address: &str, settings: Value) -> Done<Web> {
        let address = Address::parse(address).unwrap();
        let mut storage = Storage::default();
        storage.add(&address.store().to_string(), settings).unwrap();
        let ms = Duration::from_millis;
        let patience = Patience { first: ms(1), longest: ms(2), total: ms(200), unknown: ms(200) };
        Web::open_with(&storage, &address, patience)
    }

    fn at(server: &str, path: &str) -> Web {
        open(&format!("{server}/{path}"), json!({"allow_http": true})).unwrap()
    }

    /// Like most web servers.
    fn parts(r: &Request, tag: &str) -> Reply {
        let range = r.header("range").strip_prefix("bytes=").and_then(|r| r.split_once('-'));
        let Some((from, to)) = range else { return Reply::new(200, BODY).with("etag", tag) };
        let (from, to): (usize, usize) = (from.parse().unwrap(), to.parse().unwrap());
        let to = to.min(BODY.len() - 1);
        Reply::new(206, &BODY.as_bytes()[from..=to])
            .with("etag", tag)
            .with("content-range", format!("bytes {from}-{to}/{}", BODY.len()))
    }

    fn message(p: Problem) -> Error {
        let Problem::Failed { error, .. } = p else { panic!("{p:?}") };
        error
    }

    #[test]
    fn a_file_is_read_in_parts_and_a_change_is_noticed() {
        let c = &Cancel::default();
        let version = Arc::new(AtomicU64::new(1));
        let now = version.clone();
        let server = serve(move |r| parts(&r, &format!("\"{}\"", now.load(SeqCst))));
        let web = Arc::new(at(&server, "x.csv"));
        let page = web.find(c).unwrap();
        assert_eq!(page.size, Some(BODY.len() as u64));
        assert!(page.parts && page.version == Some("\"1\"".into()));
        let object = web.head("x.csv", c).unwrap().object;
        assert_eq!(web.read(&object, 3..7, c).unwrap(), "name");
        assert_eq!(web.read(&object, 7..7, c).unwrap(), "");
        assert_eq!(Objects::get(&*web, "x.csv", c).unwrap().0, BODY);
        let mut text = String::new();
        let mut ahead = ReadAhead::new(web.clone(), object.clone(), 0..999, c);
        ahead.read_to_string(&mut text).unwrap();
        assert_eq!(text, BODY);
        version.store(2, SeqCst);
        assert!(matches!(web.read(&object, 3..7, c), Err(Problem::Changed)));
        assert!(matches!(web.stream(&page, c), Err(Problem::Changed)));
        let changed = Problem::Changed.reading(&Address::parse("https://h/x?gid=1").unwrap());
        assert_eq!(
            changed.message,
            "https://h/x changed while it was read; nothing from it is loaded"
        );
    }

    #[test]
    fn a_server_without_parts_is_read_from_front_to_back() {
        let c = &Cancel::default();
        let server = serve(|r| match r.target.as_str() {
            "/plain" => Reply::new(200, BODY).with("last-modified", "Mon"),
            "/silent" => Reply { silent: true, ..Reply::new(200, BODY) },
            "/cut" => Reply { missing: 5, ..Reply::new(200, BODY) },
            _ => Reply::new(416, "").with("content-range", "bytes */0"),
        });
        for (path, size, version) in
            [("plain", Some(BODY.len() as u64), Some("Mon".to_owned())), ("silent", None, None)]
        {
            let web = at(&server, path);
            let page = web.find(c).unwrap();
            assert_eq!(page, Page { size, parts: false, version });
            let mut text = String::new();
            web.stream(&page, c).unwrap().read_to_string(&mut text).unwrap();
            assert_eq!(text, BODY);
            assert!(message(web.head("x", c).unwrap_err()).message.contains("in parts"));
        }
        let cut = at(&server, "cut");
        let page = cut.find(c).unwrap();
        let e = cut.stream(&page, c).unwrap().read_to_end(&mut vec![]).unwrap_err();
        let e = message(e.get_ref().unwrap().downcast_ref::<Problem>().unwrap().clone());
        assert_eq!(e.class, ErrorClass::Transient, "never half a file: {e}");

        let empty = at(&server, "empty");
        assert_eq!(empty.find(c).unwrap(), Page { size: Some(0), parts: true, version: None });
        assert_eq!(Objects::get(&empty, "empty", c).unwrap().0, "");

        let mut stream = at(&server, "plain").stream(&page_of(&at(&server, "plain")), c).unwrap();
        stream.cancel = Cancel::default();
        stream.cancel.cancel();
        assert!(stream.read(&mut [0]).is_err());
    }

    fn page_of(web: &Web) -> Page {
        web.find(&Cancel::default()).unwrap()
    }

    #[test]
    fn a_login_stays_with_the_server_it_is_for() {
        let seen = Arc::new(Mutex::new(vec![]));
        let log = seen.clone();
        let other = serve(move |r| {
            log.lock().unwrap().push(r.clone());
            parts(&r, "\"1\"")
        });
        let to = other.clone();
        let own = serve(move |r| {
            if (r.header("authorization"), r.header("x-key")) != ("Bearer hunter2", "k") {
                return Reply::new(401, "hunter2");
            }
            match r.target.as_str() {
                "/a?gid=0&sig=hunter2" => Reply::new(302, "").with("location", "/b"),
                "/b" => Reply::new(307, "").with("location", format!("{to}/c")),
                "/round" => Reply::new(302, "").with("location", "/round"),
                "/nowhere" => Reply::new(302, ""),
                _ => Reply::new(404, ""),
            }
        });
        let login = json!({
            "allow_http": true, "query": "?sig=hunter2",
            "headers": {"Authorization": "Bearer hunter2", "X-Key": "k"},
        });
        let c = &Cancel::default();
        let web = open(&format!("{own}/a?gid=0"), login.clone()).unwrap();
        assert_eq!(Objects::get(&web, "a", c).unwrap().0, BODY);
        let seen = seen.lock().unwrap();
        assert!(!seen.is_empty());
        assert!(!format!("{seen:?}").contains("hunter2") && !format!("{seen:?}").contains("x-key"));

        let e = message(at(&own, "a").find(c).unwrap_err());
        assert!(e.message.contains("needs a login (401)"), "{e}");
        assert!(e.message.contains("Bearer ${TOKEN}") && !e.message.contains("hunter2"), "{e}");
        let mut login = login;
        login.as_object_mut().unwrap().remove("query");
        let find = |path: &str| {
            let web = open(&format!("{own}/{path}"), login.clone()).unwrap();
            web.find(c).unwrap_err()
        };
        assert!(message(find("round")).message.contains("without end"));
        assert_eq!(message(find("nowhere")).class, ErrorClass::Fatal);
        assert!(matches!(find("gone"), Problem::Missing));
    }

    #[test]
    fn what_is_no_file_is_refused() {
        let c = &Cancel::default();
        let server = serve(|r| match r.target.as_str() {
            "/page" => Reply::new(200, "<html>").with("content-type", "text/html; charset=utf-8"),
            "/busy" => Reply::new(503, ""),
            _ => Reply::new(200, "x").with("content-encoding", "gzip"),
        });
        for (path, part) in [
            ("page", "is a web page and not a file"),
            ("x.csv", "sent compressed"),
            ("busy", "slowing us down (503)"),
        ] {
            let e = message(at(&server, path).find(c).unwrap_err());
            assert!(e.message.contains(part), "{e}");
        }
        at(&server, "x.csv.gz").find(c).unwrap();
        let e = message(at("http://127.0.0.1:1", "x").find(c).unwrap_err());
        assert!(e.message.contains("cannot connect to http://127.0.0.1:1/x"), "{e}");

        let e = open("http://example.com/x", json!({})).err().unwrap();
        assert!(e.message.contains("is not encrypted") && e.message.contains("allow_http"), "{e}");
    }

    #[test]
    fn nothing_is_written_to_the_web() {
        let c = &Cancel::default();
        let web = at("http://127.0.0.1:1", "x");
        let upload = Upload { key: "x".into(), id: "i".into(), parts: vec![] };
        for p in [
            web.put("x", Bytes::new(), When::Always, c).map(drop),
            web.begin("x", "l", c).map(drop),
            web.part("x", "i", 0, Bytes::new(), c).map(drop),
            web.finish(&upload, c),
            web.give_up("x", "i", c),
            web.delete("x", c),
        ] {
            assert!(message(p.unwrap_err()).message.contains("can only be read"));
        }
        let e = message(web.list("x", c).unwrap_err());
        assert!(e.message.contains("exactly one file, without patterns"), "{e}");
        assert!(writable(&Address::parse("https://h/x").unwrap()).is_err());
        assert!(writable(&Address::parse("s3://h/x").unwrap()).is_ok());
    }
}
