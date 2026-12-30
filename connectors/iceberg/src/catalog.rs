//! The catalog: a server that knows where the metadata of each table is, and lets one program at a
//! time change it.

use crate::spec::Metadata;
use bytes::Bytes;
use elver_cloud::http::{tls, Patience, Problem, Seen, Sender, What};
use elver_sdk::protocol::storage::{Address, Cloud};
use elver_sdk::protocol::StreamId;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use reqwest::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use reqwest::{redirect::Policy, Client as Http, Method, Url};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Of one answer, which has to fit in memory.
const LARGEST: usize = 1 << 30;
/// Between the levels of a namespace in an address, unless the catalog says otherwise.
const SEPARATOR: &str = "\u{1f}";

/// How to reach a catalog, as in the settings.
#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct Reach {
    pub catalog: String,
    pub warehouse: Option<String>,
    token: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
    scope: Option<String>,
    token_url: Option<String>,
    #[serde(default)]
    allow_http: bool,
}

/// A name in the catalog.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ident {
    pub space: Vec<String>,
    pub name: String,
}

impl Ident {
    /// `space` for streams that have none of their own.
    pub fn new(stream: &StreamId, space: Option<&str>) -> Result<Self> {
        let space = stream.namespace.as_deref().or(space).ok_or_else(|| {
            let why = format!("stream {:?} has no namespace; set namespace", stream.name);
            Error::config(why)
        })?;
        Ok(Self { space: levels(space)?, name: stream.name.clone() })
    }
}

impl std::fmt::Display for Ident {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.space.join("."), self.name)
    }
}

/// The levels of a namespace.
pub fn levels(space: &str) -> Result<Vec<String>> {
    let levels: Vec<_> = space.split('.').map(String::from).collect();
    match levels.iter().any(String::is_empty) {
        true => Err(Error::config(format!("{space:?} is no namespace; write one like sales.raw"))),
        false => Ok(levels),
    }
}

/// Credentials for the files below a prefix.
#[derive(Clone, Default, Deserialize)]
pub struct Vended {
    pub prefix: String,
    pub config: BTreeMap<String, String>,
}

/// A table as the catalog has it.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Loaded {
    pub metadata: Metadata,
    #[serde(default)]
    pub config: BTreeMap<String, String>,
    #[serde(default)]
    pub storage_credentials: Vec<Vended>,
}

pub struct Catalog {
    inner: Arc<Inner>,
    sender: Sender,
    base: Url,
    warehouse: Option<String>,
    /// What the catalog says about itself.
    known: Mutex<Option<Known>>,
}

#[derive(Clone)]
struct Known {
    prefix: Vec<String>,
    separator: String,
}

struct Inner {
    http: Http,
    login: Login,
}

enum Login {
    None,
    Token(HeaderValue),
    Client { url: Url, form: String, now: Mutex<Option<(HeaderValue, Instant)>> },
}

struct Request {
    method: Method,
    url: Url,
    body: Option<Bytes>,
}

fn server(url: &Url) -> String {
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    format!("{}://{}{port}", url.scheme(), url.host_str().unwrap_or_default())
}

fn bearer(token: &str) -> Option<HeaderValue> {
    let mut value = HeaderValue::from_str(&format!("Bearer {token}")).ok()?;
    value.set_sensitive(true);
    Some(value)
}

/// What a server says about a request it refuses. It is the only hint there is at what is wrong.
fn reason(body: &[u8]) -> Option<String> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let text = body["error"]["message"].as_str().or(body["error"].as_str())?;
    Some(text.chars().filter(|c| !c.is_control()).take(200).collect())
}

fn address(name: &str, text: &str, allow_http: bool) -> Result<Url> {
    let refuse = |why: String| Err(Error::config(format!("{name} {why}")));
    // Not repeated, as it may have a password in it.
    let Ok(mut url) = Url::parse(text) else {
        return refuse("must look like https://catalog.example.com".into());
    };
    let plain = url.username().is_empty() && url.password().is_none();
    if url.host_str().is_none() || !plain || url.query().is_some() || url.fragment().is_some() {
        return refuse("must be an address without a login or a ? in it".into());
    }
    match url.scheme() {
        "https" => {}
        "http" if allow_http => {}
        "http" => {
            return refuse(format!(
                "{} is not encrypted: anybody on the way can read the login and change the \
                 tables. Use https://, or set allow_http: true",
                server(&url)
            ))
        }
        _ => return refuse("must begin with https://".into()),
    }
    let path = url.path().trim_end_matches('/').to_owned();
    url.set_path(&path);
    Ok(url)
}

impl Inner {
    /// Sends one request. The login goes to the servers in the settings, and nowhere else.
    async fn once(&self, request: &Request, login: Option<&HeaderValue>) -> Result<Bytes, Seen> {
        let out = self.http.request(request.method.clone(), request.url.clone());
        let mut out = out.header("X-Iceberg-Access-Delegation", "vended-credentials");
        if let Some(login) = login {
            out = out.header(AUTHORIZATION, login.clone());
        }
        if let Some(body) = &request.body {
            let form = !matches!(body.first(), Some(b'{'));
            let kind = if form { "application/x-www-form-urlencoded" } else { "application/json" };
            out = out.header(CONTENT_TYPE, kind).body(body.clone());
        }
        let mut answer = out.send().await.map_err(|e| Seen::web(&e))?;
        let status = answer.status();
        if status.is_redirection() {
            let why = "it sends us on to another address, and a login must not go there; if that \
                       is right, set it in place of this one";
            return Err(Seen::refused(why));
        }
        let pause = answer.headers().get(RETRY_AFTER).and_then(|v| v.to_str().ok());
        let pause = pause.map(str::to_owned);
        let mut body = vec![];
        while let Some(part) = answer.chunk().await.map_err(|e| Seen::web(&e))? {
            body.extend_from_slice(&part);
            if body.len() > LARGEST {
                return Err(Seen::refused("an answer has more than 1 GB"));
            }
        }
        if status.is_success() {
            // Half an answer and a page of a proxy pass, so they are asked for again.
            let whole = body.is_empty() || serde_json::from_slice::<IgnoredAny>(&body).is_ok();
            return if whole { Ok(body.into()) } else { Err(Seen::garbled()) };
        }
        let code = status.as_u16();
        if status.is_client_error() && !matches!(code, 401 | 403 | 404 | 408 | 409 | 419 | 429) {
            let why = reason(&body).map(|w| format!(", {w:?}")).unwrap_or_default();
            let path = request.url.path();
            return Err(Seen::refused(&format!("it answers {code} to {path}{why}")));
        }
        // 419 is a login that has expired.
        let code = if code == 419 { 401 } else { code };
        Err(Seen::status(code).pause(pause.as_deref()))
    }

    async fn login(&self) -> Result<Option<HeaderValue>, Seen> {
        let (url, form, now) = match &self.login {
            Login::None => return Ok(None),
            Login::Token(token) => return Ok(Some(token.clone())),
            Login::Client { url, form, now } => (url, form, now),
        };
        let known = now.lock().unwrap().clone().filter(|(_, until)| *until > Instant::now());
        if let Some((token, _)) = known {
            return Ok(Some(token));
        }
        #[derive(Deserialize)]
        struct Answer {
            access_token: String,
            expires_in: Option<u64>,
        }
        let body = Some(form.clone().into());
        let request = Request { method: Method::POST, url: url.clone(), body };
        let answer = self.once(&request, None).await?;
        let answer: Answer = serde_json::from_slice(&answer).map_err(|_| Seen::garbled())?;
        let token = bearer(&answer.access_token).ok_or_else(Seen::garbled)?;
        // A new one before it is too late.
        let lasts = Duration::from_secs(answer.expires_in.unwrap_or(3600)) * 4 / 5;
        *now.lock().unwrap() = Some((token.clone(), Instant::now() + lasts));
        Ok(Some(token))
    }

    async fn send(&self, request: &Request) -> Result<Bytes, Seen> {
        let login = self.login().await?;
        let first = self.once(request, login.as_ref()).await;
        match (&first, &self.login) {
            (Err(seen), Login::Client { now, .. }) if seen.kind == Seen::status(401).kind => {
                *now.lock().unwrap() = None;
                let login = self.login().await?;
                self.once(request, login.as_ref()).await
            }
            _ => first,
        }
    }
}

impl Catalog {
    /// Sends nothing yet.
    pub fn new(reach: &Reach) -> Result<Self> {
        let config = |why: &str| Err(Error::config(why));
        let mut base = address("catalog", &reach.catalog, reach.allow_http)?;
        if !base.path().ends_with("/v1") {
            base.path_segments_mut().expect("it has a host").pop_if_empty().push("v1");
        }
        let login = match (&reach.token, &reach.client_secret) {
            (Some(_), Some(_)) => return config("set either token or client_secret"),
            (Some(token), None) => match bearer(token) {
                Some(token) => Login::Token(token),
                None => return config("token has a character that a header cannot have"),
            },
            (None, Some(secret)) => {
                let url = match &reach.token_url {
                    Some(url) => address("token_url", url, reach.allow_http)?,
                    None => {
                        let mut url = base.clone();
                        let mut path = url.path_segments_mut().expect("it has a host");
                        path.extend(["oauth", "tokens"]);
                        drop(path);
                        url
                    }
                };
                let mut form = url::form_urlencoded::Serializer::new(String::new());
                form.append_pair("grant_type", "client_credentials");
                if let Some(id) = &reach.client_id {
                    form.append_pair("client_id", id);
                }
                form.append_pair("client_secret", secret);
                form.append_pair("scope", reach.scope.as_deref().unwrap_or("catalog"));
                Login::Client { url, form: form.finish(), now: Mutex::default() }
            }
            (None, None) if reach.client_id.is_some() => {
                return config("client_id needs client_secret")
            }
            (None, None) => Login::None,
        };
        tls();
        let http = Http::builder()
            .user_agent(concat!("elver/", env!("CARGO_PKG_VERSION")))
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| Error::fatal("cannot prepare connections to the web"))?;
        let store = Address {
            cloud: Cloud::Web,
            bucket: server(&base),
            account: None,
            key: String::new(),
            query: None,
        };
        let hint = match login {
            Login::None => "the settings have none; set token, or client_id and client_secret",
            _ => "it does not accept the one in the settings, or that may not do this",
        };
        Ok(Self {
            inner: Arc::new(Inner { http, login }),
            sender: Sender::new(store, hint.into(), Patience::default()),
            base,
            warehouse: reach.warehouse.clone(),
            known: Mutex::default(),
        })
    }

    fn send(
        &self,
        what: What,
        (method, url, body): (Method, Url, Option<&Value>),
        cancel: &Cancel,
    ) -> Result<Bytes, Problem> {
        let body = body.map(|b| Bytes::from(b.to_string()));
        let request = Arc::new(Request { method, url, body });
        self.sender.send(what, cancel, || {
            let (inner, request) = (self.inner.clone(), request.clone());
            async move { inner.send(&request).await }
        })
    }

    fn get<T: DeserializeOwned>(&self, url: Url, cancel: &Cancel) -> Result<Option<T>> {
        let path = url.path().to_owned();
        let garbled = |e: serde_json::Error| {
            let why = format!("{} gives no valid answer to {path}: {e}", self.sender.store);
            Error::fatal(why)
        };
        match self.send(What::Read, (Method::GET, url, None), cancel) {
            Ok(body) => serde_json::from_slice(&body).map(Some).map_err(garbled),
            Err(Problem::Missing) => Ok(None),
            Err(problem) => Err(self.plain(problem)),
        }
    }

    /// Where the answer cannot be about what is asked for.
    fn plain(&self, problem: Problem) -> Error {
        match problem {
            Problem::Failed { error, .. } => error,
            Problem::Missing => Error::config(format!("{} has no such address", self.sender.store)),
            Problem::Changed => Error::new(ErrorClass::Transient, "the catalog has a conflict"),
        }
    }

    fn known(&self, cancel: &Cancel) -> Result<Known> {
        let mut known = self.known.lock().unwrap();
        if let Some(known) = &*known {
            return Ok(known.clone());
        }
        #[derive(Default, Deserialize)]
        #[serde(default)]
        struct Config {
            defaults: BTreeMap<String, Option<String>>,
            overrides: BTreeMap<String, Option<String>>,
        }
        let mut url = self.base.clone();
        url.path_segments_mut().expect("it has a host").push("config");
        if let Some(warehouse) = &self.warehouse {
            url.query_pairs_mut().append_pair("warehouse", warehouse);
        }
        let config: Option<Config> = self.get(url, cancel)?;
        let config = config.ok_or_else(|| {
            let what = match &self.warehouse {
                Some(name) => format!("no warehouse {name:?}, or it is no Iceberg REST catalog"),
                None => "no Iceberg REST catalog".into(),
            };
            Error::config(format!("there is {what} at {}", self.base))
        })?;
        let get = |name: &str| {
            let one = |all: &BTreeMap<_, Option<String>>| all.get(name).cloned().flatten();
            one(&config.overrides).or_else(|| one(&config.defaults))
        };
        let prefix = get("prefix").unwrap_or_default();
        let decoded = |text: String| {
            let mut pairs = url::form_urlencoded::parse(text.as_bytes());
            pairs.next().map(|(name, _)| name.into_owned())
        };
        let new = Known {
            prefix: prefix.split('/').filter(|p| !p.is_empty()).map(String::from).collect(),
            separator: get("namespace-separator").and_then(decoded).unwrap_or(SEPARATOR.into()),
        };
        Ok(known.insert(new).clone())
    }

    /// The address of something in the catalog. `space` if it is in a namespace.
    fn url(&self, space: Option<&[String]>, more: &[&str], cancel: &Cancel) -> Result<Url> {
        let known = self.known(cancel)?;
        let mut url = self.base.clone();
        let mut path = url.path_segments_mut().expect("it has a host");
        path.extend(&known.prefix).push("namespaces");
        if let Some(space) = space {
            path.push(&space.join(&known.separator));
        }
        path.extend(more);
        drop(path);
        Ok(url)
    }

    /// All pages of a listing. `None` if there is nothing at this address.
    fn pages(&self, url: &Url, key: &str, cancel: &Cancel) -> Result<Option<Vec<Value>>> {
        let (mut out, mut token) = (vec![], String::new());
        loop {
            let mut page = url.clone();
            page.query_pairs_mut().append_pair("pageToken", &token);
            let Some(mut answer) = self.get::<Value>(page, cancel)? else { return Ok(None) };
            if let Value::Array(all) = answer[key].take() {
                out.extend(all);
            }
            match answer["next-page-token"].as_str() {
                Some(next) if !next.is_empty() && next != token => token = next.into(),
                _ => return Ok(Some(out)),
            }
        }
    }

    /// Looks whether the catalog answers, and has the namespace if there is one to look for.
    pub fn check(&self, space: Option<&[String]>, cancel: &Cancel) -> Result<bool> {
        match space {
            Some(space) => {
                let url = self.url(Some(space), &[], cancel)?;
                Ok(self.get::<IgnoredAny>(url, cancel)?.is_some())
            }
            None => self.get::<IgnoredAny>(self.url(None, &[], cancel)?, cancel).map(|_| true),
        }
    }

    /// The namespaces in this one, or the highest.
    pub fn spaces(&self, above: Option<&[String]>, cancel: &Cancel) -> Result<Vec<Vec<String>>> {
        let separator = self.known(cancel)?.separator;
        let mut url = self.url(None, &[], cancel)?;
        if let Some(above) = above {
            url.query_pairs_mut().append_pair("parent", &above.join(&separator));
        }
        let all = self.pages(&url, "namespaces", cancel)?.unwrap_or_default();
        let all = all.into_iter().filter_map(|v| serde_json::from_value::<Vec<String>>(v).ok());
        // A catalog that does not know levels would give the same ones for ever.
        let deep = above.map_or(0, <[String]>::len);
        Ok(all.filter(|space| space.len() > deep).collect())
    }

    /// The names of the tables in a namespace.
    pub fn tables(&self, space: &[String], cancel: &Cancel) -> Result<Vec<String>> {
        let url = self.url(Some(space), &["tables"], cancel)?;
        let all = self.pages(&url, "identifiers", cancel)?.unwrap_or_default();
        Ok(all.iter().filter_map(|v| v["name"].as_str().map(String::from)).collect())
    }

    pub fn load(&self, table: &Ident, cancel: &Cancel) -> Result<Option<Loaded>> {
        let mut url = self.url(Some(&table.space), &["tables", &table.name], cancel)?;
        url.query_pairs_mut().append_pair("snapshots", "all");
        self.get(url, cancel).map_err(|e| e.context(format!("table {table}")))
    }

    fn make(&self, space: &[String], cancel: &Cancel) -> Result<()> {
        for n in 1..=space.len() {
            let body = json!({"namespace": space[..n], "properties": {}});
            let url = self.url(None, &[], cancel)?;
            match self.send(What::Write, (Method::POST, url, Some(&body)), cancel) {
                Ok(_) | Err(Problem::Changed) => {}
                Err(problem) => {
                    let e = self.plain(problem);
                    return Err(e.context(format!("creating namespace {}", space[..n].join("."))));
                }
            }
        }
        Ok(())
    }

    /// Asks for a table that nobody sees yet, to learn where it will be. Creates its namespace.
    pub fn stage(&self, table: &Ident, cancel: &Cancel) -> Result<Loaded> {
        let body = json!({
            "name": table.name, "stage-create": true,
            "schema": {"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "elver", "type": "int", "required": false}]},
            "properties": {"format-version": "2"},
        });
        let send = || {
            let url = self.url(Some(&table.space), &["tables"], cancel)?;
            Ok(self.send(What::Write, (Method::POST, url, Some(&body)), cancel))
        };
        let named = |e: Error| e.context(format!("creating table {table}"));
        let answer = match send().map_err(named)? {
            Err(Problem::Missing) => {
                self.make(&table.space, cancel)?;
                send().map_err(named)?
            }
            other => other,
        };
        let answer = answer.map_err(|p| named(self.plain(p)))?;
        let loaded: Loaded = serde_json::from_slice(&answer)
            .map_err(|e| named(Error::fatal(format!("the catalog gives no valid answer: {e}"))))?;
        Ok(loaded)
    }

    /// Changes a table in one step. `false` if it is no longer as `requirements` say. The error is
    /// `CommitUnknown` if the catalog may have done it.
    pub fn commit(
        &self,
        table: &Ident,
        requirements: &[Value],
        updates: &[Value],
        cancel: &Cancel,
    ) -> Result<bool> {
        let body = json!({
            "identifier": {"namespace": table.space, "name": table.name},
            "requirements": requirements, "updates": updates,
        });
        let url = self.url(Some(&table.space), &["tables", &table.name], cancel)?;
        let named = |e: Error| e.context(format!("table {table}"));
        let send = || self.send(What::Write, (Method::POST, url.clone(), Some(&body)), cancel);
        let mut answer = send();
        let creates = requirements.iter().any(|r| r["type"] == "assert-create");
        if creates && matches!(answer, Err(Problem::Missing)) {
            // Some catalogs look for the namespace only now.
            self.make(&table.space, cancel)?;
            answer = send();
        }
        match answer {
            Ok(_) => Ok(true),
            Err(Problem::Changed) => Ok(false),
            Err(Problem::Missing) => {
                let why = "it is gone from the catalog; load it again";
                Err(named(Error::new(ErrorClass::Transient, why)))
            }
            Err(Problem::Failed { error, maybe: true }) => {
                Err(named(Error::new(ErrorClass::CommitUnknown, error.message)))
            }
            Err(Problem::Failed { error, .. }) => Err(named(error)),
        }
    }
}
