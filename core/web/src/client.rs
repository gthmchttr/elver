//! Requests. The login goes to the server of the description, and nowhere else.

use crate::api::{Api, Login, Texts};
use bytes::Bytes;
use elver_cloud::http::{tls, Patience, Problem, Seen, Sender, What};
use elver_sdk::protocol::storage::{Address, Cloud};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use reqwest::header::{self, HeaderMap, HeaderName, HeaderValue};
use reqwest::{redirect::Policy, Client as Http, Url};
use serde::de::IgnoredAny;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

const REDIRECTS: usize = 10;
/// Of one answer, which has to fit in memory.
const LARGEST: usize = 1 << 30;

pub struct Client {
    inner: Arc<Inner>,
    sender: Sender,
    pub url: Url,
}

struct Inner {
    http: Http,
    headers: HeaderMap,
    query: Texts,
}

/// An answer that is JSON, or nothing at all.
pub struct Answer {
    pub body: Bytes,
    /// The address of the next page in the header `Link`.
    pub next: Option<String>,
}

/// A server, without what else is in an address.
pub fn server(url: &Url) -> String {
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    format!("{}://{}{port}", url.scheme(), url.host_str().unwrap_or_default())
}

fn login(login: Option<&Login>) -> Result<(HeaderMap, Texts)> {
    let bad = || Error::config("login has a name or a value that a header cannot have");
    let (mut headers, mut query) = (HeaderMap::new(), Texts::new());
    let mut add = |name: &str, value: &str| {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| bad())?;
        let mut value = HeaderValue::from_str(value).map_err(|_| bad())?;
        value.set_sensitive(true);
        headers.insert(name, value);
        Ok::<_, Error>(())
    };
    match login {
        None => {}
        Some(Login::Bearer(token)) => add("authorization", &format!("Bearer {token}"))?,
        Some(Login::Basic { user, password }) => {
            add("authorization", &format!("Basic {}", base64(format!("{user}:{password}"))))?;
        }
        Some(Login::Header(all)) => all.iter().try_for_each(|(n, v)| add(n, v))?,
        Some(Login::Query(all)) => query.clone_from(all),
    }
    Ok((headers, query))
}

fn base64(text: String) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for part in text.as_bytes().chunks(3) {
        let bits =
            part.iter().fold(0, |bits, b| bits << 8 | u32::from(*b)) << (8 * (3 - part.len()));
        for i in 0..4 {
            let digit = DIGITS[(bits >> (18 - 6 * i) & 63) as usize];
            out.push(if i <= part.len() { digit.into() } else { '=' });
        }
    }
    out
}

/// What a server says about a request it refuses. It is the only hint there is at what is wrong.
fn reason(body: &[u8]) -> Option<String> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let names = ["reason", "message", "detail", "title", "error"];
    let error = body.get("error").filter(|e| e.is_object()).unwrap_or(&body);
    let text = names.iter().find_map(|n| error.get(n)?.as_str())?;
    Some(text.chars().filter(|c| !c.is_control()).take(200).collect())
}

/// The address with `rel="next"` in the header `Link`.
fn next(headers: &HeaderMap) -> Option<String> {
    let all = headers.get_all(header::LINK).iter().filter_map(|v| v.to_str().ok());
    let mut links = all.flat_map(|v| v.split('<').skip(1));
    links.find_map(|link| {
        let (address, about) = link.split_once('>')?;
        let next = about.split([';', ',']).any(|p| {
            let p = p.trim().to_ascii_lowercase();
            p.strip_prefix("rel=")
                .is_some_and(|r| r.trim_matches('"').split(' ').any(|r| r == "next"))
        });
        next.then(|| address.to_owned())
    })
}

impl Inner {
    async fn get(&self, mut url: Url) -> Result<Answer, Seen> {
        let start = server(&url);
        for _ in 0..=REDIRECTS {
            let mut asked = url.clone();
            if !self.query.is_empty() {
                // The address of a next page may have the login in it already.
                let others = url.query_pairs().filter(|(n, _)| !self.query.contains_key(&**n));
                let others: Vec<_> =
                    others.map(|(n, v)| (n.into_owned(), v.into_owned())).collect();
                asked.query_pairs_mut().clear().extend_pairs(others).extend_pairs(&self.query);
            }
            let request = self.http.get(asked).headers(self.headers.clone());
            let mut response = request.send().await.map_err(|e| Seen::web(&e))?;
            let status = response.status();
            let text = |name| response.headers().get(name).and_then(|v| v.to_str().ok());
            if status.is_redirection() {
                let to = text(header::LOCATION).and_then(|to| url.join(to).ok());
                url = to.ok_or_else(|| Seen::refused("it sends us on, but not where to"))?;
                if server(&url) != start {
                    let to = server(&url);
                    return Err(Seen::refused(&format!(
                        "it sends us on to {to}, and a login must not go there; if that is right, \
                         set it as the url"
                    )));
                }
                continue;
            }
            let pause = text(header::RETRY_AFTER).map(str::to_owned);
            let next = next(response.headers());
            let mut body = vec![];
            while let Some(part) = response.chunk().await.map_err(|e| Seen::web(&e))? {
                body.extend_from_slice(&part);
                if body.len() > LARGEST {
                    return Err(Seen::refused(
                        "an answer has more than 1 GB; ask for smaller pages",
                    ));
                }
            }
            if status.is_success() {
                // Half an answer and a page of a proxy pass, so they are asked for again.
                let whole = body.is_empty() || serde_json::from_slice::<IgnoredAny>(&body).is_ok();
                let text = whole && std::str::from_utf8(&body).is_ok();
                let answer = Answer { body: body.into(), next };
                return text.then_some(answer).ok_or_else(Seen::garbled);
            }
            let code = status.as_u16();
            if status.is_client_error() && !matches!(code, 401 | 403 | 408 | 429) {
                // An encoded login would not be recognized in it.
                let why = reason(&body).filter(|_| self.query.is_empty());
                let why = why.map(|w| format!(", {w:?}")).unwrap_or_default();
                return Err(Seen::refused(&format!("it answers {code} to {}{why}", url.path())));
            }
            return Err(Seen::status(code).pause(pause.as_deref()));
        }
        Err(Seen::refused("it sends us on again and again"))
    }
}

impl Client {
    pub fn new(api: &Api, address: &str) -> Result<Self> {
        let refuse = |why: String| Err(Error::config(why));
        // Not repeated, as it may have a password in it.
        let Ok(mut url) = Url::parse(address) else {
            return refuse("url must look like https://api.example.com/v1".into());
        };
        let plain = url.username().is_empty() && url.password().is_none();
        if url.host_str().is_none() || !plain || url.query().is_some() {
            return refuse(
                "url must be an address without a login or a ? in it; those go into login and \
                 params"
                    .into(),
            );
        }
        match url.scheme() {
            "https" => {}
            "http" if api.allow_http => {}
            "http" => {
                return refuse(format!(
                    "{} is not encrypted: anybody on the way can read and change the data. Use \
                     https://, or set allow_http: true",
                    server(&url)
                ))
            }
            _ => return refuse("url must begin with https://".into()),
        }
        let path = url.path().trim_end_matches('/').to_owned();
        url.set_path(&path);
        // The login belongs to the server of `url`; a stream or registry address
        // on another server gets none of it.
        let own = std::iter::once(&api.url)
            .chain(&api.login_also)
            .any(|own| Url::parse(own).is_ok_and(|own| server(&own) == server(&url)));
        let (headers, query) = login(api.login.as_ref().filter(|_| own))?;
        tls();
        // Redirects are followed by us, as the library would take the login along.
        let http = Http::builder()
            .user_agent(concat!("elver/", env!("CARGO_PKG_VERSION")))
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| Error::fatal("cannot prepare connections to the web"))?;
        let address = Address {
            cloud: Cloud::Web,
            bucket: server(&url),
            account: None,
            key: String::new(),
            query: None,
        };
        let hint = match api.login.as_ref().filter(|_| own) {
            Some(_) => {
                "it does not accept the login in the settings, or the login may not see this"
            }
            None => "the settings have none",
        };
        let sender = Sender::new(address, hint.into(), Patience::default());
        let sender = sender.limited(api.at_once, api.limit);
        Ok(Self { inner: Arc::new(Inner { http, headers, query }), sender, url })
    }

    pub fn get(&self, url: &Url, cancel: &Cancel) -> Result<Answer> {
        let answer = self.sender.send(What::Read, cancel, || {
            let (inner, url) = (self.inner.clone(), url.clone());
            async move { inner.get(url).await }
        });
        answer.map_err(|problem| match problem {
            Problem::Failed { error, .. } => error,
            _ => Error::new(ErrorClass::Fatal, "the server refused a request"),
        })
    }

    /// The address of a next page, which must be on the same server.
    pub fn follow(&self, from: &Url, to: &str) -> Result<Url> {
        let url = from
            .join(to)
            .map_err(|_| Error::fatal("the address of the next page cannot be understood"))?;
        if server(&url) != server(&self.url) {
            return Err(Error::fatal(format!(
                "the next page is on another server, {}; nothing was sent there, as a login must \
                 not leave {}",
                server(&url),
                server(&self.url)
            )));
        }
        Ok(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_is_padded() {
        for (text, code) in
            [("", ""), ("a", "YQ=="), ("me", "bWU="), ("a:b", "YTpi"), ("a:bc", "YTpiYw==")]
        {
            assert_eq!(base64(text.into()), code);
        }
    }

    #[test]
    fn a_login_only_goes_to_the_server_of_the_url() {
        let api: Api = serde_json::from_value(serde_json::json!({
            "url": "https://api.example.com/v1",
            "login": {"bearer": "SECRET"},
            "streams": {},
        }))
        .unwrap();
        let own = Client::new(&api, "https://api.example.com/v1").unwrap();
        assert!(own.inner.headers.contains_key(header::AUTHORIZATION));
        let other = Client::new(&api, "https://elsewhere.example.com/v1").unwrap();
        assert!(!other.inner.headers.contains_key(header::AUTHORIZATION));
        assert!(other.inner.query.is_empty());
        // An API on two servers says so, and only those two get the login.
        let api: Api = serde_json::from_value(serde_json::json!({
            "url": "https://api.example.com/v1",
            "login": {"bearer": "SECRET"},
            "login_also": ["https://archive.example.com/v1"],
            "streams": {},
        }))
        .unwrap();
        let archive = Client::new(&api, "https://archive.example.com/v1").unwrap();
        assert!(archive.inner.headers.contains_key(header::AUTHORIZATION));
    }

    #[test]
    fn the_next_link_is_found_among_others() {
        let find = |text: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::LINK, text.parse().unwrap());
            next(&headers)
        };
        let two = r#"<https://a/?p=1>; rel="prev", <https://a/?p=3>; title="x"; rel="next last""#;
        assert_eq!(find(two).as_deref(), Some("https://a/?p=3"));
        assert_eq!(find("</b>; rel=next").as_deref(), Some("/b"));
        assert_eq!(find(r#"<https://a/?p=1>; rel="last""#), None);
    }
}
