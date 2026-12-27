//! Object stores and the web: how one is addressed, and what `storage` in a pipeline file says about it.

use crate::settings::{self, Setting, SettingKind};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cloud {
    S3,
    Gcs,
    Azure,
    /// A file at a web address, which can only be read.
    Web,
}

impl Cloud {
    /// What a user may say about a store of this kind.
    pub fn settings(self) -> Vec<Setting> {
        let text = |name, help| Setting::optional(name, SettingKind::Text, help);
        let endpoint = text("endpoint", "Address of the server, if it is not the usual one");
        match self {
            Self::S3 => vec![
                text("region", "Region of the bucket. Found by asking if left out"),
                endpoint,
                text("access_key_id", "Name of an access key"),
                text("secret_access_key", "The access key itself").secret(),
                text("session_token", "Goes with a temporary access key").secret(),
                text("profile", "Profile of the AWS command line tool to use"),
                text("role", "Role to take on, as in arn:aws:iam::123456789012:role/elver"),
            ],
            Self::Gcs => {
                vec![
                    text("credentials", "Path of a file with credentials, not its content"),
                    endpoint,
                ]
            }
            Self::Azure => vec![
                text("account", "Name of the storage account"),
                endpoint,
                text("account_key", "Key of the storage account").secret(),
                text("sas_token", "Shared access signature").secret(),
                text("tenant_id", "Tenant of an application"),
                text("client_id", "Id of an application or a managed identity"),
                text("client_secret", "Secret of an application").secret(),
            ],
            Self::Web => vec![
                Setting::optional(
                    "headers",
                    SettingKind::Json,
                    "Headers to send, as for a login, like Authorization: Bearer ${TOKEN}",
                )
                .secret(),
                text("query", "What follows ? in the address, if that is secret").secret(),
                Setting::optional(
                    "allow_http",
                    SettingKind::Bool,
                    "Allow http://, where anybody on the way can read and change the data",
                ),
            ],
        }
    }

    fn scheme(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gs",
            Self::Azure => "az",
            Self::Web => "https",
        }
    }
}

/// Of an object, a folder or a whole bucket.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Address {
    pub cloud: Cloud,
    /// A container on Azure, and `https://host` on the web. Only empty in `storage`, where that means
    /// all of them.
    pub bucket: String,
    /// On Azure, if the address names it.
    pub account: Option<String>,
    /// Without `/` at either end. Empty for the whole bucket.
    pub key: String,
    /// What follows `?` in a web address. Not shown, as some addresses have a login in it.
    pub query: Option<String>,
}

const DFS: &str = ".dfs.core.windows.net";

impl Address {
    /// Whether this is an address at all, and not a path on disk.
    pub fn looks_like(text: &str) -> bool {
        text.split_once("://").is_some_and(|(scheme, _)| {
            !scheme.is_empty() && scheme.chars().all(|c| c.is_ascii_alphanumeric())
        })
    }

    /// Errors do not quote what could be a password.
    pub fn parse(text: &str) -> Result<Self> {
        let address = Self::pattern(text)?;
        if address.bucket.is_empty() {
            let what = if address.cloud == Cloud::Azure { "container" } else { "bucket" };
            let scheme = address.cloud.scheme();
            return Err(Error::config(format!(
                "the address names no {what}: write {scheme}://{what}/folder"
            )));
        }
        Ok(address)
    }

    /// The same, but it may stand for all buckets, as `s3://` does.
    fn pattern(text: &str) -> Result<Self> {
        let refuse = |why: &str| Err(Error::config(why.to_owned()));
        let known = "expected s3://bucket/folder, gs://bucket/folder, az://container/folder or \
                     https://host/file";
        let Some((scheme, rest)) = text.split_once("://") else {
            return refuse(&format!("this is not an address of a cloud store: {known}"));
        };
        let cloud = match scheme {
            "s3" => Cloud::S3,
            "gs" => Cloud::Gcs,
            "az" | "abfss" => Cloud::Azure,
            "s3a" | "s3n" => return refuse("write s3:// in place of s3a:// or s3n://"),
            "gcs" => return refuse("write gs:// in place of gcs://"),
            "http" | "https" => return Self::web(scheme, rest),
            "azure" | "abfs" | "wasb" | "wasbs" => {
                return refuse("write az://container/folder for Azure")
            }
            _ => return refuse(&format!("unknown kind of address: {known}")),
        };
        let (host, key) = rest.split_once('/').unwrap_or((rest, ""));
        let (bucket, account) = match host.split_once('@') {
            Some((bucket, host)) if scheme == "abfss" => {
                let account = host.strip_suffix(DFS).filter(|a| name(a));
                let Some(account) = account else {
                    return refuse(&format!("expected abfss://container@account{DFS}/folder"));
                };
                (bucket, Some(account.to_owned()))
            }
            None if scheme == "abfss" => {
                return refuse(&format!("expected abfss://container@account{DFS}/folder"));
            }
            _ => (host, None),
        };
        let signed = key.split_once('?').is_some_and(|(_, query)| query.contains('='));
        if bucket.contains([':', '@']) || signed || bucket.contains('?') {
            return refuse(
                "the address contains credentials, which do not belong in a path: put them under \
                 `storage`",
            );
        }
        if !bucket.is_empty() && !name(bucket) {
            return refuse("a bucket or container has only letters, digits, `-`, `_` and `.`");
        }
        let key = key.trim_end_matches('/');
        if key.split('/').any(|part| part == "." || part == "..")
            || (!key.is_empty() && key.split('/').any(str::is_empty))
        {
            return refuse("a cloud address cannot contain //, /./ or /../");
        }
        if bucket.is_empty() && !key.is_empty() {
            return refuse("the address names a folder but no bucket");
        }
        Ok(Self { cloud, bucket: bucket.into(), account, key: key.into(), query: None })
    }

    fn web(scheme: &str, rest: &str) -> Result<Self> {
        let refuse = |why: &str| Err(Error::config(why.to_owned()));
        let rest = rest.split('#').next().unwrap_or_default();
        let (rest, query) = rest.split_once('?').map_or((rest, None), |(a, q)| (a, Some(q)));
        let (host, key) = rest.split_once('/').unwrap_or((rest, ""));
        let host = host.to_ascii_lowercase();
        // Those of presigned addresses and the usual ones of web services.
        let secret = |pair: &str| {
            let name = pair.split('=').next().unwrap_or_default().to_ascii_lowercase();
            name == "sig"
                || name == "key"
                || ["signature", "token", "secret", "password", "apikey", "api_key", "api-key"]
                    .iter()
                    .any(|s| name.contains(s))
        };
        if host.contains('@') || query.is_some_and(|q| q.split('&').any(secret)) {
            return refuse(
                "the address contains credentials, which do not belong in a path: put them under \
                 `storage` as `headers` or `query`",
            );
        }
        let port = |c: char| c.is_ascii_digit();
        let named = match host.rsplit_once(':') {
            Some((h, p)) => name(h) && !p.is_empty() && p.chars().all(port),
            None => name(&host),
        };
        if !named {
            return refuse("a web address is like https://host/folder/file.csv");
        }
        if text_is_odd(key) || query.is_some_and(text_is_odd) {
            return refuse(
                "write spaces and other special characters in a web address as %20 and so on",
            );
        }
        if key.split('/').any(|part| part == "." || part == "..") {
            return refuse("a web address cannot contain /./ or /../");
        }
        Ok(Self {
            cloud: Cloud::Web,
            bucket: format!("{scheme}://{host}"),
            account: None,
            key: key.trim_end_matches('/').into(),
            query: query.filter(|q| !q.is_empty()).map(String::from),
        })
    }

    /// Whether `other` is this or something below it.
    fn covers(&self, other: &Self) -> bool {
        let below = other.key.strip_prefix(&self.key);
        self.cloud == other.cloud
            && (self.bucket.is_empty() || self.bucket == other.bucket)
            && (self.account.is_none() || self.account == other.account)
            && below.is_some_and(|b| self.key.is_empty() || b.is_empty() || b.starts_with('/'))
    }

    /// The bucket alone, which is how messages name a store.
    pub fn store(&self) -> Self {
        self.at("")
    }

    /// Something else in the same bucket.
    pub fn at(&self, key: impl Into<String>) -> Self {
        Self { key: key.into(), query: None, ..self.clone() }
    }
}

/// Whether a web address must have it encoded.
fn text_is_odd(text: &str) -> bool {
    text.chars().any(|c| !c.is_ascii_graphic() || "\"<>\\^`{|}".contains(c))
}

fn name(text: &str) -> bool {
    let ok = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    !text.is_empty() && text.chars().all(ok)
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.account {
            Some(account) => write!(f, "abfss://{}@{account}{DFS}", self.bucket)?,
            None if self.cloud == Cloud::Web => f.write_str(&self.bucket)?,
            None => write!(f, "{}://{}", self.cloud.scheme(), self.bucket)?,
        }
        if !self.key.is_empty() {
            write!(f, "/{}", self.key)?;
        }
        Ok(())
    }
}

/// Everything under `storage` in a pipeline file: settings by address.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Storage(BTreeMap<String, Value>);

impl fmt::Debug for Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Storage({}, settings hidden)",
            self.0.keys().cloned().collect::<Vec<_>>().join(", ")
        )
    }
}

impl Storage {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Checks one entry and keeps it. Values are never quoted in errors.
    pub fn add(&mut self, address: &str, settings: Value) -> Result<()> {
        let address = Address::pattern(address)?;
        if address.query.is_some() {
            return Err(Error::config("write the address without ? and what follows"));
        }
        let settings = settings::validate(&address.cloud.settings(), settings)?;
        check(address.cloud, &settings)?;
        if address.account.is_some() && settings.get("account").is_some() {
            return Err(Error::config("the address names the account already"));
        }
        if self.0.insert(address.to_string(), settings).is_some() {
            return Err(Error::config("this address is listed twice"));
        }
        Ok(())
    }

    /// What a user said about the store of `address`: the entry with the longest address that it
    /// is in. Null if there is none.
    pub fn of(&self, address: &Address) -> &Value {
        let fits = self.0.iter().filter_map(|(a, settings)| {
            let entry = Address::pattern(a).ok().filter(|a| a.covers(address))?;
            Some((entry.key.len(), entry.bucket.len(), entry.account.is_some(), settings))
        });
        let best = fits.max_by_key(|(key, bucket, account, _)| (*key, *bucket, *account));
        best.map_or(&Value::Null, |(.., settings)| settings)
    }

    /// All settings, for hiding them.
    pub fn all(&self) -> impl Iterator<Item = &Value> {
        self.0.values()
    }

    /// The values that must not appear in any message.
    pub fn secrets(&self) -> Vec<String> {
        let mut secrets = vec![];
        for (address, settings) in &self.0 {
            // One that cannot be read says nothing about which of its settings are secret.
            let known = Address::pattern(address).map(|a| a.cloud.settings()).unwrap_or_default();
            for (name, value) in settings.as_object().into_iter().flatten() {
                let harmless = known.iter().any(|s| s.name == *name && !s.secret);
                if !harmless {
                    texts(value, &mut secrets);
                }
            }
        }
        secrets
    }
}

fn texts(value: &Value, all: &mut Vec<String>) {
    match value {
        Value::String(text) => {
            all.push(text.clone());
            // The second half of `Bearer abc` alone is as secret.
            all.extend(text.split_once(' ').map(|(_, rest)| rest.to_owned()));
        }
        Value::Object(map) => map.values().for_each(|v| texts(v, all)),
        Value::Array(list) => list.iter().for_each(|v| texts(v, all)),
        _ => {}
    }
}

/// What the kinds of the single settings do not say.
fn check(cloud: Cloud, settings: &Value) -> Result<()> {
    let text = |name: &str| settings.get(name).and_then(Value::as_str);
    let has = |name: &str| text(name).is_some();
    let refuse = |why: &str| Err(Error::config(why.to_owned()));
    if let Some(empty) = settings.as_object().into_iter().flatten().find(|(_, v)| *v == "") {
        return refuse(&format!("setting {:?} is empty", empty.0));
    }
    if let Some(endpoint) = text("endpoint") {
        let host = endpoint.strip_prefix("https://").or_else(|| endpoint.strip_prefix("http://"));
        if host.is_none_or(|h| h.is_empty() || h.contains(['@', '?', '#'])) {
            return refuse("setting \"endpoint\" must be like https://host or http://host:port");
        }
    }
    let needs = |a: &str, b: &str| match has(a) && !has(b) {
        true => refuse(&format!("setting {a:?} needs {b:?} too")),
        false => Ok(()),
    };
    let one_of = |names: &[&str]| match names.iter().filter(|n| has(n)).count() {
        0 | 1 => Ok(()),
        _ => refuse(&format!("use only one of the settings {}", names.join(", "))),
    };
    match cloud {
        Cloud::S3 => {
            needs("access_key_id", "secret_access_key")?;
            needs("secret_access_key", "access_key_id")?;
            needs("session_token", "access_key_id")?;
            one_of(&["access_key_id", "profile"])
        }
        Cloud::Gcs => match text("credentials").is_some_and(|c| c.trim_start().starts_with('{')) {
            true => refuse("setting \"credentials\" must be the path of a file, not its content"),
            false => Ok(()),
        },
        Cloud::Azure => {
            needs("client_secret", "client_id")?;
            needs("client_secret", "tenant_id")?;
            one_of(&["account_key", "sas_token", "client_id"])
        }
        Cloud::Web => {
            let headers = settings.get("headers").filter(|h| !h.is_null());
            let word = |c: char| c.is_ascii_alphanumeric() || "-_".contains(c);
            let fine = |(name, value): (&String, &Value)| {
                let value = value.as_str().unwrap_or_default();
                !name.is_empty()
                    && name.chars().all(word)
                    && !value.is_empty()
                    && value.chars().all(|c| c == ' ' || c.is_ascii_graphic())
            };
            match headers {
                Some(h) if !h.as_object().is_some_and(|h| h.iter().all(fine)) => {
                    refuse("setting \"headers\" must be a mapping of names to texts")
                }
                _ => Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn addresses_are_read_and_written() {
        for text in [
            "s3://lake",
            "s3://lake/raw/a b=1/x.csv",
            "gs://b_1.c/x",
            "az://exports/x",
            "abfss://c@acct.dfs.core.windows.net/x/y",
            "https://example.com/a%20b/x.csv.gz",
            "http://localhost:8080/x",
        ] {
            assert_eq!(Address::parse(text).unwrap().to_string(), text);
            assert!(Address::looks_like(text));
        }
        let a = Address::parse("s3://lake/raw/").unwrap();
        assert_eq!((a.key.as_str(), a.store().to_string()), ("raw", "s3://lake".into()));
        assert_eq!(a.at("x").to_string(), "s3://lake/x");
        let sheet = "https://docs.example.com/d/e/2P-x/pub?gid=0&single=true&output=csv#part";
        let sheet = Address::parse(sheet).unwrap();
        assert_eq!(sheet.query.as_deref(), Some("gid=0&single=true&output=csv"));
        assert_eq!(sheet.to_string(), "https://docs.example.com/d/e/2P-x/pub");
        assert_eq!(sheet.store().to_string(), "https://docs.example.com");
        assert!(!Address::looks_like("data/x.csv") && !Address::looks_like("a/b://c"));
    }

    #[test]
    fn a_bad_address_says_what_to_write() {
        for (text, part) in [
            ("s3://", "names no bucket"),
            ("az:///x", "no bucket"),
            ("s3a://b/x", "write s3://"),
            ("gcs://b/x", "write gs://"),
            ("abfs://b/x", "write az://"),
            ("ftp://b/x", "expected s3://"),
            ("data/x", "expected s3://"),
            ("abfss://b/x", "abfss://container@account"),
            ("abfss://b@evil.example/x", "abfss://container@account"),
            ("s3://hunter2:hunter2@b/x", "contains credentials"),
            ("s3://hunter2@b/x", "contains credentials"),
            ("az://b/x?sv=1&sig=hunter2", "contains credentials"),
            ("s3://b?sig=hunter2", "contains credentials"),
            ("https://u:hunter2@h/x", "contains credentials"),
            ("https://h/x?a=1&X-Amz-Signature=hunter2", "contains credentials"),
            ("https://h/x?access_token=hunter2", "contains credentials"),
            ("https:///x", "is like https://"),
            ("https://h:port/x", "is like https://"),
            ("https://h/a b", "as %20"),
            ("https://h/a/../b", "cannot contain"),
            ("s3://b*/x", "only letters"),
            ("s3://b/x//y", "cannot contain //"),
            ("s3://b/../y", "cannot contain //"),
        ] {
            let e = Address::parse(text).unwrap_err().message;
            assert!(e.contains(part) && !e.contains("hunter2"), "{text}: {e}");
        }
    }

    fn storage(entries: &[(&str, Value)]) -> Storage {
        let mut storage = Storage::default();
        entries.iter().for_each(|(a, s)| storage.add(a, s.clone()).unwrap());
        storage
    }

    #[test]
    fn the_longest_address_that_fits_counts() {
        let region = |r: &str| json!({ "region": r });
        let s = storage(&[
            ("s3://", region("any")),
            ("s3://lake", region("lake")),
            ("s3://lake/raw/", region("raw")),
            ("az://c", json!({"account": "one"})),
            ("abfss://c@two.dfs.core.windows.net", json!({"client_id": "2"})),
        ]);
        let of = |a: &str| s.of(&Address::parse(a).unwrap()).clone();
        for (address, expected) in [
            ("s3://other/lake", "any"),
            ("s3://lake", "lake"),
            ("s3://lake/raw", "raw"),
            ("s3://lake/raw/x", "raw"),
            ("s3://lake/rawer", "lake"),
            ("s3://lake-2/raw", "any"),
        ] {
            assert_eq!(of(address), region(expected), "{address}");
        }
        assert_eq!(of("gs://lake"), Value::Null);
        assert_eq!(of("az://c/x"), json!({"account": "one"}));
        assert_eq!(of("abfss://c@two.dfs.core.windows.net/x"), json!({"client_id": "2"}));
        assert_eq!(of("abfss://c@three.dfs.core.windows.net/x"), json!({"account": "one"}));
    }

    #[test]
    fn mistakes_are_found_without_quoting_values() {
        let h = "hunter2";
        for (address, settings, part) in [
            ("s3://b", json!({"regoin": h}), "did you mean \"region\"?"),
            ("s3://b", json!({"account_key": h}), "unknown setting \"account_key\""),
            ("s3://b", json!({"access_key_id": h}), "needs \"secret_access_key\""),
            ("s3://b", json!({"secret_access_key": h}), "needs \"access_key_id\""),
            ("s3://b", json!({"session_token": h}), "needs \"access_key_id\""),
            ("s3://b", json!({"region": ""}), "\"region\" is empty"),
            ("s3://b", json!({"endpoint": h}), "must be like https://"),
            ("s3://b", json!({"endpoint": "https://u:hunter2@x"}), "must be like https://"),
            (
                "s3://b",
                json!({"access_key_id": h, "secret_access_key": h, "profile": h}),
                "only one of",
            ),
            ("gs://b", json!({"credentials": "{\"key\": \"hunter2\"}"}), "path of a file"),
            ("az://b", json!({"account_key": h, "sas_token": h}), "only one of"),
            ("az://b", json!({"client_secret": h, "client_id": h}), "needs \"tenant_id\""),
            ("abfss://b@a.dfs.core.windows.net", json!({"account": h}), "already"),
            ("s3://b", json!(h), "mapping"),
            ("https://h", json!({"headers": h}), "mapping of names"),
            ("https://h", json!({"headers": {"A": 1}}), "mapping of names"),
            ("https://h", json!({"headers": {"A": "hunter2\nB: x"}}), "mapping of names"),
            ("https://h/x?a=1", json!({"allow_http": true}), "without ?"),
        ] {
            let e = Storage::default().add(address, settings.clone()).unwrap_err().message;
            assert!(e.contains(part) && !e.contains(h), "{settings}: {e}");
        }
        let mut twice = storage(&[("s3://b", json!({"region": "x"}))]);
        assert!(twice.add("s3://b/", json!(null)).unwrap_err().message.contains("twice"));
    }

    #[test]
    fn secrets_are_known_and_hidden() {
        for cloud in [Cloud::S3, Cloud::Gcs, Cloud::Azure, Cloud::Web] {
            let address = format!("{}://b", cloud.scheme());
            for s in cloud.settings() {
                let value = match s.name.as_str() {
                    "headers" => json!({"X-Key": "hunter2"}),
                    _ => json!("hunter2"),
                };
                let sent = json!({ address.as_str(): { s.name.as_str(): value } });
                let storage: Storage = serde_json::from_value(sent).unwrap();
                assert!(!format!("{storage:?}").contains("hunter2"));
                assert_eq!(!storage.secrets().is_empty(), s.secret, "{}", s.name);
                assert_eq!(storage.all().count(), 1);
            }
        }
        let login = json!({"https://h": {"headers": {"Authorization": "Bearer abc"}}});
        let login: Storage = serde_json::from_value(login).unwrap();
        assert_eq!(login.secrets(), ["Bearer abc", "abc"]);
        // From a newer version, say.
        let odd: Storage = serde_json::from_value(json!({"r2://b": {"region": "x"}})).unwrap();
        assert_eq!(odd.secrets(), ["x"]);
        assert!(!odd.is_empty());
    }
}
