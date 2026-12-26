//! How to reach the server: a URL, separate fields, or both, with the fields winning.

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tls {
    Disable,
    /// Encrypts if the server can. Protects against nobody who can change traffic.
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Binding {
    Disable,
    Prefer,
    Require,
}

/// Which of several hosts will do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wanted {
    Any,
    ReadWrite,
    ReadOnly,
    Primary,
    Standby,
}

/// Never derive `Debug`: it holds the password.
#[derive(Clone)]
pub struct Settings {
    pub hosts: Vec<(String, u16)>,
    pub database: String,
    pub user: String,
    pub password: Option<String>,
    pub tls: Tls,
    pub root_cert: Option<PathBuf>,
    pub client_cert: Option<(PathBuf, PathBuf)>,
    pub binding: Binding,
    pub wanted: Wanted,
    pub connect_timeout: Duration,
    pub application: String,
}

const TLS_MODES: [&str; 5] = ["disable", "prefer", "require", "verify-ca", "verify-full"];

pub fn connection() -> Vec<Setting> {
    use SettingKind::{Choice, Int, Text};
    let modes = Choice { options: TLS_MODES.map(String::from).to_vec() };
    let all = vec![
        Setting::optional(
            "url",
            Text,
            "postgres://user:password@host:5432/database?sslmode=verify-full; the other settings \
             win over its parts",
        )
        .secret(),
        Setting::optional(
            "host",
            Text,
            "server name, address or socket directory; default localhost",
        ),
        Setting::optional("port", Int, "default 5432"),
        Setting::optional("database", Text, "default: the name of the user"),
        Setting::optional("user", Text, "default postgres"),
        Setting::optional("password", Text, "password of the user").secret(),
        Setting::optional(
            "sslmode",
            modes,
            "default prefer; verify-full is the only one that is safe on an untrusted network",
        ),
        Setting::optional(
            "sslrootcert",
            Text,
            "PEM file of the authority to trust; default: those the operating system trusts",
        ),
        Setting::optional("sslcert", Text, "PEM file with a client certificate; needs sslkey"),
        Setting::optional("sslkey", Text, "PEM file with the key of the client certificate"),
        Setting::optional("connect_timeout", Int, "seconds to wait for one server; default 10"),
    ];
    all.into_iter().map(Setting::shared).collect()
}

fn percent_decode(text: &str) -> Result<String> {
    let bad = || Error::config("setting \"url\" has a bad % escape; write % itself as %25");
    let (bytes, mut out, mut i) = (text.as_bytes(), vec![], 0);
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = text.get(i + 1..i + 3).filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit()));
            out.push(u8::from_str_radix(hex.ok_or_else(bad)?, 16).map_err(|_| bad())?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| bad())
}

/// `host`, `host:port`, `[v6]:port`.
fn host_port(text: &str) -> Result<(String, Option<u16>)> {
    let bad = || Error::config("setting \"url\" has an unreadable port");
    let (host, port) = match text.strip_prefix('[').and_then(|t| t.split_once(']')) {
        Some((host, rest)) => (host, rest.strip_prefix(':')),
        None => match text.rsplit_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (text, None),
        },
    };
    let port = port.filter(|p| !p.is_empty()).map(|p| p.parse().map_err(|_| bad())).transpose()?;
    Ok((percent_decode(host)?, port))
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        let mut s = Self {
            hosts: vec![],
            database: String::new(),
            user: String::new(),
            password: None,
            tls: Tls::Prefer,
            root_cert: None,
            client_cert: None,
            binding: Binding::Prefer,
            wanted: Wanted::Any,
            connect_timeout: Duration::from_secs(10),
            application: "elver".into(),
        };
        let (mut cert, mut key) = (None, None);
        if let Some(url) = config["url"].as_str() {
            for (name, value) in s.read_url(url)? {
                match name.as_str() {
                    "sslcert" => cert = Some(value),
                    "sslkey" => key = Some(value),
                    _ => s.set(&name, &value)?,
                }
            }
        }
        for name in ["host", "database", "user", "password", "sslmode", "sslrootcert"] {
            if let Some(value) = config[name].as_str() {
                s.set(name, value)?;
            }
        }
        if let Some(port) = config["port"].as_i64() {
            let bad = |_| Error::config("setting \"port\" must be between 1 and 65535");
            let port = u16::try_from(port).map_err(bad)?;
            if s.hosts.is_empty() {
                s.hosts.push((String::new(), port));
            }
            s.hosts.iter_mut().for_each(|h| h.1 = port);
        }
        if let Some(seconds) = config["connect_timeout"].as_i64() {
            s.connect_timeout = Duration::from_secs(seconds.clamp(1, 3600) as u64);
        }
        cert = config["sslcert"].as_str().map(String::from).or(cert);
        key = config["sslkey"].as_str().map(String::from).or(key);
        s.client_cert = match (cert, key) {
            (Some(cert), Some(key)) => Some((cert.into(), key.into())),
            (None, None) => None,
            _ => return Err(Error::config("sslcert and sslkey must be given together")),
        };
        if s.hosts.is_empty() {
            s.hosts.push((String::new(), 5432));
        }
        for (host, _) in &mut s.hosts {
            if host.is_empty() {
                *host = "localhost".into();
            }
        }
        if s.user.is_empty() {
            s.user = "postgres".into();
        }
        if s.database.is_empty() {
            s.database = s.user.clone();
        }
        // As in every Postgres client: naming an authority means it should be checked.
        if s.tls == Tls::Require && s.root_cert.is_some() {
            s.tls = Tls::VerifyCa;
        }
        Ok(s)
    }

    /// Takes the parts before `?` and returns the parameters after it. Never quotes any of it.
    fn read_url(&mut self, url: &str) -> Result<Vec<(String, String)>> {
        let rest = url.strip_prefix("postgres://").or_else(|| url.strip_prefix("postgresql://"));
        let rest = rest.ok_or_else(|| {
            Error::config("setting \"url\" must start with postgres:// or postgresql://")
        })?;
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (login, rest) = match rest.rsplit_once('@') {
            Some((login, rest)) => (Some(login), rest),
            None => (None, rest),
        };
        let (hosts, database) = rest.split_once('/').unwrap_or((rest, ""));
        if let Some(login) = login {
            let (user, password) = match login.split_once(':') {
                Some((user, password)) => (user, Some(password)),
                None => (login, None),
            };
            self.user = percent_decode(user)?;
            self.password = password.map(percent_decode).transpose()?;
        }
        self.database = percent_decode(database)?;
        for host in hosts.split(',').filter(|h| !h.is_empty()) {
            let (host, port) = host_port(host)?;
            self.hosts.push((host, port.unwrap_or(5432)));
        }
        let pair = |p: &str| {
            let (name, value) = p.split_once('=').unwrap_or((p, ""));
            Ok((percent_decode(name)?, percent_decode(value)?))
        };
        query.split('&').filter(|p| !p.is_empty()).map(pair).collect()
    }

    fn set(&mut self, name: &str, value: &str) -> Result<()> {
        let bad = |options: &str| Err(Error::config(format!("{name} must be one of {options}")));
        match name {
            "host" => {
                let port = self.hosts.first().map_or(5432, |h| h.1);
                self.hosts = value.split(',').map(|h| (h.trim().into(), port)).collect();
            }
            "port" => {
                let Ok(port) = value.parse() else { return bad("1 to 65535") };
                if self.hosts.is_empty() {
                    self.hosts.push((String::new(), port));
                }
                self.hosts.iter_mut().for_each(|h| h.1 = port);
            }
            "database" | "dbname" => self.database = value.into(),
            "user" => self.user = value.into(),
            "password" => self.password = Some(value.into()),
            "sslmode" => {
                self.tls = match value {
                    "disable" => Tls::Disable,
                    // `allow` prefers no encryption. Preferring it is at least as good.
                    "allow" | "prefer" => Tls::Prefer,
                    "require" => Tls::Require,
                    "verify-ca" => Tls::VerifyCa,
                    "verify-full" => Tls::VerifyFull,
                    _ => return bad(&TLS_MODES.join(", ")),
                }
            }
            "sslrootcert" if value == "system" => self.tls = Tls::VerifyFull,
            "sslrootcert" => self.root_cert = Some(value.into()),
            "channel_binding" => {
                self.binding = match value {
                    "disable" => Binding::Disable,
                    "prefer" => Binding::Prefer,
                    "require" => Binding::Require,
                    _ => return bad("disable, prefer, require"),
                }
            }
            "target_session_attrs" => {
                self.wanted = match value {
                    "any" => Wanted::Any,
                    "read-write" => Wanted::ReadWrite,
                    "read-only" => Wanted::ReadOnly,
                    "primary" => Wanted::Primary,
                    "standby" => Wanted::Standby,
                    _ => return bad("any, read-write, read-only, primary, standby"),
                }
            }
            "connect_timeout" => {
                let Ok(seconds) = value.parse::<u64>() else { return bad("0 to 3600") };
                self.connect_timeout = Duration::from_secs(seconds.clamp(1, 3600));
            }
            "application_name" => self.application = value.into(),
            // Elver sets these itself.
            "keepalives"
            | "keepalives_idle"
            | "keepalives_interval"
            | "keepalives_count"
            | "client_encoding"
            | "fallback_application_name" => {}
            _ => {
                let why = format!("setting \"url\" has the parameter {name:?}, which is not known");
                return Err(Error::config(why));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_url_is_taken_apart_and_separate_settings_win() {
        let url =
            "postgresql://us%40er:p%3A%2F@h1:1,[::1],h3:3/d%20b?sslmode=require&connect_timeout=7";
        let s = Settings::new(&json!({ "url": url })).unwrap();
        let hosts = [("h1".to_string(), 1), ("::1".into(), 5432), ("h3".into(), 3)];
        assert_eq!(s.hosts, hosts);
        assert_eq!((&*s.user, s.password.as_deref(), &*s.database), ("us@er", Some("p:/"), "d b"));
        assert_eq!((s.tls, s.connect_timeout.as_secs()), (Tls::Require, 7));
        let s = Settings::new(&json!({
            "url": url, "host": "other", "port": 9, "password": "x", "sslmode": "verify-full",
        }));
        let s = s.unwrap();
        assert_eq!((s.hosts, s.password.as_deref()), (vec![("other".into(), 9)], Some("x")));
        assert_eq!(s.tls, Tls::VerifyFull);
    }

    #[test]
    fn defaults_and_socket_directories() {
        let s = Settings::new(&json!({})).unwrap();
        assert_eq!((s.hosts, s.database), (vec![("localhost".into(), 5432)], "postgres".into()));
        let s = Settings::new(&json!({"url": "postgres://%2Frun%2Fpg/db"})).unwrap();
        assert_eq!(s.hosts, [("/run/pg".into(), 5432)]);
    }

    #[test]
    fn errors_never_quote_the_url() {
        for url in
            ["mysql://u:hunter2@h", "postgres://u:hunter2%zz@h", "postgres://u:hunter2@h:x/d"]
        {
            let e = Settings::new(&json!({ "url": url })).err().unwrap();
            assert!(!e.message.contains("hunter2"), "{e}");
        }
    }
}
