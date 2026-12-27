//! What connectors to a database server share: the settings that say how to reach it, as a URL,
//! separate fields, or both, with the fields winning. The feature `net` adds [`Stream`], for those
//! that speak the protocol of their server themselves.

use crate::protocol::settings::{Setting, SettingKind};
use crate::protocol::{Error, Result};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;

#[cfg(feature = "net")]
mod stream;
#[cfg(feature = "net")]
mod tls;
#[cfg(feature = "net")]
pub use stream::{Duplex, Stream, Wrap};

/// The names and meanings are those of Postgres, for every server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tls {
    Disable,
    /// Encrypts if the server can. Protects against nobody who can change traffic.
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

/// What differs between the systems.
pub struct System {
    /// What messages call it.
    pub name: &'static str,
    /// What a URL may start with, before `://`.
    pub schemes: &'static [&'static str],
    pub port: u16,
    pub user: &'static str,
    /// Help for the setting `host`.
    pub host: &'static str,
    /// Help for the setting `database`.
    pub database: &'static str,
}

/// Never derive `Debug`: it holds the password.
#[derive(Clone)]
pub struct Server {
    /// What messages call the system.
    pub system: &'static str,
    /// At least one.
    pub hosts: Vec<(String, u16)>,
    /// Empty if none was given.
    pub database: String,
    pub user: String,
    pub password: Option<String>,
    pub tls: Tls,
    pub root_cert: Option<PathBuf>,
    /// The certificate and its key.
    pub client_cert: Option<(PathBuf, PathBuf)>,
    pub connect_timeout: Duration,
}

const TLS_MODES: [&str; 5] = ["disable", "prefer", "require", "verify-ca", "verify-full"];

impl System {
    pub fn settings(&self) -> Vec<Setting> {
        use SettingKind::{Choice, Int, Text};
        let modes = Choice { options: TLS_MODES.map(String::from).to_vec() };
        let (scheme, port) = (self.schemes[0], self.port);
        let url = format!(
            "{scheme}://user:password@host:{port}/database?sslmode=verify-full; the other settings \
             win over its parts"
        );
        let all = vec![
            Setting::optional("url", Text, &url).secret(),
            Setting::optional("host", Text, self.host),
            Setting::optional("port", Int, &format!("default {port}")).between(1, 65_535),
            Setting::optional("database", Text, self.database),
            Setting::optional("user", Text, &format!("default {}", self.user)),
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
            Setting::optional("connect_timeout", Int, "seconds to wait for one server; default 10")
                .between(1, 3600),
        ];
        all.into_iter().map(Setting::shared).collect()
    }

    /// `other` is given each parameter of the URL that is not one of these settings, and says
    /// whether the system has it.
    pub fn read(
        &self,
        config: &Value,
        mut other: impl FnMut(&str, &str) -> Result<bool>,
    ) -> Result<Server> {
        let mut s = Server {
            system: self.name,
            hosts: vec![],
            database: String::new(),
            user: String::new(),
            password: None,
            tls: Tls::Prefer,
            root_cert: None,
            client_cert: None,
            connect_timeout: Duration::from_secs(10),
        };
        let (mut cert, mut key) = (None, None);
        if let Some(url) = config["url"].as_str() {
            for (name, value) in self.read_url(&mut s, url)? {
                match name.as_str() {
                    "sslcert" => cert = Some(value),
                    "sslkey" => key = Some(value),
                    _ if self.set(&mut s, &name, &value)? || other(&name, &value)? => {}
                    _ => {
                        let why = format!(
                            "setting \"url\" has the parameter {name:?}, which is not known"
                        );
                        return Err(Error::config(why));
                    }
                }
            }
        }
        for name in ["host", "database", "user", "password", "sslmode", "sslrootcert"] {
            if let Some(value) = config[name].as_str() {
                self.set(&mut s, name, value)?;
            }
        }
        if let Some(port) = config["port"].as_u64() {
            s.set_port(port as u16);
        }
        if let Some(seconds) = config["connect_timeout"].as_u64() {
            s.connect_timeout = Duration::from_secs(seconds);
        }
        cert = config["sslcert"].as_str().map(String::from).or(cert);
        key = config["sslkey"].as_str().map(String::from).or(key);
        s.client_cert = match (cert, key) {
            (Some(cert), Some(key)) => Some((cert.into(), key.into())),
            (None, None) => None,
            _ => return Err(Error::config("sslcert and sslkey must be given together")),
        };
        if s.hosts.is_empty() {
            s.hosts.push((String::new(), self.port));
        }
        for (host, _) in &mut s.hosts {
            if host.is_empty() {
                *host = "localhost".into();
            }
        }
        if s.user.is_empty() {
            s.user = self.user.into();
        }
        // As in every Postgres client: naming an authority means it should be checked.
        if s.tls == Tls::Require && s.root_cert.is_some() {
            s.tls = Tls::VerifyCa;
        }
        Ok(s)
    }

    /// Takes the parts before `?` and returns the parameters after it. Never quotes any of it.
    fn read_url(&self, s: &mut Server, url: &str) -> Result<Vec<(String, String)>> {
        let found = url.split_once("://").filter(|(scheme, _)| self.schemes.contains(scheme));
        let (_, rest) = found.ok_or_else(|| {
            let schemes: Vec<_> = self.schemes.iter().map(|s| format!("{s}://")).collect();
            Error::config(format!("setting \"url\" must start with {}", schemes.join(" or ")))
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
            s.user = percent_decode(user)?;
            s.password = password.map(percent_decode).transpose()?;
        }
        s.database = percent_decode(database)?;
        for host in hosts.split(',').filter(|h| !h.is_empty()) {
            let (host, port) = host_port(host)?;
            s.hosts.push((host, port.unwrap_or(self.port)));
        }
        let pair = |p: &str| {
            let (name, value) = p.split_once('=').unwrap_or((p, ""));
            Ok((percent_decode(name)?, percent_decode(value)?))
        };
        query.split('&').filter(|p| !p.is_empty()).map(pair).collect()
    }

    /// Returns whether there is such a setting.
    fn set(&self, s: &mut Server, name: &str, value: &str) -> Result<bool> {
        match name {
            "host" => {
                let port = s.hosts.first().map_or(self.port, |h| h.1);
                s.hosts = value.split(',').map(|h| (h.trim().into(), port)).collect();
            }
            "port" => s.set_port(value.parse().map_err(|_| one_of(name, "1 to 65535"))?),
            "database" | "dbname" => s.database = value.into(),
            "user" => s.user = value.into(),
            "password" => s.password = Some(value.into()),
            "sslmode" => {
                s.tls = match value {
                    "disable" => Tls::Disable,
                    // `allow` prefers no encryption. Preferring it is at least as good.
                    "allow" | "prefer" => Tls::Prefer,
                    "require" => Tls::Require,
                    "verify-ca" => Tls::VerifyCa,
                    "verify-full" => Tls::VerifyFull,
                    _ => return Err(one_of(name, &TLS_MODES.join(", "))),
                }
            }
            "sslrootcert" if value == "system" => s.tls = Tls::VerifyFull,
            "sslrootcert" => s.root_cert = Some(value.into()),
            "connect_timeout" => {
                let seconds: u64 = value.parse().map_err(|_| one_of(name, "0 to 3600"))?;
                s.connect_timeout = Duration::from_secs(seconds.clamp(1, 3600));
            }
            _ => return Ok(false),
        }
        Ok(true)
    }
}

impl Server {
    fn set_port(&mut self, port: u16) {
        if self.hosts.is_empty() {
            self.hosts.push((String::new(), port));
        }
        self.hosts.iter_mut().for_each(|h| h.1 = port);
    }
}

/// The error for a parameter of a URL with a value that it cannot have.
pub fn one_of(name: &str, options: &str) -> Error {
    Error::config(format!("{name} must be one of {options}"))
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TEST: System = System {
        name: "Test",
        schemes: &["db", "database"],
        port: 7,
        user: "root",
        host: "where it is",
        database: "which one",
    };

    fn read(config: Value) -> Result<Server> {
        TEST.read(&config, |name, value| match (name, value) {
            ("known", "yes") => Ok(true),
            ("known", _) => Err(one_of(name, "yes")),
            _ => Ok(false),
        })
    }

    fn refused(config: Value) -> String {
        read(config).err().expect("refused").message
    }

    #[test]
    fn a_url_is_taken_apart_and_separate_settings_win() {
        let url = "database://us%40er:p%3A%2F@h1:1,[::1],h3:3/d%20b\
                   ?sslmode=require&connect_timeout=7&known=yes&sslcert=c&sslkey=k";
        let s = read(json!({ "url": url })).unwrap();
        assert_eq!(s.hosts, [("h1".to_string(), 1), ("::1".into(), 7), ("h3".into(), 3)]);
        assert_eq!((&*s.user, s.password.as_deref(), &*s.database), ("us@er", Some("p:/"), "d b"));
        assert_eq!((s.tls, s.connect_timeout.as_secs()), (Tls::Require, 7));
        assert_eq!(s.client_cert, Some(("c".into(), "k".into())));
        let s = read(json!({
            "url": url, "host": "other", "port": 9, "password": "x", "sslmode": "verify-full",
            "connect_timeout": 8, "sslkey": "l",
        }));
        let s = s.unwrap();
        assert_eq!((s.hosts, s.password.as_deref()), (vec![("other".into(), 9)], Some("x")));
        assert_eq!((s.tls, s.connect_timeout.as_secs()), (Tls::VerifyFull, 8));
        assert_eq!(s.client_cert, Some(("c".into(), "l".into())));
    }

    #[test]
    fn what_is_missing_has_a_default() {
        let s = read(json!({})).unwrap();
        assert_eq!((s.hosts, &*s.user), (vec![("localhost".into(), 7)], "root"));
        assert_eq!((&*s.database, s.password, s.tls), ("", None, Tls::Prefer));
        assert_eq!(read(json!({"port": 9})).unwrap().hosts, [("localhost".into(), 9)]);
        let s = read(json!({"url": "db://%2Frun%2Fdb/?port=8&dbname=d"})).unwrap();
        assert_eq!((s.hosts, &*s.database), (vec![("/run/db".into(), 8)], "d"));
    }

    #[test]
    fn naming_an_authority_means_that_it_is_checked() {
        let tls = |config| read(config).unwrap().tls;
        assert_eq!(tls(json!({"sslmode": "require", "sslrootcert": "ca.pem"})), Tls::VerifyCa);
        assert_eq!(tls(json!({"sslrootcert": "system"})), Tls::VerifyFull);
        assert_eq!(tls(json!({"url": "db://h/?sslmode=allow"})), Tls::Prefer);
    }

    #[test]
    fn mistakes_are_explained_without_quoting_the_url() {
        for (url, why) in [
            ("mysql://u:hunter2@h", "must start with db:// or database://"),
            ("db://u:hunter2%zz@h", "bad % escape"),
            ("db://u:hunter2@h:x/d", "unreadable port"),
            ("db://u:hunter2@h/d?port=x", "port must be one of 1 to 65535"),
            ("db://u:hunter2@h/d?sslmode=x", "sslmode must be one of disable, prefer"),
            ("db://u:hunter2@h/d?connect_timeout=x", "must be one of 0 to 3600"),
            ("db://u:hunter2@h/d?known=no", "known must be one of yes"),
            ("db://u:hunter2@h/d?colour=red", "the parameter \"colour\", which is not known"),
        ] {
            let e = refused(json!({ "url": url }));
            assert!(e.contains(why) && !e.contains("hunter2"), "{e}");
        }
        assert!(refused(json!({"sslcert": "c"})).contains("given together"));
    }

    #[test]
    fn every_setting_belongs_to_the_connection() {
        let settings = TEST.settings();
        assert!(settings.iter().all(|s| s.shared));
        let secret: Vec<_> = settings.iter().filter(|s| s.secret).map(|s| &*s.name).collect();
        assert_eq!(secret, ["url", "password"]);
        assert!(settings[0].help.starts_with("db://user:password@host:7/database?"));
    }
}
