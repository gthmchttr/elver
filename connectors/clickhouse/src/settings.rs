//! How to reach the server: what all server databases share, and what only ClickHouse has.
//! The connector speaks the HTTP interface (port 8123, or 8443 with TLS), so a URL may be
//! `clickhouse://`, `http://` or `https://`.

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::server::{Server, System, Tls};
use elver_sdk::{Error, Result};
use serde_json::Value;
use std::time::Duration;

const CLICKHOUSE: System = System {
    name: "ClickHouse",
    schemes: &["clickhouse", "http", "https"],
    port: 8123,
    user: "default",
    host: "server name or address; default localhost",
    database: "the database streams live in, unless a stream names its own; \
               a source without it reads every database, a sink without it writes to default",
};

/// The port for HTTPS, where no other is given.
const SECURE_PORT: u16 = 8443;

/// Never derive `Debug`: it holds the password.
#[derive(Clone)]
pub struct Settings {
    pub server: Server,
    /// Seconds one query may run, as ClickHouse's `max_execution_time`. 0 is no limit of ours.
    pub timeout: u64,
    /// How long to wait for an answer, if not as long as a query may run.
    pub patience: Option<Duration>,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        // The scheme and `secure` say whether TLS is wanted, unless sslmode says otherwise.
        let url = config["url"].as_str().unwrap_or("");
        let named = match url.split_once("://").map(|(scheme, _)| scheme) {
            Some("https") => Some(Tls::Require),
            Some("http") => Some(Tls::Disable),
            _ => None,
        };
        let read = |port| -> Result<Server> {
            let mut wanted = named;
            let mut server = System { port, ..CLICKHOUSE }.read(config, |name, value| {
                match name {
                    "secure" => {
                        wanted = Some(match value {
                            "1" | "true" => Tls::Require,
                            "0" | "false" => Tls::Disable,
                            _ => return Err(Error::config("secure must be 1 or 0")),
                        });
                        Ok(true)
                    }
                    // Parameters other ClickHouse clients put in URLs, which change nothing here:
                    // Elver sets the session timezone and the Arrow options itself, per query.
                    "session_timezone" | "compress" | "decompress" => Ok(true),
                    _ => Ok(false),
                }
            })?;
            let in_query = url
                .split_once('?')
                .is_some_and(|(_, q)| q.split('&').any(|p| p.starts_with("sslmode=")));
            let chosen = !config["sslmode"].is_null() || in_query;
            // Naming an authority already asks for more than `https://` does.
            if let Some(tls) = wanted.filter(|_| !chosen && server.tls == Tls::Prefer) {
                server.tls = match (tls, &server.root_cert) {
                    (Tls::Require, Some(_)) => Tls::VerifyCa,
                    _ => tls,
                };
            }
            Ok(server)
        };
        let mut server = read(CLICKHOUSE.port)?;
        if !matches!(server.tls, Tls::Disable | Tls::Prefer) {
            server = read(SECURE_PORT)?;
        }
        Ok(Self { server, timeout: config["timeout"].as_u64().unwrap_or(0), patience: None })
    }

    /// What a source and a sink both have.
    pub fn list() -> Vec<Setting> {
        let mut all = CLICKHOUSE.settings();
        let help = "seconds one query may run before ClickHouse stops it; default no limit";
        all.push(Setting::optional("timeout", SettingKind::Int, help).between(1, 86_400).shared());
        all
    }

    /// The database a stream without a namespace lives in.
    pub fn database(&self) -> &str {
        match &*self.server.database {
            "" => "default",
            named => named,
        }
    }

    /// Whether the user named a database, so a source reads only that one.
    pub fn named_database(&self) -> bool {
        !self.server.database.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn urls_and_defaults() {
        let s = Settings::new(&json!({})).unwrap();
        assert_eq!((s.database(), &*s.server.user), ("default", "default"));
        assert_eq!(s.server.hosts, [("localhost".into(), 8123)]);
        assert_eq!(s.server.tls, Tls::Prefer);
        let s = Settings::new(&json!({"url": "clickhouse://u:p@h:9000/shop?secure=1"})).unwrap();
        assert_eq!((s.database(), &*s.server.user), ("shop", "u"));
        assert_eq!(s.server.hosts, [("h".into(), 9000)]);
        assert_eq!(s.server.tls, Tls::Require);
        assert!(s.named_database());
    }

    #[test]
    fn the_scheme_says_whether_tls_is_wanted() {
        let tls = |config| Settings::new(&config).unwrap().server.tls;
        assert_eq!(tls(json!({"url": "https://h:8443/d"})), Tls::Require);
        assert_eq!(tls(json!({"url": "http://h/d"})), Tls::Disable);
        assert_eq!(tls(json!({"url": "https://h/d?sslmode=disable"})), Tls::Disable);
        assert_eq!(tls(json!({"url": "http://h/d", "sslmode": "verify-full"})), Tls::VerifyFull);
        assert_eq!(tls(json!({"url": "clickhouse://h/d?secure=0"})), Tls::Disable);
        assert_eq!(tls(json!({"url": "https://h", "sslrootcert": "ca.pem"})), Tls::VerifyCa);
        assert_eq!(tls(json!({"url": "https://h", "sslrootcert": "system"})), Tls::VerifyFull);
        // A password that merely contains the text is not a setting.
        assert_eq!(tls(json!({"url": "https://u:sslmode=@h/d"})), Tls::Require);
        assert_eq!(tls(json!({"url": "https://u:p@h/sslmode=/d"})), Tls::Require);
    }

    #[test]
    fn the_port_follows_from_tls_unless_it_is_given() {
        let port = |config| Settings::new(&config).unwrap().server.hosts[0].1;
        assert_eq!(port(json!({"url": "https://h/d"})), 8443);
        assert_eq!(port(json!({"url": "clickhouse://h/d?secure=1"})), 8443);
        assert_eq!(port(json!({"host": "h", "sslmode": "verify-full"})), 8443);
        assert_eq!(port(json!({"url": "https://h:8123/d"})), 8123);
        assert_eq!(port(json!({"url": "https://h/d", "port": 9})), 9);
        assert_eq!(port(json!({"url": "http://h/d"})), 8123);
    }

    #[test]
    fn client_parameters_and_timeout_are_understood() {
        // Parameters other ClickHouse clients put in URLs change nothing here.
        let s = Settings::new(&json!({
            "url": "clickhouse://h/shop?session_timezone=UTC&compress=1&decompress=0",
            "timeout": 45,
        }))
        .unwrap();
        assert_eq!(s.timeout, 45);
        assert_eq!(s.database(), "shop");
        let e = Settings::new(&json!({ "url": "clickhouse://h/?secure=maybe" })).err().unwrap();
        assert!(e.message.contains("secure must be 1 or 0"), "{e}");
        assert!(!Settings::new(&json!({})).unwrap().named_database());
    }

    #[test]
    fn errors_never_quote_the_url() {
        for url in ["postgres://u:hunter2@h", "clickhouse://u:hunter2%zz@h"] {
            let e = Settings::new(&json!({ "url": url })).err().unwrap();
            assert!(!e.message.contains("hunter2"), "{e}");
        }
        let e = Settings::new(&json!({"url": "clickhouse://h/?colour=x"})).err().unwrap();
        assert!(e.message.contains("the parameter \"colour\", which is not known"), "{e}");
    }
}
