//! How to reach the server: what all server databases share, and what only MySQL has.

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::server::{Server, System};
use elver_sdk::{Error, Result};
use serde_json::Value;

pub const MYSQL: System = System {
    name: "MySQL",
    schemes: &["mysql", "mariadb"],
    port: 3306,
    user: "root",
    host: "server name or address, or the path of a socket file; default localhost",
    database: "what other systems call the schema. A source without it reads all databases",
};

/// The name of the setting for `trust_public_key`.
pub const PUBLIC_KEY: &str = "allow_public_key_retrieval";

/// Never derive `Debug`: it holds the password.
#[derive(Clone)]
pub struct Settings {
    pub server: Server,
    /// Without TLS, the password may be sent for whoever has the private key to the public one
    /// that the server names.
    pub trust_public_key: bool,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        let mut trust_public_key = false;
        let server = MYSQL.read(config, |name, value| {
            if name == "allowPublicKeyRetrieval" {
                let wrong = |_| Error::config(format!("{name} must be true or false"));
                trust_public_key = value.parse().map_err(wrong)?;
                return Ok(true);
            }
            // Elver sets these itself, whatever other programs need them for.
            Ok(matches!(name, "charset" | "collation" | "local_infile" | "allowLoadLocalInfile"))
        })?;
        if let Some(own) = config[PUBLIC_KEY].as_bool() {
            trust_public_key = own;
        }
        Ok(Self { server, trust_public_key })
    }

    /// What a source and a sink both have.
    pub fn list() -> Vec<Setting> {
        let mut all = MYSQL.settings();
        let help = "without TLS, ask the server for its public key and encrypt the password with \
                    it. This does not protect it from someone who can change traffic; default false";
        all.push(Setting::optional(PUBLIC_KEY, SettingKind::Bool, help).shared());
        all
    }

    /// `None` if the user named none.
    pub fn database(&self) -> Option<&str> {
        Some(&*self.server.database).filter(|d| !d.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn urls_and_defaults() {
        let s = Settings::new(&json!({"url": "mariadb://u:p@h/shop?charset=utf8mb4"})).unwrap();
        assert_eq!((s.database(), &*s.server.user), (Some("shop"), "u"));
        assert_eq!(s.server.hosts, [("h".into(), 3306)]);
        let s = Settings::new(&json!({"url": "mysql://%2Frun%2Fmysqld%2Fmysqld.sock/"})).unwrap();
        assert_eq!((s.database(), &*s.server.user), (None, "root"));
        assert_eq!(s.server.hosts, [("/run/mysqld/mysqld.sock".into(), 3306)]);
    }

    #[test]
    fn a_public_key_is_trusted_only_if_the_user_says_so() {
        let asked = |config| Settings::new(&config).map(|s| s.trust_public_key);
        let url = "mysql://h/d?allowPublicKeyRetrieval=true";
        assert!(!asked(json!({"url": "mysql://h/d"})).unwrap());
        assert!(asked(json!({ "url": url })).unwrap());
        assert!(!asked(json!({ "url": url, PUBLIC_KEY: false })).unwrap());
        assert!(asked(json!({ PUBLIC_KEY: true })).unwrap());
        asked(json!({"url": "mysql://h/d?allowPublicKeyRetrieval=maybe"})).unwrap_err();
    }

    #[test]
    fn errors_never_quote_the_url() {
        for url in ["postgres://u:hunter2@h", "mysql://u:hunter2%zz@h", "mysql://u:hunter2@h:x/d"] {
            let e = Settings::new(&json!({ "url": url })).err().unwrap();
            assert!(!e.message.contains("hunter2"), "{e}");
        }
        let e = Settings::new(&json!({"url": "mysql://h/?colour=x"})).err().unwrap();
        assert!(e.message.contains("the parameter \"colour\", which is not known"), "{e}");
    }
}
