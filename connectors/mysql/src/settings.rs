//! How to reach the server: what all server databases share, and what only MySQL has.

use elver_sdk::server::{Server, System};
use elver_sdk::Result;
use serde_json::Value;

pub const MYSQL: System = System {
    name: "MySQL",
    schemes: &["mysql", "mariadb"],
    port: 3306,
    user: "root",
    host: "server name or address, or the path of a socket file; default localhost",
    database: "what other systems call the schema. A source without it reads all databases",
};

/// Never derive `Debug`: it holds the password.
#[derive(Clone)]
pub struct Settings {
    pub server: Server,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        let server = MYSQL.read(config, |name, _| {
            // Elver sets these itself, whatever other programs need them for.
            Ok(matches!(name, "charset" | "collation" | "local_infile" | "allowLoadLocalInfile"))
        })?;
        Ok(Self { server })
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
    fn errors_never_quote_the_url() {
        for url in ["postgres://u:hunter2@h", "mysql://u:hunter2%zz@h", "mysql://u:hunter2@h:x/d"] {
            let e = Settings::new(&json!({ "url": url })).err().unwrap();
            assert!(!e.message.contains("hunter2"), "{e}");
        }
        let e = Settings::new(&json!({"url": "mysql://h/?colour=x"})).err().unwrap();
        assert!(e.message.contains("the parameter \"colour\", which is not known"), "{e}");
    }
}
