//! How to reach the server: what all server databases share, and what only Postgres has.

use elver_sdk::server::{one_of, Server, System};
use elver_sdk::Result;
use serde_json::Value;

pub const POSTGRES: System = System {
    name: "Postgres",
    schemes: &["postgres", "postgresql"],
    port: 5432,
    user: "postgres",
    host: "server name, address or socket directory; default localhost",
    database: "default: the name of the user",
};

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
    pub server: Server,
    pub binding: Binding,
    pub wanted: Wanted,
    pub application: String,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        let (mut binding, mut wanted) = (Binding::Prefer, Wanted::Any);
        let mut application = "elver".to_string();
        let mut server = POSTGRES.read(config, |name, value| {
            match name {
                "channel_binding" => {
                    binding = match value {
                        "disable" => Binding::Disable,
                        "prefer" => Binding::Prefer,
                        "require" => Binding::Require,
                        _ => return Err(one_of(name, "disable, prefer, require")),
                    }
                }
                "target_session_attrs" => {
                    wanted = match value {
                        "any" => Wanted::Any,
                        "read-write" => Wanted::ReadWrite,
                        "read-only" => Wanted::ReadOnly,
                        "primary" => Wanted::Primary,
                        "standby" => Wanted::Standby,
                        _ => {
                            let options = "any, read-write, read-only, primary, standby";
                            return Err(one_of(name, options));
                        }
                    }
                }
                "application_name" => application = value.into(),
                // Elver sets these itself.
                "keepalives"
                | "keepalives_idle"
                | "keepalives_interval"
                | "keepalives_count"
                | "client_encoding"
                | "fallback_application_name" => {}
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        if server.database.is_empty() {
            server.database = server.user.clone();
        }
        Ok(Self { server, binding, wanted, application })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn what_only_postgres_has() {
        let url = "postgresql://h/?channel_binding=require&target_session_attrs=standby\
                   &application_name=me&keepalives=1";
        let s = Settings::new(&json!({ "url": url })).unwrap();
        assert_eq!((s.binding, s.wanted), (Binding::Require, Wanted::Standby));
        assert_eq!(s.application, "me");
        for (parameter, why) in [
            ("channel_binding=x", "channel_binding must be one of disable, prefer, require"),
            ("target_session_attrs=x", "target_session_attrs must be one of any, read-write"),
            ("colour=x", "the parameter \"colour\", which is not known"),
        ] {
            let e = Settings::new(&json!({"url": format!("postgres://h/?{parameter}")}));
            assert!(e.err().unwrap().message.contains(why));
        }
    }

    #[test]
    fn defaults_and_socket_directories() {
        let s = Settings::new(&json!({})).unwrap().server;
        assert_eq!((s.hosts, s.database), (vec![("localhost".into(), 5432)], "postgres".into()));
        let s = Settings::new(&json!({"url": "postgres://%2Frun%2Fpg/db"})).unwrap().server;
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
