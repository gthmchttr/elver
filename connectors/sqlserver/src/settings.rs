//! How to reach the server: what all server databases share, and what only SQL Server has.

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::server::{Server, System, Tls};
use elver_sdk::{Error, Result};
use serde_json::Value;

pub const SQL_SERVER: System = System {
    name: "SQL Server",
    schemes: &["sqlserver", "mssql"],
    port: 1433,
    user: "sa",
    host: "server name or address; default localhost",
    database: "default: the one that the server opens for this user",
};

/// The schema that is meant where none is given.
pub const SCHEMA: &str = "dbo";

/// Never derive `Debug`: it holds the password.
#[derive(Clone)]
pub struct Settings {
    pub server: Server,
    /// The name of one of several servers on a machine, which knows its port.
    pub instance: Option<String>,
    /// Of Microsoft Entra, instead of a user and a password.
    pub token: Option<String>,
    /// A copy that may only be read will do.
    pub read_only: bool,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Self> {
        let mut instance = None;
        let server = SQL_SERVER.read(config, |name, value| {
            let known = name == "instance";
            if known {
                instance = Some(value.to_string());
            }
            Ok(known)
        })?;
        let text = |name: &str| config[name].as_str().map(String::from);
        let token = text("access_token");
        if token.is_some() && server.tls == Tls::Disable {
            return Err(Error::config("access_token needs an encrypted connection; set sslmode"));
        }
        if server.hosts.iter().any(|(host, _)| host.starts_with('/')) {
            return Err(Error::config("SQL Server has no socket files; set host to a name"));
        }
        let instance = text("instance").or(instance).filter(|i| !i.is_empty());
        Ok(Self { server, instance, token, read_only: config["read_only"] == true })
    }

    /// What a source and a sink both have.
    pub fn list() -> Vec<Setting> {
        let mut all = SQL_SERVER.settings();
        let instance = "name of the instance, if the server has several; its SQL Server Browser \
                        then says which port it has";
        let token = "access token of Microsoft Entra ID, instead of user and password";
        all.extend([
            Setting::optional("instance", SettingKind::Text, instance).shared(),
            Setting::optional("access_token", SettingKind::Text, token).secret().shared(),
        ]);
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn urls_and_defaults() {
        let s = Settings::new(&json!({"url": "sqlserver://u:p@h/shop?instance=Sales"})).unwrap();
        assert_eq!((&*s.server.database, &*s.server.user), ("shop", "u"));
        assert_eq!(s.server.hosts, [("h".into(), 1433)]);
        assert_eq!(s.instance.as_deref(), Some("Sales"));
        let s = Settings::new(&json!({"url": "mssql://h?instance=a", "instance": "b"})).unwrap();
        assert_eq!((s.instance.as_deref(), &*s.server.user), (Some("b"), "sa"));
        assert!(!s.read_only);
    }

    #[test]
    fn a_token_needs_encryption() {
        let with = |mode: &str| json!({"access_token": "hunter2", "sslmode": mode});
        assert_eq!(Settings::new(&with("require")).unwrap().token.unwrap(), "hunter2");
        let e = Settings::new(&with("disable")).err().unwrap();
        assert!(e.message.contains("encrypted") && !e.message.contains("hunter2"), "{e}");
    }

    #[test]
    fn what_other_servers_have_is_refused() {
        for (config, why) in [
            (json!({"url": "postgres://u:hunter2@h"}), "must start with sqlserver://"),
            (json!({"url": "mssql://u:hunter2@h?encrypt=true"}), "\"encrypt\", which is not known"),
            (json!({"host": "/run/mssql"}), "no socket files"),
        ] {
            let e = Settings::new(&config).err().unwrap();
            assert!(e.message.contains(why) && !e.message.contains("hunter2"), "{e}");
        }
    }
}
