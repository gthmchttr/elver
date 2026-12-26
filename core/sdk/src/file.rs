//! What connectors to a database in a single file share.

use crate::protocol::{Error, Result};
use serde_json::Value;
use std::path::{Path, PathBuf};

/// The setting `path`. `special` is how names start which the database does not take for files, and
/// whose content would be gone with the process.
pub fn path(config: &Value, special: &[&str]) -> Result<PathBuf> {
    let path = config["path"].as_str().unwrap_or_default();
    if path.is_empty() || special.iter().any(|s| path.starts_with(s)) {
        return Err(Error::config("path must name a database file"));
    }
    Ok(path.into())
}

/// Says which database an error is about.
pub fn context(path: &Path, e: Error) -> Error {
    e.context(format!("database {}", path.display()))
}

/// Refuses a file that is not there, for whoever would otherwise create it.
pub fn exists(path: &Path) -> Result<()> {
    match path.exists() {
        true => Ok(()),
        false => Err(context(path, Error::config("there is no such file"))),
    }
}

/// For [`Sink::check`](crate::Sink::check), which must not create anything: `open` tries the file if
/// there is one. Otherwise there must be a directory for it.
pub fn check(path: &Path, open: impl FnOnce() -> Result<()>) -> Result<()> {
    if path.exists() {
        return open();
    }
    match path.parent().filter(|p| !p.as_os_str().is_empty()) {
        Some(folder) if !folder.is_dir() => {
            Err(Error::config(format!("there is no directory {}", folder.display())))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_files_are_accepted_and_none_is_created() {
        for name in ["", ":memory:"] {
            path(&json!({ "path": name }), &[":"]).unwrap_err();
        }
        let here = std::env::temp_dir();
        let missing = path(&json!({ "path": here.join("elver-missing.db") }), &[":"]).unwrap();
        let e = exists(&missing).unwrap_err();
        assert!(e.message.contains("elver-missing.db: there is no such file"), "{e}");
        let unused = || Err(Error::fatal("opened"));
        check(&missing, unused).unwrap();
        check(Path::new("new.db"), unused).unwrap();
        let e = check(&missing.join("new.db"), unused).unwrap_err();
        assert!(e.message.contains("there is no directory"), "{e}");
        assert_eq!(check(&here, unused).unwrap_err().message, "opened");
        exists(&here).unwrap();
    }
}
