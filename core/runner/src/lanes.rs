//! Directories for lane sockets, including those of runs that could not clean up.

use elver_protocol::{Error, Result};
use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

const PREFIX: &str = "elver-";
/// Locked for as long as the directory is in use. The system lets go of it if the process dies.
const LOCK: &str = "lock";

/// Longest directory for temporary files that leaves room for a socket: its whole path has at most
/// 103 bytes on macOS, and 107 on Linux.
const LONGEST: usize = 103 - "/elver-123456/1234567890".len();

/// A private directory for lane sockets, deleted when dropped.
pub struct LaneDir {
    dir: tempfile::TempDir,
    _lock: File,
}

impl LaneDir {
    /// Also deletes those that killed processes left behind.
    pub fn new() -> Result<Self> {
        let temp = roomy(std::env::temp_dir());
        clean(&temp);
        Self::inside(&temp).map_err(|e| Error::from(e).context("creating a directory for lanes"))
    }

    fn inside(temp: &Path) -> std::io::Result<Self> {
        let dir = tempfile::Builder::new().prefix(PREFIX).tempdir_in(temp)?;
        // Only a locked file ever gets the name that others look for.
        let new = dir.path().join("new");
        let lock = File::create(&new)?;
        lock.lock()?;
        std::fs::rename(new, dir.path().join(LOCK))?;
        Ok(Self { dir, _lock: lock })
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }
}

fn roomy(temp: PathBuf) -> PathBuf {
    if temp.as_os_str().len() > LONGEST {
        "/tmp".into()
    } else {
        temp
    }
}

/// Nothing depends on this, so whatever goes wrong is left for the next time.
fn clean(temp: &Path) {
    let entries = temp.read_dir().into_iter().flatten().flatten();
    let named = entries.filter(|e| e.file_name().to_string_lossy().starts_with(PREFIX));
    for dir in named.map(|e| e.path()) {
        if let Some(_lock) = abandoned(&dir) {
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// The lock of a directory made here by a process that is gone.
fn abandoned(dir: &Path) -> Option<File> {
    let (of, path) = (dir.symlink_metadata().ok()?, dir.join(LOCK));
    let ours = of.is_dir() && of.uid() == rustix::process::geteuid().as_raw();
    // Checked before opening it, which would wait forever for a pipe.
    if !ours || !path.symlink_metadata().ok()?.is_file() {
        return None;
    }
    let lock = File::open(path).ok()?;
    lock.try_lock().ok()?;
    Some(lock)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_socket_fits_however_long_the_temporary_directory_is() {
        let usual = PathBuf::from("/var/folders/zz/zyxvpxvq6csfxvn_n0000000000000/T/");
        assert_eq!(roomy(usual.clone()), usual);
        for length in [LONGEST, LONGEST + 1, 500] {
            let temp = roomy(format!("/{}", "x".repeat(length - 1)).into());
            let socket = temp.join("elver-123456").join("1234567890");
            assert!(socket.as_os_str().len() <= 103, "{}", socket.display());
        }
    }

    #[test]
    fn only_abandoned_directories_are_deleted() {
        let temp = tempfile::tempdir().unwrap();
        let live = LaneDir::inside(temp.path()).unwrap();
        let ended = LaneDir::inside(temp.path()).unwrap();
        let ended_path = ended.path().to_path_buf();
        drop(ended);
        assert!(!ended_path.exists());

        // As a killed process leaves it: everything there, but nobody holding the lock.
        let LaneDir { dir, _lock } = LaneDir::inside(temp.path()).unwrap();
        let killed = dir.keep();
        std::fs::write(killed.join("7"), "").unwrap();
        // The lock belongs to someone who has not got to it yet, or it is not ours at all.
        for (dir, file) in [("elver-starting", "new"), ("elver-other", "data"), ("x", LOCK)] {
            std::fs::create_dir(temp.path().join(dir)).unwrap();
            std::fs::write(temp.path().join(dir).join(file), "").unwrap();
        }
        clean(temp.path());
        assert!(killed.exists(), "still locked");
        drop(_lock);
        clean(temp.path());
        assert!(!killed.exists());
        assert!(live.path().join(LOCK).exists());
        assert_eq!(temp.path().read_dir().unwrap().count(), 4);
    }
}
