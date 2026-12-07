//! Small filesystem helpers shared by the engine, settings and the
//! dedupe index.
//!
//! v2.3 (pitfall #9): every state file RDM keeps is written through
//! [`atomic_write`] — AB Download Manager's `TransactionalFileSaver`
//! pattern. The bytes land in `<path>.tmp` first and are then renamed
//! over the target, so a crash or power loss mid-write can never leave
//! a torn state file behind: the target is either the old valid state
//! or the new one. (tasks.json already did this; the engine sidecar,
//! settings.json and the dedupe index used bare `fs::write` before.)

use std::io::Result;
use std::path::Path;

/// Write `bytes` to `path` atomically (tmp file + rename). A leftover
/// `.tmp` from a crashed write is harmless: it is never read, and the
/// next write overwrites it.
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = std::path::PathBuf::from(tmp);
    std::fs::write(&tmp, bytes)?;
    match std::fs::rename(&tmp, path) {
        Ok(()) => Ok(()),
        Err(e) => {
            // Windows refuses to rename over an existing file in some
            // configurations; fall back to remove + rename.
            let _ = std::fs::remove_file(path);
            match std::fs::rename(&tmp, path) {
                Ok(()) => Ok(()),
                Err(_) => Err(e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn torn_tmp_never_reaches_the_target() {
        let dir = std::env::temp_dir().join(format!("rdm-fsutil-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        atomic_write(&path, b"{\"v\":1}").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"v\":1}");
        // Simulate a crash mid-write: garbage in the .tmp file must
        // leave the last valid state untouched.
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(".tmp");
        std::fs::write(std::path::PathBuf::from(tmp), b"{\"v\":2, torn").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"v\":1}");
        // The next good write replaces it cleanly.
        atomic_write(&path, b"{\"v\":3}").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"v\":3}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
