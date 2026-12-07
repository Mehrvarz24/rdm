//! Small filesystem helpers shared by the engine, settings and the
//! dedupe index.
//!
//! v2.3 (pitfall #9): every state file RDM keeps is written through
//! [`atomic_write`] — AB Download Manager's `TransactionalFileSaver`
//! pattern. The bytes land in a temp file first and are then renamed
//! over the target, so a crash or power loss mid-write can never leave
//! a torn state file behind: the target is either the old valid state
//! or the new one. (tasks.json already did this; the engine sidecar,
//! settings.json and the dedupe index used bare `fs::write` before.)
//!
//! v2.4.2 (audit 2026-12-07): the temp file gets a UNIQUE name per
//! write (pid + counter) so two writers can never tear each other's
//! temp file; the temp file is fsynced before the rename; and the
//! Windows fallback no longer deletes the destination first — it
//! renames the old file aside and restores it if the install rename
//! fails, so a failed write can never destroy the last valid state.

use std::io::Result;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

fn sibling_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(suffix);
    PathBuf::from(s)
}

/// Write `bytes` to `path` atomically (unique temp file + fsync +
/// rename). A leftover temp file from a crashed write is harmless: it
/// is never read, and its unique name never collides with a later
/// write.
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let seq = WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = sibling_with_suffix(
        path,
        &format!(".tmp-{}-{}", std::process::id(), seq),
    );
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        // Durability: flush the temp file to disk BEFORE the rename,
        // so a power loss right after the rename cannot expose a
        // zero-length or half-flushed state file.
        f.sync_all()?;
    }
    match std::fs::rename(&tmp, path) {
        Ok(()) => {}
        Err(first_err) => {
            // Windows refuses to rename over an existing file in some
            // configurations. Move the old file aside (NOT delete —
            // the v2.3 fallback deleted it first and a failed second
            // rename then destroyed the last valid state), install the
            // new file, and restore the old one if the install fails.
            let backup = sibling_with_suffix(
                path,
                &format!(".bak-{}-{}", std::process::id(), seq),
            );
            let had_old = path.exists();
            if had_old {
                std::fs::rename(path, &backup).map_err(|_| {
                    let _ = std::fs::remove_file(&tmp);
                    first_err
                })?;
            }
            match std::fs::rename(&tmp, path) {
                Ok(()) => {
                    if had_old {
                        let _ = std::fs::remove_file(&backup);
                    }
                }
                Err(e) => {
                    if had_old {
                        let _ = std::fs::rename(&backup, path);
                    }
                    let _ = std::fs::remove_file(&tmp);
                    return Err(e);
                }
            }
        }
    }
    // Best-effort directory fsync (Unix): makes the rename itself
    // durable across a power loss. Not available via std on Windows.
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            if let Ok(d) = std::fs::File::open(parent) {
                let _ = d.sync_all();
            }
        }
    }
    Ok(())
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
        // Simulate a crash mid-write: garbage in a temp file must
        // leave the last valid state untouched.
        let tmp = sibling_with_suffix(&path, ".tmp-crash-sim");
        std::fs::write(&tmp, b"{\"v\":2, torn").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"v\":1}");
        // The next good write replaces it cleanly.
        atomic_write(&path, b"{\"v\":3}").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"v\":3}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_writers_never_tear_the_target() {
        // Audit 2026-12-07: with a fixed temp name, two writers could
        // interleave writes into the same temp file and rename torn
        // bytes over the target. Unique temp names + rename make the
        // result always one writer's complete payload.
        let dir = std::env::temp_dir().join(format!("rdm-fsutil-cc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        let payload_a = vec![b'a'; 8192];
        let payload_b = vec![b'b'; 8192];
        let pa = path.clone();
        let pb = path.clone();
        let aa = payload_a.clone();
        let bb = payload_b.clone();
        let t1 = std::thread::spawn(move || {
            for _ in 0..25 {
                atomic_write(&pa, &aa).unwrap();
            }
        });
        let t2 = std::thread::spawn(move || {
            for _ in 0..25 {
                atomic_write(&pb, &bb).unwrap();
            }
        });
        t1.join().unwrap();
        t2.join().unwrap();
        let final_bytes = std::fs::read(&path).unwrap();
        assert!(
            final_bytes == payload_a || final_bytes == payload_b,
            "target must be one complete payload, never a mix"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
