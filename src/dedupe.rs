//! Hash-based duplicate detection.
//!
//! A small JSON index remembers every completed download as
//! `{sha256, path, size, url}`. Before a new download starts, the index is
//! consulted: if the source URL was seen before (with the same size) the
//! file is a duplicate; if only the size matches, an existing local copy
//! can be hash-compared to confirm. After a download finishes, the caller
//! hashes the file and records it with `record`.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct DedupeEntry {
    pub sha256: String,
    pub path: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Every URL that ever produced this content (audit 2026-12-07):
    /// recording the same bytes from a second URL used to REPLACE
    /// the entry and silently drop the first URL's association, so
    /// `hash_for_url` forgot it. `url` stays as the first-seen URL
    /// for backward compatibility with older index files.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub urls: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Verdict {
    /// Nothing in the index looks like this file.
    New,
    /// Same content already downloaded; `path` is the existing copy
    /// (which may no longer exist on disk — callers should check).
    Duplicate { path: PathBuf, sha256: String },
    /// A size-only match: promising, but needs a hash comparison.
    SizeMatch { path: PathBuf },
}

pub struct DedupeIndex {
    file: PathBuf,
    entries: Vec<DedupeEntry>,
}

impl DedupeIndex {
    /// Default index location: `~/.rdm-index.json`
    /// (falls back to the current directory).
    pub fn default_path() -> PathBuf {
        let home = std::env::var("HOME")
            .or_else(|_| std::env::var("USERPROFILE"))
            .unwrap_or_else(|_| ".".to_string());
        PathBuf::from(home).join(".rdm-index.json")
    }

    /// Open (or create lazily) the index at `file`. A missing or corrupt
    /// index is treated as empty rather than an error.
    pub fn open(file: PathBuf) -> Self {
        let entries = std::fs::read_to_string(&file)
            .ok()
            .and_then(|t| serde_json::from_str::<Vec<DedupeEntry>>(&t).ok())
            .unwrap_or_default();
        Self { file, entries }
    }

    pub fn open_default() -> Self {
        Self::open(Self::default_path())
    }

    pub fn entries(&self) -> &[DedupeEntry] {
        &self.entries
    }

    /// Verdict for a file we are *about to* download from `url` with a
    /// known `size` (either may be unknown). Trusts the stored hash when
    /// the URL was seen before with the same size.
    pub fn check_url(&self, url: Option<&str>, size: Option<u64>) -> Verdict {
        if let (Some(u), Some(sz)) = (url, size) {
            if let Some(e) = self
                .entries
                .iter()
                .find(|e| e.url.as_deref() == Some(u) && e.size == sz)
            {
                return Verdict::Duplicate {
                    path: PathBuf::from(&e.path),
                    sha256: e.sha256.clone(),
                };
            }
        }
        if let Some(sz) = size {
            if let Some(e) = self.entries.iter().find(|e| e.size == sz) {
                return Verdict::SizeMatch {
                    path: PathBuf::from(&e.path),
                };
            }
        }
        Verdict::New
    }

    /// Verdict for content identified by `size` + `sha256`.
    pub fn check_hash(&self, size: u64, sha256: &str) -> Verdict {
        if let Some(e) = self
            .entries
            .iter()
            .find(|e| e.sha256 == sha256 && e.size == size)
        {
            return Verdict::Duplicate {
                path: PathBuf::from(&e.path),
                sha256: e.sha256.clone(),
            };
        }
        if let Some(e) = self.entries.iter().find(|e| e.size == size) {
            return Verdict::SizeMatch {
                path: PathBuf::from(&e.path),
            };
        }
        Verdict::New
    }

    /// Record a completed download and persist the index. An existing
    /// entry with the same hash is refreshed (path/url) instead of
    /// duplicated.
    pub fn record(
        &mut self,
        sha256: &str,
        path: &Path,
        size: u64,
        url: Option<&str>,
    ) -> Result<()> {
        if let Some(e) = self
            .entries
            .iter_mut()
            .find(|e| e.sha256 == sha256)
        {
            // Same content seen again: refresh where it lives now and
            // REMEMBER the new URL alongside the old ones instead of
            // replacing the entry (and its URL) wholesale.
            e.path = path.to_string_lossy().into_owned();
            e.size = size;
            if let Some(u) = url {
                if e.url.as_deref() != Some(u) && !e.urls.iter().any(|x| x == u) {
                    e.urls.push(u.to_string());
                }
            }
        } else {
            self.entries.push(DedupeEntry {
                sha256: sha256.to_string(),
                path: path.to_string_lossy().into_owned(),
                size,
                url: url.map(|u| u.to_string()),
                urls: Vec::new(),
            });
        }
        self.save()
    }

    /// The recorded (sha256, size) for a URL, if the index has one
    /// (#5, v2.3): lets the completion path detect that a URL which
    /// previously produced file A now produced a different file B of
    /// the same size — the silent-corruption case plain HTTP cannot
    /// otherwise catch.
    pub fn hash_for_url(&self, url: &str) -> Option<(String, u64)> {
        self.entries
            .iter()
            .find(|e| {
                e.url.as_deref() == Some(url) || e.urls.iter().any(|u| u == url)
            })
            .map(|e| (e.sha256.clone(), e.size))
    }

    fn save(&self) -> Result<()> {
        let text = serde_json::to_string_pretty(&self.entries)?;
        // Atomic (v2.3, pitfall #9): a crash mid-write used to leave
        // a torn index that the next open silently treated as empty.
        crate::fsutil::atomic_write(&self.file, text.as_bytes())?;
        Ok(())
    }
}

/// Streaming SHA-256 of a local file (constant memory).
pub fn hash_file(path: &Path) -> Result<String> {
    let mut f = std::fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}

/// SHA-256 of an in-memory byte slice.
pub fn hash_bytes(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    format!("{:x}", h.finalize())
}
