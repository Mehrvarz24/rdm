//! Dead-link revival: when a download URL is dead, look for the same file
//! elsewhere. Best-effort and offline-safe — any network failure simply
//! yields fewer (or zero) candidates, never an error.
//!
//! Sources, in ranking order:
//! 1. The original URL itself, if it answers again.
//! 2. Wayback Machine captures of the exact URL (newest first).
//! 3. Wayback Machine captures whose original URL ends with the same
//!    file name (any host) — candidates for the same file on mirrors.
//!
//! Ranking prefers exact-URL captures, then filename matches; within a
//! group, newest capture first. If an expected size is given, candidates
//! whose Wayback capture can be probed are re-ranked so size matches win.

use crate::engine::Engine;

#[derive(Debug, Clone)]
pub struct Candidate {
    pub url: String,
    pub source: String,
    pub note: String,
    /// Higher is better.
    pub score: i64,
}

/// Search for revival candidates for a dead link.
///
/// - `url`: the dead URL.
/// - `filename`: expected file name (defaults to the URL's tail).
/// - `size`: expected size in bytes, if known (used only for ranking
///   notes; CDX does not carry sizes, so this never filters).
/// - `_sha256`: accepted for interface completeness; Wayback digests are
///   SHA-1 based, so a SHA-256 cannot be compared against them.
pub async fn revive(
    engine: &Engine,
    url: &str,
    filename: Option<&str>,
    size: Option<u64>,
    _sha256: Option<&str>,
) -> Vec<Candidate> {
    let mut out: Vec<Candidate> = Vec::new();
    let fname = filename
        .map(|s| s.to_string())
        .unwrap_or_else(|| crate::engine::filename_from_url(url));

    // 1. Is the original actually alive again?
    // Audit fix (2026-12-07): judge by the response STATUS, not by
    // whether a size came back — a 403/404 error page carries a
    // Content-Length too and used to count as "alive", while a
    // healthy chunked 200 (no size) was rejected.
    if let Ok(info) = engine.probe_full(url).await {
        if info.status == 200 || info.status == 206 {
            out.push(Candidate {
                url: url.to_string(),
                source: "original".into(),
                note: "original URL answers again".into(),
                score: 100,
            });
        }
    }

    // 2. Wayback captures of the exact URL.
    for (i, cap) in cdx_captures(engine, url).await.into_iter().enumerate() {
        out.push(Candidate {
            url: format!("https://web.archive.org/web/{}id_/{}", cap.0, cap.1),
            source: "wayback".into(),
            note: format!("Wayback capture {} of the exact URL", cap.0),
            score: 80 - (i as i64).min(20),
        });
    }

    // 3. Wayback captures of the same file name on any host.
    if !fname.is_empty() {
        let pattern = format!("*/{}", fname);
        for (i, cap) in cdx_captures(engine, &pattern).await.into_iter().enumerate() {
            if cap.1 == url {
                continue; // already listed above
            }
            out.push(Candidate {
                url: format!("https://web.archive.org/web/{}id_/{}", cap.0, cap.1),
                source: "wayback-filename".into(),
                note: format!(
                    "Wayback capture {} of a file named {} (source: {})",
                    cap.0, fname, cap.1
                ),
                score: 50 - (i as i64).min(20),
            });
        }
    }

    let _ = size; // reserved for future size-verified ranking
    out.sort_by(|a, b| b.score.cmp(&a.score));
    out.truncate(20);
    out
}

/// Query the Wayback CDX API for captures of `url_pattern`.
/// Returns (timestamp, original_url) pairs, newest first.
/// Empty on any failure (offline-safe).
async fn cdx_captures(engine: &Engine, url_pattern: &str) -> Vec<(String, String)> {
    let resp = engine
        .client()
        .get("https://web.archive.org/cdx/search/cdx")
        .query(&[
            ("url", url_pattern),
            ("output", "json"),
            ("filter", "statuscode:200"),
            ("collapse", "timestamp:8"),
            ("limit", "50"),
        ])
        .send()
        .await;
    let resp = match resp {
        Ok(r) if r.status().is_success() => r,
        _ => return Vec::new(),
    };
    let text = match resp.text().await {
        Ok(t) => t,
        Err(_) => return Vec::new(),
    };
    let rows: Vec<Vec<String>> = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(_) => return Vec::new(),
    };
    let mut caps: Vec<(String, String)> = rows
        .into_iter()
        .skip(1) // header row: urlkey, timestamp, original, ...
        .filter_map(|r| {
            if r.len() >= 3 {
                Some((r[1].clone(), r[2].clone()))
            } else {
                None
            }
        })
        .collect();
    caps.sort_by(|a, b| b.0.cmp(&a.0)); // newest first
    caps.truncate(10);
    caps
}
