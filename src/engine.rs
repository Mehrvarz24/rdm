//! Segmented HTTP download engine: parallel range chunks, adaptive worker
//! count, crash-safe resume via a sidecar state file, positional writes so
//! memory stays flat (64 KiB streaming buffers only).
//!
//! Flagship additions:
//! - Lazy-connection killer: a monitor watches per-connection throughput
//!   over a sliding window; a connection that stays far below the pack's
//!   average gets aborted and its remaining range is reclaimed by a fresh
//!   connection (the claimed-flag model makes the remainder reclaimable).
//! - Stall watchdog (v2.1): every claim reads in short slices; a
//!   connection that delivers no bytes for `stall_timeout` is dropped
//!   and its remainder reclaimed by a fresh connection — even when the
//!   *whole pool* stalls at once (the relative lazy-killer cannot see
//!   that case). Transient failures retry with backoff, bounded per
//!   chunk by `max_chunk_retries`, then surface as a task error.
//! - Multi-source/mirror downloads: workers claim chunks from any mirror
//!   whose probed size matches the primary file.
//! - Response validation (v2.2): every 206 must carry a
//!   Content-Range exactly matching the requested span (bytes are
//!   written positionally — a wrong-range answer would corrupt the
//!   file silently); resume state carries ETag/Last-Modified and is
//!   discarded when the file behind the URL changed; mirrors must
//!   match the origin's validators when it publishes them; 403 is
//!   fatal after a couple of attempts with a user-facing message,
//!   and `Retry-After` on 429/503 is honoured.
//! - SSD-protection mode (`EngineConfig::ssd_mode`): large sequential
//!   buffered writes (>= 4 MiB per flush) and no killer churn.

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt as WinFileExt;

fn write_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        file.write_all_at(buf, offset)
    }
    #[cfg(windows)]
    {
        let mut written = 0usize;
        while written < buf.len() {
            written += file.seek_write(&buf[written..], offset + written as u64)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Status {
    Running,
    Paused,
    Done,
    Error,
    /// Waiting for a free slot under the Manager's concurrency cap
    /// (v2.2, item 5). The engine itself never produces this state —
    /// only the Manager parks tasks in it.
    Queued,
}

/// Tunables for a download run. (Clone, not Copy, since v2.4.3:
/// the config carries the optional Cookie/Referer strings.)
#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// SSD-protection: buffered >= 4 MiB sequential writes, bigger chunks,
    /// lazy-killer disabled (no re-claim churn).
    pub ssd_mode: bool,
    /// Enable the lazy-connection killer (ignored when `ssd_mode` is on).
    pub lazy_kill: bool,
    /// Absolute speed floor: connections slower than this are "lazy".
    pub kill_floor_bps: f64,
    /// A connection is also "lazy" when slower than this fraction of the
    /// mean speed of the other active connections.
    pub kill_ratio: f64,
    /// Grace period before a fresh connection can be judged.
    pub kill_grace: Duration,
    /// Consecutive below-threshold checks before a kill.
    pub kill_strikes: u32,
    /// Hard no-bytes timeout: a connection that delivers nothing for
    /// this long is dropped and its range reclaimed, regardless of how
    /// the rest of the pool is doing (uniform-stall rescue).
    pub stall_timeout: Duration,
    /// Per-chunk retry budget for transient failures (network errors,
    /// stalls, 429/5xx, early close). Exhausting it surfaces an error.
    pub max_chunk_retries: u32,
    /// Worker pool size for segmented downloads.
    pub max_workers: usize,
    /// Fixed chunk size in bytes; 0 = adaptive (size-based formula).
    pub chunk_bytes: u64,
    /// Download-wide speed cap in bytes/s; 0 = unlimited.
    pub speed_limit_bps: u64,
    /// SSD mode: TOTAL in-memory write-buffer budget for the whole
    /// download, shared by all connections (v2.3, pitfall #16 — this
    /// used to be a per-connection threshold, so the real bound was
    /// budget × workers). A connection flushes as soon as the shared
    /// buffered total reaches the budget; the provable peak is
    /// budget + one 64 KiB sub-slice per active connection.
    pub ssd_flush_bytes: usize,
    /// Tail splitting (#2): split the largest in-flight chunk when a
    /// worker slot frees up. Disabled in SSD mode (same no-churn
    /// reasoning as the lazy killer).
    pub tail_split: bool,
    /// Force stepped (512 KiB) preallocation even when the filesystem
    /// does not need it — tests for the FAT/exFAT path (#17).
    pub force_step_alloc: bool,
    /// If the target file already exists (finished earlier, no resume
    /// sidecar), download to "name (1).ext" instead of overwriting.
    pub auto_rename: bool,
    /// Cookie header sent with every request of this download
    /// (v2.4.3 — the old audit's #11: cookie/Referer import was the
    /// one v2.4.2 caveat left open; some hosts 403 without them).
    pub cookie: Option<String>,
    /// Referer header sent with every request of this download.
    pub referer: Option<String>,
}

/// Browser-like User-Agent: many CDNs and file hosts answer 403 to
/// unknown agents such as "RDM/0.1".
pub const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

/// Parse a Windows Internet Settings `ProxyServer` value into a proxy
/// URL. Two shapes exist: a bare `host:port` used for every protocol,
/// and a per-protocol list `http=host:port;https=host:port;socks=host:port`.
/// HTTPS/HTTP entries win (returned as an `http://` proxy URL); a
/// socks-only list yields `socks5://`. Entries that already carry a
/// scheme pass through untouched.
#[cfg_attr(not(windows), allow(dead_code))] // caller is Windows-only
fn parse_proxy_server(server: &str) -> Option<String> {
    let server = server.trim();
    if server.is_empty() {
        return None;
    }
    let with_scheme = |scheme: &str, addr: &str| -> Option<String> {
        let addr = addr.trim();
        if addr.is_empty() {
            None
        } else if addr.contains("://") {
            Some(addr.to_string())
        } else {
            Some(format!("{}://{}", scheme, addr))
        }
    };
    if !server.contains('=') {
        return with_scheme("http", server);
    }
    let mut entries: Vec<(String, String)> = Vec::new();
    for part in server.split(';') {
        if let Some((k, v)) = part.trim().split_once('=') {
            entries.push((
                k.trim().to_ascii_lowercase(),
                v.trim().to_string(),
            ));
        }
    }
    let find = |keys: &[&str]| -> Option<String> {
        keys.iter()
            .find_map(|k| entries.iter().find(|(ek, _)| ek == k))
            .map(|(_, v)| v.clone())
    };
    if let Some(addr) = find(&["https", "http"]) {
        return with_scheme("http", &addr);
    }
    if let Some(addr) = find(&["socks", "socks5"]) {
        // socks5h (v2.4.3): the H matters — plain `socks5://` makes
        // reqwest resolve DNS LOCALLY, and on a filtered network the
        // local resolver is exactly what is poisoned. `socks5h://`
        // ships the hostname to the proxy and lets IT resolve.
        return with_scheme("socks5h", &addr);
    }
    None
}

/// Translate a Windows `ProxyOverride` / `NO_PROXY` list into the
/// comma-separated form reqwest's `NoProxy` matcher actually honours
/// (v2.4.3). Windows patterns reqwest does NOT understand were
/// previously passed through and silently never matched:
/// - `<local>`            → `localhost`
/// - `*.example.local`    → `.example.local` (suffix match)
/// - `127.*` / `192.168.*`→ CIDR (`127.0.0.0/8`, `192.168.0.0/16`)
/// Entries may be `;`- or `,`-separated; anything else passes through.
fn translate_no_proxy_str(raw: &str) -> String {
    let mut out: Vec<String> = Vec::new();
    for part in raw.split([';', ',']) {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        if p == "<local>" {
            out.push("localhost".to_string());
            continue;
        }
        if let Some(domain) = p.strip_prefix("*.") {
            out.push(format!(".{}", domain));
            continue;
        }
        if let Some(prefix) = p.strip_suffix(".*") {
            let octets: Vec<&str> = prefix.split('.').collect();
            if !octets.is_empty()
                && octets.len() < 4
                && octets.iter().all(|o| o.parse::<u8>().is_ok())
            {
                let mut full: Vec<&str> = octets.clone();
                while full.len() < 4 {
                    full.push("0");
                }
                out.push(format!("{}/{}", full.join("."), octets.len() * 8));
                continue;
            }
        }
        out.push(p.to_string());
    }
    out.join(",")
}

fn translate_no_proxy(raw: &str) -> Option<reqwest::NoProxy> {
    let s = translate_no_proxy_str(raw);
    if s.is_empty() {
        None
    } else {
        reqwest::NoProxy::from_string(&s)
    }
}

/// True when Windows is configured with a PAC script
/// (`AutoConfigURL`) but no static `ProxyServer` we can use
/// (v2.4.3). RDM does not evaluate PAC scripts; the caller surfaces
/// a clear warning instead of silently going direct (the old
/// behaviour, which looked exactly like "the internet is broken").
#[cfg(windows)]
fn pac_detected() -> bool {
    use winreg::enums::HKEY_CURRENT_USER;
    use winreg::RegKey;
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let Ok(key) = hkcu.open_subkey(
        r"Software\Microsoft\Windows\CurrentVersion\Internet Settings",
    ) else {
        return false;
    };
    let pac: String = key.get_value("AutoConfigURL").unwrap_or_default();
    !pac.trim().is_empty()
}

#[cfg(not(windows))]
fn pac_detected() -> bool {
    false
}

/// Attach the per-download Cookie / Referer headers (v2.4.3, old
/// audit #11) to a request when the download's config carries them.
fn apply_cfg_headers(
    mut req: reqwest::RequestBuilder,
    cfg: &EngineConfig,
) -> reqwest::RequestBuilder {
    if let Some(c) = &cfg.cookie {
        if !c.trim().is_empty() {
            req = req.header(reqwest::header::COOKIE, c.as_str());
        }
    }
    if let Some(r) = &cfg.referer {
        if !r.trim().is_empty() {
            req = req.header(reqwest::header::REFERER, r.as_str());
        }
    }
    req
}

/// Send a probe request with the 30 s probe timeout, keeping the
/// whole error source chain in the message: the bare "probe request
/// failed" the GUI used to show hid WHY the request died (DNS?
/// connect reset? proxy tunnel?), which made field failures
/// undiagnosable from a screenshot.
async fn send_probe(req: reqwest::RequestBuilder) -> Result<reqwest::Response> {
    tokio::time::timeout(Duration::from_secs(30), req.send())
        .await
        .context("probe timed out")?
        .map_err(|e| {
            let mut msg = format!("probe request failed: {}", e);
            let mut src = std::error::Error::source(&e);
            while let Some(s) = src {
                msg.push_str(&format!(": {}", s));
                src = s.source();
            }
            anyhow!(msg)
        })
}

/// The effective URL for a manual proxy setting (v2.4.3): a bare
/// `host:port` gets the mode's scheme — `socks5h://` for SOCKS, so
/// DNS is resolved by the proxy, not by the (possibly poisoned)
/// local resolver — and an explicit `socks5://` address is upgraded
/// to `socks5h://` for the same reason.
fn manual_proxy_url(mode: &str, addr: &str) -> String {
    if let Some(rest) = addr.strip_prefix("socks5://") {
        return format!("socks5h://{}", rest);
    }
    if addr.contains("://") {
        return addr.to_string();
    }
    let scheme = if mode == "socks5" { "socks5h" } else { "http" };
    format!("{}://{}", scheme, addr)
}

/// The operating system's proxy as `(url, bypass)`, resolved the way a
/// browser would find it: on Windows, the HKCU Internet Settings key
/// (ProxyEnable + ProxyServer + ProxyOverride) that v2rayN, Clash and
/// the Settings UI maintain; everywhere else (and as a Windows
/// fallback), the conventional `*_PROXY` environment variables.
fn system_proxy() -> Option<(String, Option<String>)> {
    #[cfg(windows)]
    {
        if let Some(found) = windows_system_proxy() {
            return Some(found);
        }
    }
    for var in [
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        if let Ok(p) = std::env::var(var) {
            if !p.trim().is_empty() {
                let bypass = std::env::var("NO_PROXY")
                    .ok()
                    .or_else(|| std::env::var("no_proxy").ok());
                return Some((p.trim().to_string(), bypass));
            }
        }
    }
    None
}

/// Windows: read the current user's Internet Settings proxy from the
/// registry. Returns None when the proxy is disabled or unset (a PAC
/// `AutoConfigURL` setup is deliberately not chased — the common
/// v2rayN/Clash "system proxy" mode writes ProxyServer directly).
#[cfg(windows)]
fn windows_system_proxy() -> Option<(String, Option<String>)> {
    use winreg::enums::HKEY_CURRENT_USER;
    use winreg::RegKey;
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let key = hkcu
        .open_subkey(r"Software\Microsoft\Windows\CurrentVersion\Internet Settings")
        .ok()?;
    let enabled: u32 = key.get_value("ProxyEnable").ok()?;
    if enabled == 0 {
        return None;
    }
    let server: String = key.get_value("ProxyServer").ok()?;
    let url = parse_proxy_server(&server)?;
    // Pass ProxyOverride through RAW: `translate_no_proxy` owns the
    // Windows-pattern translation (`;` separators, `<local>`, `127.*`,
    // `*.local`) in one place now (v2.4.3).
    let bypass = key.get_value::<String, _>("ProxyOverride").ok();
    Some((url, bypass))
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            ssd_mode: false,
            lazy_kill: true,
            kill_floor_bps: 8.0 * 1024.0,
            kill_ratio: 0.10,
            kill_grace: Duration::from_secs(6),
            kill_strikes: 3,
            stall_timeout: Duration::from_secs(10),
            max_chunk_retries: 10,
            max_workers: 8,
            chunk_bytes: 0,
            speed_limit_bps: 0,
            ssd_flush_bytes: SSD_FLUSH_BYTES,
            tail_split: true,
            force_step_alloc: false,
            auto_rename: false,
            cookie: None,
            referer: None,
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct ChunkState {
    start: u64,
    end: u64, // inclusive
    got: u64, // bytes already written inside this chunk
    #[serde(skip)]
    claimed: bool,
    /// Consecutive failed claims (reset whenever the chunk gains bytes).
    #[serde(skip)]
    fails: u32,
    /// Tail splitting (#2, v2.3): the offset the CURRENT claim may
    /// write up to. Set to `end` when a claim starts; a tail split
    /// lowers it (and shrinks `end` to match) so the running
    /// connection stops exactly at the split point while a fresh
    /// chunk takes the remainder. `run_claim` clamps every write to
    /// this value, so two connections can never write the same span.
    #[serde(skip)]
    claim_to: u64,
}

#[derive(Serialize, Deserialize)]
struct ResumeState {
    url: String,
    total: u64,
    chunks: Vec<ChunkState>,
    /// Content validators captured at probe time (v2.2, item 2).
    /// On resume the file is re-probed; when a validator is present
    /// on both sides and changed, the file behind the URL is not the
    /// file the sidecar describes and the partial bytes must NOT be
    /// spliced onto it — the sidecar is discarded and the download
    /// restarts fresh. `#[serde(default)]` keeps pre-v2.2 sidecars
    /// readable (they carry no validators and resume as before).
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    last_modified: Option<String>,
}

/// Resume state for a single-stream download (#14, v2.3): servers
/// without range support get a sidecar too, so an interrupted
/// download can pick up via a Range request when the server turns
/// out to honour one after all — and when it cannot, the partial is
/// kept and the restart is explicit, never silent.
#[derive(Serialize, Deserialize)]
struct SingleState {
    url: String,
    got: u64,
    #[serde(default)]
    total: Option<u64>,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    last_modified: Option<String>,
}

fn single_state_path(file: &Path) -> PathBuf {
    let mut s = file.as_os_str().to_owned();
    s.push(".rdm-single.json");
    PathBuf::from(s)
}

/// Mirror admission (v2.2, item 4): stricter than the resume check.
/// When the ORIGIN publishes a validator, a mirror must present the
/// same value — a mirror that cannot prove it serves the same file
/// (missing or different ETag / Last-Modified) is not admitted on
/// size alone. When the origin publishes nothing, size + ranges is
/// all anyone can check (the pre-v2.2 behaviour).
fn mirror_validators_ok(origin: &ProbeInfo, mirror: &ProbeInfo) -> bool {
    let one = |a: &Option<String>, b: &Option<String>| match (a, b) {
        (Some(x), Some(y)) => x == y,
        (Some(_), None) => false,
        _ => true,
    };
    one(&origin.etag, &mirror.etag)
        && one(&origin.last_modified, &mirror.last_modified)
}

/// Do `chunks` exactly tile `[0, total)` with sane `got` values?
/// XDM's `piecesMakeUpFile` check (#4, v2.3): a sidecar whose chunk
/// map has gaps, overlaps or impossible counts is corrupt or foreign
/// — resuming from it could produce a file that is "complete" by
/// accounting while missing spans, so it is discarded instead.
fn chunks_tile(chunks: &[ChunkState], total: u64) -> bool {
    if total == 0 {
        return chunks.is_empty();
    }
    let mut sorted: Vec<&ChunkState> = chunks.iter().collect();
    sorted.sort_by_key(|c| c.start);
    let mut expect = 0u64;
    for c in sorted {
        if c.start != expect || c.end < c.start || c.end >= total {
            return false;
        }
        if c.got > c.end - c.start + 1 {
            return false;
        }
        expect = c.end + 1;
    }
    expect == total
}

/// True when no validator present on BOTH sides disagrees. A
/// validator missing on either side proves nothing either way.
fn validators_match(
    saved_etag: &Option<String>,
    saved_lm: &Option<String>,
    fresh_etag: &Option<String>,
    fresh_lm: &Option<String>,
) -> bool {
    let one = |a: &Option<String>, b: &Option<String>| match (a, b) {
        (Some(x), Some(y)) => x == y,
        _ => true,
    };
    one(saved_etag, fresh_etag) && one(saved_lm, fresh_lm)
}

/// Live per-connection bookkeeping used by the lazy-connection killer.
struct ConnInfo {
    /// Bytes fetched by this connection for its current claim.
    bytes: AtomicU64,
    started: Instant,
    /// (timestamp, cumulative bytes) samples, trimmed to the window.
    samples: Mutex<Vec<(Instant, u64)>>,
    /// Set by the killer: the worker must drop this connection.
    abort: AtomicBool,
    strikes: Mutex<u32>,
}

impl ConnInfo {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            bytes: AtomicU64::new(0),
            started: Instant::now(),
            samples: Mutex::new(Vec::new()),
            abort: AtomicBool::new(false),
            strikes: Mutex::new(0),
        })
    }
    /// Throughput over the recent window, if enough samples exist.
    fn window_rate(&self, window: Duration) -> Option<f64> {
        let s = self.samples.lock().unwrap();
        if s.len() < 2 {
            return None;
        }
        let (t0, b0) = s[0];
        let (t1, b1) = *s.last().unwrap();
        let dt = t1.duration_since(t0).as_secs_f64();
        if dt < 1.0 || t1.duration_since(t0) < window / 2 {
            return None;
        }
        Some(b1.saturating_sub(b0) as f64 / dt)
    }
}

type ConnRegistry = Arc<Mutex<HashMap<u64, Arc<ConnInfo>>>>;

pub struct Progress {
    pub total: AtomicU64,
    pub downloaded: Arc<AtomicU64>,
    pub status: Arc<Mutex<Status>>,
    pub error: Arc<Mutex<Option<String>>>,
    pub workers: Arc<AtomicUsize>,
    /// How many lazy connections the killer has aborted in this run.
    pub lazy_kills: Arc<AtomicUsize>,
    /// How many mirrors are in use (1 = single source).
    pub mirrors: Arc<AtomicUsize>,
    /// Per-chunk completion fractions (0.0..=1.0), for the GUI segment bar.
    pub segments: Arc<Mutex<Vec<f32>>>,
    /// Informational note for the user (v2.3): set when the engine
    /// had to restart a download whose server file changed (#7),
    /// when a single-stream download must start over (#14), or when
    /// a download completed without any integrity reference (#5).
    /// The Manager mirrors it onto the task state at snapshot time.
    pub note: Arc<Mutex<Option<String>>>,
    /// How many tail splits this run performed (#2).
    pub splits: Arc<AtomicUsize>,
    /// Bytes currently held in SSD-mode write buffers across ALL
    /// connections of this download (#16 accounting).
    pub buffered: Arc<AtomicU64>,
    started: Instant,
    last_check: Mutex<(Instant, u64)>,
    speed: Mutex<f64>,
    /// Speed-cap anchor: (when the window started, bytes downloaded
    /// then). Shared by all workers of a download so the cap applies
    /// to the whole download, not per connection.
    throttle_anchor: Mutex<Option<(Instant, u64)>>,
}

impl Progress {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            total: AtomicU64::new(0),
            downloaded: Arc::new(AtomicU64::new(0)),
            status: Arc::new(Mutex::new(Status::Running)),
            error: Arc::new(Mutex::new(None)),
            workers: Arc::new(AtomicUsize::new(0)),
            lazy_kills: Arc::new(AtomicUsize::new(0)),
            mirrors: Arc::new(AtomicUsize::new(1)),
            segments: Arc::new(Mutex::new(Vec::new())),
            note: Arc::new(Mutex::new(None)),
            splits: Arc::new(AtomicUsize::new(0)),
            buffered: Arc::new(AtomicU64::new(0)),
            started: Instant::now(),
            last_check: Mutex::new((Instant::now(), 0)),
            speed: Mutex::new(0.0),
            throttle_anchor: Mutex::new(None),
        })
    }
    pub fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }
    pub fn pct(&self) -> f64 {
        let t = self.total();
        if t == 0 {
            // Unknown total (chunked response, no Content-Length):
            // a percentage cannot be computed. v2.4.3: report -1
            // (indeterminate) once bytes are flowing instead of a
            // fake 0% that looks exactly like a stalled download;
            // consumers render it as "size unknown".
            if self.downloaded.load(Ordering::Relaxed) > 0 {
                -1.0
            } else {
                0.0
            }
        } else {
            self.downloaded.load(Ordering::Relaxed) as f64 * 100.0 / t as f64
        }
    }
    pub fn speed_bps(&self) -> f64 {
        let now = Instant::now();
        let cur = self.downloaded.load(Ordering::Relaxed);
        let mut lc = self.last_check.lock().unwrap();
        let dt = now.duration_since(lc.0).as_secs_f64();
        if dt >= 0.5 {
            let s = (cur.saturating_sub(lc.1)) as f64 / dt;
            *self.speed.lock().unwrap() = s;
            *lc = (now, cur);
        }
        *self.speed.lock().unwrap()
    }
    pub fn avg_bps(&self) -> f64 {
        let el = self.started.elapsed().as_secs_f64();
        if el > 0.0 {
            self.downloaded.load(Ordering::Relaxed) as f64 / el
        } else {
            0.0
        }
    }
    /// Bytes held in SSD-mode write buffers right now (#16).
    pub fn buffered_bytes(&self) -> u64 {
        self.buffered.load(Ordering::Relaxed)
    }
    /// Set the user-facing note (first writer wins: a specific early
    /// note — "restarted" — is more useful than a later generic one).
    pub fn set_note(&self, text: &str) {
        let mut n = self.note.lock().unwrap();
        if n.is_none() {
            *n = Some(text.to_string());
        }
    }
}

pub struct Engine {
    /// The live HTTP client, behind a lock so the proxy configuration
    /// can be swapped at runtime (Settings → apply on save, no
    /// restart). Read it through [`Engine::client`].
    client: std::sync::RwLock<reqwest::Client>,
    proxy: Mutex<(String, String, String)>,
    /// User-visible proxy warning produced while building the current
    /// client (v2.4.3: a detected-but-unsupported PAC setup). The
    /// Manager mirrors it onto tasks so it is seen, not just logged.
    proxy_note: Mutex<Option<String>>,
    /// The system-proxy URL the current client was built with
    /// ("system" mode only). `refresh_system_proxy` compares the
    /// live registry value against this and rebuilds the client when
    /// v2rayN/Clash toggled the proxy after RDM started (v2.4.3).
    sys_url_cache: Mutex<Option<String>>,
}

/// Everything a probe learns about a URL (v2.2): size and range
/// support, the sanitized suggested filename, and the content
/// validators used by the resume-integrity check (item 2) and the
/// mirror-admission check (item 4).
#[derive(Clone, Debug)]
pub struct ProbeInfo {
    pub size: Option<u64>,
    pub ranges: bool,
    pub name: String,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    /// HTTP status of the probe response.
    pub status: u16,
}

/// Reduce an arbitrary server-supplied name to a plain file name
/// that is safe to `dir.join(...)`: keep only the last path
/// component (both `/` and `\` count as separators), then map every
/// character outside a conservative set to `_`. This is the ONE
/// filter every suggested filename goes through — URL-derived names
/// and Content-Disposition names alike (v2.2, item 3: the CD value
/// used to be joined raw, so a hostile server could escape the
/// download folder with `../../evil.exe` or an absolute path).
pub fn sanitize_filename(raw: &str) -> String {
    let tail = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim()
        .trim_matches('"')
        .trim_matches('\'');
    let name: String = tail
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || "._-() ".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    let name = name.trim().trim_start_matches('.');
    if name.is_empty() || name == "." || name == ".." {
        return "download.bin".to_string();
    }
    // Windows hardening (v2.3): device names (CON, NUL, COM1…) are
    // unwritable as file names, and very long names fail on NTFS
    // path limits — prefix / truncate instead of failing the whole
    // download at create time.
    let stem = name.split('.').next().unwrap_or("").to_uppercase();
    let mut name = name.to_string();
    if matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL"
            | "COM1" | "COM2" | "COM3" | "COM4" | "COM5" | "COM6" | "COM7" | "COM8" | "COM9"
            | "LPT1" | "LPT2" | "LPT3" | "LPT4" | "LPT5" | "LPT6" | "LPT7" | "LPT8" | "LPT9"
    ) {
        name = format!("_{}", name);
    }
    if name.chars().count() > 200 {
        let ext = name
            .rsplit_once('.')
            .map(|(_, e)| e.to_string())
            .filter(|e| e.chars().count() <= 10)
            .unwrap_or_default();
        let keep = 200 - ext.chars().count() - 1;
        let mut truncated: String = name.chars().take(keep).collect();
        if !ext.is_empty() {
            truncated.push('.');
            truncated.push_str(&ext);
        }
        name = truncated;
    }
    name
}

/// Minimal percent-decoding for RFC 5987 `filename*=` values
/// (`UTF-8''%D9%81...`). Invalid sequences are kept literally; the
/// result still goes through [`sanitize_filename`].
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let hex = |c: u8| -> Option<u8> {
                match c {
                    b'0'..=b'9' => Some(c - b'0'),
                    b'a'..=b'f' => Some(c - b'a' + 10),
                    b'A'..=b'F' => Some(c - b'A' + 10),
                    _ => None,
                }
            };
            if let (Some(h), Some(l)) = (hex(b[i + 1]), hex(b[i + 2])) {
                out.push(h * 16 + l);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Extract a filename from a Content-Disposition header value.
/// Handles `filename=` (quoted or bare) and the RFC 5987
/// `filename*=` form (charset'lang'percent-encoded), which wins when
/// both are present. Returns the SANITIZED name, or None when the
/// header carries no usable filename.
fn filename_from_content_disposition(cd: &str) -> Option<String> {
    // Parameter names are case-insensitive (v2.4.3): `FileName=` and
    // `FILENAME*=` are legal and were missed by the case-sensitive
    // search. Search an ASCII-lowercased copy (byte positions are
    // preserved by ASCII lowercasing) and slice the original.
    let lower = cd.to_ascii_lowercase();
    // RFC 5987: filename*=UTF-8''%e2%82%ac.txt
    if let Some(pos) = lower.find("filename*=") {
        let rest = &cd[pos + 10..];
        let raw = rest.split(';').next().unwrap_or("").trim();
        let encoded = raw.rsplit('\'').next().unwrap_or(raw);
        let decoded = percent_decode(encoded);
        if !decoded.trim().is_empty() {
            return Some(sanitize_filename(&decoded));
        }
    }
    if let Some(pos) = lower.find("filename=") {
        let rest = &cd[pos + 9..];
        let raw = rest.split(';').next().unwrap_or("").trim();
        if !raw.is_empty() {
            return Some(sanitize_filename(raw));
        }
    }
    None
}

pub fn filename_from_url(url: &str) -> String {
    let tail = url
        .split(['?', '#'])
        .next()
        .unwrap_or(url)
        .rsplit('/')
        .next()
        .unwrap_or("download.bin");
    sanitize_filename(tail)
}

fn state_path(file: &Path) -> PathBuf {
    let mut s = file.as_os_str().to_owned();
    s.push(".rdm.json");
    PathBuf::from(s)
}

/// True while a (possibly partial) download of `file` has a live resume
/// sidecar — such a file is INCOMPLETE by definition, whatever its
/// on-disk size says (the engine preallocates the full size up front).
/// The dedupe layer uses this to never call a partial file a duplicate.
pub fn has_resume_sidecar(file: &Path) -> bool {
    state_path(file).exists()
}

/// One attempt of the connection troubleshooter (v2.5): a probe of
/// the same URL through one differently-configured client, reported
/// in plain Persian with the technical detail underneath, so the
/// result can be copy-pasted back for remote debugging instead of
/// another round of blind guessing.
#[derive(Clone, Debug, serde::Serialize)]
pub struct ProbeAttempt {
    /// Persian label of the route tried.
    pub label: String,
    pub ok: bool,
    pub status: Option<u16>,
    pub total: Option<u64>,
    pub ms: u128,
    /// Persian failure kind (TLS, proxy, timeout, DNS, HTTP …).
    pub kind: Option<String>,
    /// Technical detail (full error chain) for copy-paste reports.
    pub detail: String,
}

/// Classify a probe error chain into a plain Persian failure kind
/// (v2.5). Pure string work — unit-tested.
pub fn classify_probe_error(text: &str) -> String {
    let low = text.to_lowercase();
    if text.contains(FORBIDDEN_MESSAGE) || low.contains("403") {
        return "خطای HTTP 403 — سرور دسترسی را رد کرد".to_string();
    }
    if let Some(pos) = low.find("probe request returned") {
        let tail = &low[pos + "probe request returned".len()..];
        let code: String = tail
            .trim_start()
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        if !code.is_empty() {
            return format!("خطای HTTP {}", code);
        }
        return "خطای HTTP".to_string();
    }
    if low.contains("certificate") || low.contains("tls") || low.contains("ssl") {
        return "خطای TLS / گواهی امنیتی".to_string();
    }
    if low.contains("proxy") {
        return "پراکسی پاسخ نمی‌دهد یا در دسترس نیست".to_string();
    }
    if low.contains("timed out") || low.contains("timeout") || low.contains("deadline") {
        return "مهلت اتصال تمام شد (Timeout)".to_string();
    }
    if low.contains("dns")
        || low.contains("lookup")
        || low.contains("no such host")
        || low.contains("name or service")
    {
        return "خطای DNS — دامنه پیدا نشد".to_string();
    }
    if low.contains("connection refused") || low.contains("connection reset") {
        return "اتصال رد یا قطع شد (Connection refused/reset)".to_string();
    }
    "خطای اتصال".to_string()
}

/// Metadata of a resume sidecar, for the fresh-link check (v2.5).
#[derive(Clone, Debug)]
pub struct SidecarMeta {
    pub url: String,
    pub total: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    /// True for the single-stream sidecar, false for the segmented one.
    pub single: bool,
}

/// Read the metadata of whichever resume sidecar `file` has.
pub fn sidecar_meta(file: &Path) -> Option<SidecarMeta> {
    if let Ok(text) = std::fs::read_to_string(state_path(file)) {
        if let Ok(st) = serde_json::from_str::<ResumeState>(&text) {
            return Some(SidecarMeta {
                url: st.url,
                total: Some(st.total),
                etag: st.etag,
                last_modified: st.last_modified,
                single: false,
            });
        }
    }
    if let Ok(text) = std::fs::read_to_string(single_state_path(file)) {
        if let Ok(st) = serde_json::from_str::<SingleState>(&text) {
            return Some(SidecarMeta {
                url: st.url,
                total: st.total,
                etag: st.etag,
                last_modified: st.last_modified,
                single: true,
            });
        }
    }
    None
}

/// Point a file's resume sidecar at a new URL (v2.5, fresh link).
/// Only the URL changes — chunks/bytes/validators stay as recorded.
pub fn sidecar_set_url(file: &Path, new_url: &str) -> Result<(), String> {
    let seg = state_path(file);
    if let Ok(text) = std::fs::read_to_string(&seg) {
        if let Ok(mut st) = serde_json::from_str::<ResumeState>(&text) {
            st.url = new_url.to_string();
            let json = serde_json::to_string(&st).map_err(|e| e.to_string())?;
            return crate::fsutil::atomic_write(&seg, json.as_bytes())
                .map_err(|e| e.to_string());
        }
    }
    let single = single_state_path(file);
    if let Ok(text) = std::fs::read_to_string(&single) {
        if let Ok(mut st) = serde_json::from_str::<SingleState>(&text) {
            st.url = new_url.to_string();
            let json = serde_json::to_string(&st).map_err(|e| e.to_string())?;
            return crate::fsutil::atomic_write(&single, json.as_bytes())
                .map_err(|e| e.to_string());
        }
    }
    Err("فایل ادامهٔ دانلود (sidecar) پیدا نشد".to_string())
}

/// Validate a fresh link against a partial download's sidecar
/// (v2.5, IDM-style change-URL). Pure logic — the caller probes the
/// new URL and passes its ProbeInfo. Any doubt refuses: splicing a
/// DIFFERENT file onto existing bytes would corrupt silently.
pub fn check_fresh_link(meta: &SidecarMeta, probe: &ProbeInfo) -> Result<(), String> {
    if !probe.ranges {
        return Err(
            "سرورِ لینک تازه از ادامهٔ دانلود (Range) پشتیبانی نمی‌کند؛ لینک دیگری لازم است"
                .to_string(),
        );
    }
    let (old_total, new_total) = match (meta.total, probe.size) {
        (Some(a), Some(b)) => (a, b),
        _ => {
            return Err(
                "حجم فایل از لینک تازه یا از فایل نیمه‌کاره مشخص نیست؛ جایگزینی امن نیست"
                    .to_string(),
            )
        }
    };
    if old_total != new_total {
        return Err(format!(
            "حجم فایل لینک تازه ({} بایت) با فایل نیمه‌کاره ({} بایت) یکی نیست",
            new_total, old_total
        ));
    }
    if let (Some(a), Some(b)) = (&meta.etag, &probe.etag) {
        if a != b {
            return Err(
                "ETag لینک تازه با فایل نیمه‌کاره فرق دارد؛ احتمالاً فایل دیگری است"
                    .to_string(),
            );
        }
    }
    if let (Some(a), Some(b)) = (&meta.last_modified, &probe.last_modified) {
        if a != b {
            return Err(
                "تاریخ ویرایش (Last-Modified) لینک تازه با فایل نیمه‌کاره فرق دارد؛ احتمالاً فایل دیگری است"
                    .to_string(),
            );
        }
    }
    Ok(())
}

/// The URL a file's resume sidecar (segmented or single-stream)
/// belongs to, if one exists and parses (v2.4.3). Existence alone
/// does not prove the sidecar describes THIS download — a same-named
/// file from another URL can leave one behind.
pub fn sidecar_url(file: &Path) -> Option<String> {
    if let Ok(text) = std::fs::read_to_string(state_path(file)) {
        if let Ok(st) = serde_json::from_str::<ResumeState>(&text) {
            return Some(st.url);
        }
    }
    if let Ok(text) = std::fs::read_to_string(single_state_path(file)) {
        if let Ok(st) = serde_json::from_str::<SingleState>(&text) {
            return Some(st.url);
        }
    }
    None
}

/// Snapshot of an interrupted download from its sidecar:
/// (total bytes, downloaded bytes, per-chunk completion fractions).
/// Used to restore a paused task's progress display without probing.
pub fn sidecar_progress(file: &Path) -> Option<(u64, u64, Vec<f32>)> {
    let text = std::fs::read_to_string(state_path(file)).ok()?;
    let st: ResumeState = serde_json::from_str(&text).ok()?;
    let downloaded: u64 = st.chunks.iter().map(|c| c.got).sum();
    let segments = st
        .chunks
        .iter()
        .map(|c| {
            let len = c.end + 1 - c.start;
            if len == 0 {
                0.0
            } else {
                c.got as f32 / len as f32
            }
        })
        .collect();
    Some((st.total, downloaded, segments))
}

/// Find a resume sidecar in `dir` belonging to `url`, whatever file
/// name it sits next to (#10 wart, v2.3): a task restored after a
/// restart re-derives its file name from the URL, but the original
/// download may have used a Content-Disposition name — the sidecar
/// (which records the URL) is the ground truth. Returns
/// (file_path, total, downloaded, segments).
pub fn sidecar_progress_for_url(
    dir: &Path,
    url: &str,
) -> Option<(PathBuf, u64, u64, Vec<f32>)> {
    let rd = std::fs::read_dir(dir).ok()?;
    for e in rd.flatten() {
        let name = e.file_name();
        let name = name.to_string_lossy();
        if !name.ends_with(".rdm.json") {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(e.path()) else {
            continue;
        };
        let Ok(st) = serde_json::from_str::<ResumeState>(&text) else {
            continue;
        };
        if st.url != url {
            continue;
        }
        let file = e.path().with_file_name(name.trim_end_matches(".rdm.json"));
        let downloaded: u64 = st.chunks.iter().map(|c| c.got).sum();
        let segments = st
            .chunks
            .iter()
            .map(|c| {
                let len = c.end + 1 - c.start;
                if len == 0 {
                    0.0
                } else {
                    c.got as f32 / len as f32
                }
            })
            .collect();
        return Some((file, st.total, downloaded, segments));
    }
    None
}

/// Does the filesystem holding `dir` fill sparse gaps with real
/// zero-writes on `set_len` (#17)? True for FAT/exFAT (the XDM
/// freeze class: preallocating a multi-GB file there blocks for
/// minutes). Windows asks the volume directly; elsewhere the mount
/// table is consulted. Unknown → false (keep the fast path).
pub fn fs_fills_gaps(dir: &Path) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let mut root: Vec<u16> = dir.as_os_str().encode_wide().collect();
        if root.is_empty() {
            return false;
        }
        // GetVolumePathNameW wants a path; use the dir itself and
        // then query that volume's filesystem name.
        root.push(0);
        let mut vol = vec![0u16; 261];
        extern "system" {
            fn GetVolumePathNameW(path: *const u16, vol: *mut u16, len: u32) -> i32;
            fn GetVolumeInformationW(
                root: *const u16,
                name: *mut u16,
                name_len: u32,
                serial: *mut u32,
                max_comp: *mut u32,
                flags: *mut u32,
                fs_name: *mut u16,
                fs_len: u32,
            ) -> i32;
        }
        unsafe {
            if GetVolumePathNameW(root.as_ptr(), vol.as_mut_ptr(), vol.len() as u32) == 0 {
                return false;
            }
            let mut fs_name = vec![0u16; 64];
            if GetVolumeInformationW(
                vol.as_ptr(),
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                fs_name.as_mut_ptr(),
                fs_name.len() as u32,
            ) == 0
            {
                return false;
            }
            let end = fs_name.iter().position(|&c| c == 0).unwrap_or(fs_name.len());
            let name = String::from_utf16_lossy(&fs_name[..end]);
            return matches!(name.as_str(), "FAT" | "FAT32" | "EXFAT");
        }
    }
    #[cfg(not(windows))]
    {
        let Ok(mounts) = std::fs::read_to_string("/proc/self/mounts") else {
            return false;
        };
        let target = dir.canonicalize().unwrap_or_else(|_| dir.to_path_buf());
        let mut best: (usize, &str) = (0, "");
        for line in mounts.lines() {
            let mut it = line.split_whitespace();
            let _dev = it.next();
            let (Some(mount), Some(fstype)) = (it.next(), it.next()) else {
                continue;
            };
            let mount = mount.replace("\\040", " ");
            if target.starts_with(&mount) && mount.len() >= best.0 {
                best = (mount.len(), fstype);
            }
        }
        matches!(best.1, "vfat" | "msdos" | "exfat")
    }
}

impl Engine {
    pub fn new() -> Result<Self> {
        // Default proxy behaviour: "system" (environment variables).
        let (client, note) = Self::build_client("system", "", "")?;
        Ok(Self {
            client: std::sync::RwLock::new(client),
            proxy: Mutex::new(("system".to_string(), String::new(), String::new())),
            proxy_note: Mutex::new(note),
            sys_url_cache: Mutex::new(system_proxy().map(|(u, _)| u)),
        })
    }

    /// The current user-visible proxy warning, if any (PAC detected).
    pub fn proxy_note(&self) -> Option<String> {
        self.proxy_note.lock().unwrap().clone()
    }

    /// "system" mode only (v2.4.3): re-read the OS proxy and rebuild
    /// the cached client when it changed since the client was built.
    /// Toggling v2rayN after RDM started used to be invisible until
    /// Settings were re-saved, because the registry was read once at
    /// client-build time. Cheap by design: one registry/env read per
    /// download or probe start, never per request.
    pub fn refresh_system_proxy(&self) {
        let (mode, _addr, bypass) = self.proxy.lock().unwrap().clone();
        if mode != "system" {
            return;
        }
        let now = system_proxy().map(|(u, _)| u);
        {
            let cache = self.sys_url_cache.lock().unwrap();
            if *cache == now {
                return;
            }
        }
        match Self::build_client("system", "", &bypass) {
            Ok((c, note)) => {
                *self.client.write().unwrap() = c;
                *self.proxy_note.lock().unwrap() = note;
                *self.sys_url_cache.lock().unwrap() = now;
                crate::diag::log("system proxy changed; HTTP client rebuilt");
            }
            Err(e) => {
                crate::diag::log(&format!("system proxy refresh failed: {}", e));
            }
        }
    }

    /// Snapshot of the current HTTP client.
    pub fn client(&self) -> reqwest::Client {
        self.client.read().unwrap().clone()
    }

    /// Rebuild the HTTP client with a new proxy configuration and swap
    /// it in live (item 17: the Settings proxy used to be stored but
    /// never applied). Modes: "none" (direct), "system" (HTTPS_PROXY
    /// & friends from the environment — the fallback when the user has
    /// not configured an in-app proxy), "http" / "socks5" (manual
    /// `addr`, `bypass` = comma-separated no-proxy list). In-flight
    /// claims keep the client they started with; new claims and new
    /// downloads pick the new one up immediately.
    pub fn apply_proxy(&self, mode: &str, addr: &str, bypass: &str) {
        match Self::build_client(mode, addr, bypass) {
            Ok((c, note)) => {
                *self.client.write().unwrap() = c;
                *self.proxy.lock().unwrap() =
                    (mode.to_string(), addr.to_string(), bypass.to_string());
                *self.proxy_note.lock().unwrap() = note;
                *self.sys_url_cache.lock().unwrap() = if mode == "system" {
                    system_proxy().map(|(u, _)| u)
                } else {
                    None
                };
            }
            Err(e) => {
                crate::diag::log(&format!("apply_proxy failed: {}", e));
            }
        }
    }

    /// Build a client for a proxy configuration. Returns the client
    /// plus an optional user-visible warning (PAC detected).
    ///
    /// Deterministic by construction (v2.4.3): exactly ONE proxy
    /// source wins — the one this function resolves. When it resolves
    /// "no proxy" it calls `no_proxy()` explicitly, so reqwest's own
    /// `system-proxy` feature (env vars only; it never reads the
    /// Windows registry — the v2.4 failure) can never second-guess
    /// the decision with a stray environment variable.
    fn build_client(
        mode: &str,
        addr: &str,
        bypass: &str,
    ) -> Result<(reqwest::Client, Option<String>)> {
        Self::build_client_ex(mode, addr, bypass, false)
    }

    /// build_client with an HTTP/1.1-only variant (v2.5): the
    /// connection troubleshooter retries a failing route with HTTP/2
    /// disabled, because some filtered/proxied paths break exactly
    /// there (ALPN/h2 middlebox failures).
    fn build_client_ex(
        mode: &str,
        addr: &str,
        bypass: &str,
        http1_only: bool,
    ) -> Result<(reqwest::Client, Option<String>)> {
        let mut builder = reqwest::Client::builder();
        if http1_only {
            builder = builder.http1_only();
        }
        let mut builder = builder
            .user_agent(BROWSER_UA)
            // TLS backend (v2.4.3): pin rustls EXPLICITLY. The crate
            // is compiled with default-features = false + rustls-tls,
            // but librqbit pulls reqwest with default features into
            // the Tauri build, unifying native-tls into the binary —
            // and with both backends compiled in, the builder silently
            // defaults to native-tls/schannel on Windows, whose
            // CRL/OCSP revocation checks die on filtered/proxied
            // networks. That is a plausible root cause of "torrents
            // fine, every HTTPS probe dead" on Windows while all
            // Linux tests passed. rustls does not do OCSP/CRL
            // revocation fetching, so this class of failure is gone.
            .use_rustls_tls()
            .pool_max_idle_per_host(32)
            .connect_timeout(Duration::from_secs(15))
            // Backstop only: the engine's own slice-based stall watchdog
            // (default 10 s) is the primary defence; this just guarantees
            // no single read can hang a worker forever.
            .read_timeout(Duration::from_secs(60))
            ;
        let no_proxy = if bypass.trim().is_empty() {
            None
        } else {
            translate_no_proxy(bypass)
        };
        let mut note = None;
        match mode {
            "none" => {
                builder = builder.no_proxy();
            }
            "http" | "socks5" => {
                let addr = addr.trim();
                if addr.is_empty() {
                    // Manual mode with no address = direct, and say so
                    // deterministically instead of letting reqwest's
                    // env detection pick a random proxy up.
                    builder = builder.no_proxy();
                } else {
                    let url = manual_proxy_url(mode, addr);
                    let mut p = reqwest::Proxy::all(&url)
                        .with_context(|| format!("invalid proxy address: {}", addr))?;
                    if let Some(np) = no_proxy {
                        p = p.no_proxy(Some(np));
                    }
                    builder = builder.proxy(p);
                }
            }
            _ => {
                // "system" (and any unknown value): resolve the OS proxy
                // OURSELVES. reqwest's built-in system detection reads
                // env vars only — it never reads the Windows Internet
                // Settings registry, which is exactly where v2rayN,
                // Clash and the Windows Settings UI write the proxy.
                // Trusting reqwest here (the v2.4 fix) meant "system"
                // still went direct on Windows and every probe died
                // behind the filter. `system_proxy()` reads the
                // registry on Windows and env vars elsewhere.
                match system_proxy() {
                    Some((url, os_bypass)) => {
                        if let Ok(mut p) = reqwest::Proxy::all(&url) {
                            let np = no_proxy.or_else(|| {
                                os_bypass
                                    .as_deref()
                                    .and_then(translate_no_proxy)
                            });
                            if let Some(np) = np {
                                p = p.no_proxy(Some(np));
                            }
                            builder = builder.proxy(p);
                        }
                    }
                    None => {
                        // Our resolution found nothing anywhere:
                        // force a truly direct client.
                        builder = builder.no_proxy();
                        if pac_detected() {
                            // PAC (v2.4.3): warn loudly instead of
                            // silently going direct — a PAC setup
                            // with no static ProxyServer is exactly
                            // the case that used to look like a
                            // dead connection with no explanation.
                            note = Some(
                                "پروکسی خودکار (PAC) شناسایی شد؛ RDM از اسکریپت PAC پشتیبانی نمی‌کند و مستقیم وصل می‌شود — اگر سایتی باز نشد، پروکسی را در تنظیمات دستی وارد کنید"
                                    .to_string(),
                            );
                            crate::diag::log(
                                "PAC AutoConfigURL detected; RDM cannot evaluate PAC scripts, connecting directly",
                            );
                        }
                    }
                }
            }
        }
        Ok((builder.build()?, note))
    }

    /// The proxy URL the HTTP engine effectively uses, resolved
    /// exactly the way [`Engine::build_client`] resolves it (v2.2,
    /// item 7): manual modes yield the configured address with its
    /// scheme, "system" yields the OS proxy (Windows Internet Settings
    /// registry, else the first non-empty proxy env var),
    /// "none" (or an empty manual address) yields None. Other tools
    /// the app shells out to (yt-dlp) take this value so they follow
    /// the same route instead of silently bypassing the proxy.
    pub fn resolved_proxy_url(&self) -> Option<String> {
        let (mode, addr, _bypass) = self.proxy.lock().unwrap().clone();
        match mode.as_str() {
            "none" => None,
            "http" | "socks5" => {
                let addr = addr.trim();
                if addr.is_empty() {
                    None
                } else {
                    Some(manual_proxy_url(&mode, addr))
                }
            }
            _ => system_proxy().map(|(url, _)| url),
        }
    }

    /// Probe the URL: returns (total_size, range_supported, suggested_filename)
    pub async fn probe(&self, url: &str) -> Result<(Option<u64>, bool, String)> {
        let info = self.probe_full(url).await?;
        Ok((info.size, info.ranges, info.name))
    }

    /// Full probe: size, range support, a SANITIZED suggested
    /// filename, and the content validators (ETag / Last-Modified)
    /// the resume and mirror checks compare against (v2.2).
    pub async fn probe_full(&self, url: &str) -> Result<ProbeInfo> {
        Ok(self.probe_full_inner(url, None).await?.0)
    }

    /// probe_full with explicit request headers (cookie/Referer) —
    /// used by the fresh-link validation (v2.5), which must probe
    /// the candidate URL exactly as the resumed download will.
    pub async fn probe_full_cfg(
        &self,
        url: &str,
        cfg: &EngineConfig,
    ) -> Result<ProbeInfo> {
        Ok(self.probe_full_inner(url, Some(cfg)).await?.0)
    }

    /// Connection troubleshooter (v2.5): probe `url` through a small
    /// matrix of separately-built clients — direct, Windows system
    /// proxy, the manual proxy from settings (when configured) — and,
    /// for the first route that fails, once more with HTTP/2
    /// disabled. Probe only: no file body is downloaded and no real
    /// download is started. The result is meant to be copied and
    /// pasted back by the user, ending blind remote debugging.
    pub async fn troubleshoot(
        &self,
        url: &str,
        proxy: &(String, String, String),
    ) -> Vec<ProbeAttempt> {
        let (mode, addr, bypass) = (&proxy.0, &proxy.1, &proxy.2);
        let mut variants: Vec<(String, &str, &str, &str)> =
            vec![("مستقیم — بدون پراکسی".to_string(), "none", "", "")];
        variants.push(("پراکسی سیستم".to_string(), "system", "", ""));
        if (mode == "http" || mode == "socks5") && !addr.trim().is_empty() {
            variants.push((
                "پراکسی دستیِ تنظیمات".to_string(),
                mode.as_str(),
                addr.as_str(),
                bypass.as_str(),
            ));
        }
        let cfg = EngineConfig::default();
        let mut out: Vec<ProbeAttempt> = Vec::new();
        let mut first_failure: Option<usize> = None;
        for (i, (label, m, a, b)) in variants.iter().enumerate() {
            let attempt = self.troubleshoot_one(label, m, a, b, false, url, &cfg).await;
            if !attempt.ok && first_failure.is_none() {
                first_failure = Some(i);
            }
            out.push(attempt);
        }
        if let Some(i) = first_failure {
            let (label, m, a, b) = &variants[i];
            let label = format!("{} + فقط HTTP/1.1", label);
            let attempt = self.troubleshoot_one(&label, m, a, b, true, url, &cfg).await;
            out.push(attempt);
        }
        out
    }

    async fn troubleshoot_one(
        &self,
        label: &str,
        mode: &str,
        addr: &str,
        bypass: &str,
        http1: bool,
        url: &str,
        cfg: &EngineConfig,
    ) -> ProbeAttempt {
        let started = std::time::Instant::now();
        let client = match Self::build_client_ex(mode, addr, bypass, http1) {
            Ok((c, _note)) => c,
            Err(e) => {
                return ProbeAttempt {
                    label: label.to_string(),
                    ok: false,
                    status: None,
                    total: None,
                    ms: started.elapsed().as_millis(),
                    kind: Some("ساخت کلاینت ناموفق بود".to_string()),
                    detail: format!("{:?}", e),
                };
            }
        };
        match self.probe_full_with(&client, url, Some(cfg)).await {
            Ok((info, _resp)) => ProbeAttempt {
                label: label.to_string(),
                ok: true,
                status: Some(info.status),
                total: info.size,
                ms: started.elapsed().as_millis(),
                kind: None,
                detail: if info.ranges {
                    "Range پشتیبانی می‌شود".to_string()
                } else {
                    "Range پشتیبانی نمی‌شود (دانلود تک‌جریانی)".to_string()
                },
            },
            Err(e) => {
                let detail = format!("{:?}", e);
                ProbeAttempt {
                    label: label.to_string(),
                    ok: false,
                    status: None,
                    total: None,
                    ms: started.elapsed().as_millis(),
                    kind: Some(classify_probe_error(&detail)),
                    detail,
                }
            }
        }
    }

    /// The probe, with the download's configured headers (cookie /
    /// Referer) applied when `cfg` is given. Returns the info plus,
    /// for a plain-200 answer, the still-open response so the
    /// single-stream path can consume THAT body instead of issuing a
    /// second GET for the same file (v2.4.3).
    ///
    /// Status discipline (v2.4.3): an HTTP error status is a probe
    /// FAILURE, never a "file" whose size is the error page's length
    /// (the old code returned exactly that, and range-rejecting
    /// servers answering 416 to `bytes=0-0` blocked downloads whose
    /// plain GET would have worked — the probe now retries once
    /// without the Range header in that case).
    async fn probe_full_inner(
        &self,
        url: &str,
        cfg: Option<&EngineConfig>,
    ) -> Result<(ProbeInfo, Option<reqwest::Response>)> {
        // A download/probe start is the cheap moment to notice a
        // toggled system proxy (v2.4.3).
        self.refresh_system_proxy();
        let client = self.client();
        self.probe_full_with(&client, url, cfg).await
    }

    /// probe_full_inner through an explicit client (v2.5): the
    /// connection troubleshooter runs this same probe through
    /// several differently-configured clients. Never reads the
    /// body beyond what the probe itself needs.
    async fn probe_full_with(
        &self,
        client: &reqwest::Client,
        url: &str,
        cfg: Option<&EngineConfig>,
    ) -> Result<(ProbeInfo, Option<reqwest::Response>)> {
        let mut req = client.get(url);
        if let Some(c) = cfg {
            req = apply_cfg_headers(req, c);
        }
        let mut resp = send_probe(req.header(reqwest::header::RANGE, "bytes=0-0")).await?;
        if resp.status() == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            // 416 to a 1-byte range probe: some servers reject ANY
            // range on files they would happily serve whole. Retry
            // once as a plain GET before declaring failure.
            drop(resp);
            let mut req = client.get(url);
            if let Some(c) = cfg {
                req = apply_cfg_headers(req, c);
            }
            resp = send_probe(req).await?;
        }
        let status = resp.status();
        if status == reqwest::StatusCode::FORBIDDEN {
            // Same user-facing message the download paths use.
            anyhow::bail!("{}", FORBIDDEN_MESSAGE);
        }
        if status != reqwest::StatusCode::PARTIAL_CONTENT && !status.is_success() {
            anyhow::bail!("probe request returned {}", status);
        }
        let header = |h: reqwest::header::HeaderName| {
            resp.headers()
                .get(h)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };
        let etag = header(reqwest::header::ETAG);
        let last_modified = header(reqwest::header::LAST_MODIFIED);
        let mut name = filename_from_url(url);
        if let Some(cd) = header(reqwest::header::CONTENT_DISPOSITION) {
            if let Some(f) = filename_from_content_disposition(&cd) {
                name = f;
            }
        }
        if status == reqwest::StatusCode::PARTIAL_CONTENT {
            let total = resp
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.rsplit('/').next())
                .and_then(|n| n.parse::<u64>().ok());
            return Ok((
                ProbeInfo {
                    size: total,
                    ranges: true,
                    name,
                    etag,
                    last_modified,
                    status: status.as_u16(),
                },
                None,
            ));
        }
        let total = resp.content_length();
        Ok((
            ProbeInfo {
                size: total,
                ranges: false,
                name,
                etag,
                last_modified,
                status: status.as_u16(),
            },
            Some(resp),
        ))
    }

    /// Download `url` into `dir`. Returns the final file path.
    /// `pause` flag: set it to stop workers cleanly (state stays on disk).
    /// Live progress is written into the caller-provided `progress`.
    pub async fn download(
        &self,
        url: &str,
        dir: &Path,
        pause: Arc<AtomicBool>,
        progress: Arc<Progress>,
    ) -> Result<PathBuf> {
        self.download_mirrors(&[url.to_string()], dir, pause, progress, EngineConfig::default())
            .await
    }

    /// Download with explicit engine configuration (SSD mode, killer tuning).
    pub async fn download_with_config(
        &self,
        url: &str,
        dir: &Path,
        pause: Arc<AtomicBool>,
        progress: Arc<Progress>,
        cfg: EngineConfig,
    ) -> Result<PathBuf> {
        self.download_mirrors(&[url.to_string()], dir, pause, progress, cfg)
            .await
    }

    /// Download a file available from several mirror URLs. `urls[0]` is the
    /// primary: it names the file and owns the resume state. Every other
    /// mirror is probed and used only when it supports ranges and reports
    /// exactly the same size; mismatched/unreachable mirrors are skipped.
    pub async fn download_mirrors(
        &self,
        urls: &[String],
        dir: &Path,
        pause: Arc<AtomicBool>,
        progress: Arc<Progress>,
        cfg: EngineConfig,
    ) -> Result<PathBuf> {
        anyhow::ensure!(!urls.is_empty(), "no URLs given");
        std::fs::create_dir_all(dir)?;
        let url = urls[0].as_str();
        let (origin, prefetched) = self.probe_full_inner(url, Some(&cfg)).await?;
        let (total_opt, ranges, name) = (origin.size, origin.ranges, origin.name.clone());
        let mut out = dir.join(&name);
        // Auto-rename: a finished file with the same name (and no
        // resume sidecar FOR THIS URL — a sidecar means "resume me",
        // same path) is kept; the new download goes to
        // "name (1).ext" etc. v2.4.3: the sidecar's recorded URL is
        // checked, not just its existence — a sidecar left by a
        // DIFFERENT download of a same-named file must not make us
        // resume (or skip renaming over) the wrong bytes.
        if cfg.auto_rename
            && out.exists()
            && sidecar_url(&out).as_deref() != Some(url)
        {
            let stem = out
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default();
            let ext = out.extension().map(|s| s.to_string_lossy().into_owned());
            for n in 1..1000u32 {
                let cand_name = match &ext {
                    Some(e) => format!("{} ({}).{}", stem, n, e),
                    None => format!("{} ({})", stem, n),
                };
                let cand = dir.join(cand_name);
                // A candidate whose sidecar belongs to THIS URL is a
                // resumable earlier attempt of this same download —
                // take it. A candidate with a FOREIGN sidecar is
                // another download's partial: skip it too.
                if !cand.exists() || sidecar_url(&cand).as_deref() == Some(url) {
                    out = cand;
                    break;
                }
            }
        }
        let total = total_opt.unwrap_or(0);
        progress.total.store(total, Ordering::Relaxed);

        // Disk-space guard (v2.4.3, ideas round): refuse up front
        // when the volume cannot hold the bytes still missing,
        // instead of dying mid-download with a torn partial. Bytes
        // already on disk (a resumed, preallocated file) don't count
        // against the space needed.
        if total > 0 {
            let existing = std::fs::metadata(&out).map(|m| m.len()).unwrap_or(0);
            let need = total.saturating_sub(existing.min(total));
            if need > 0 {
                if let Ok(free) = fs2::free_space(dir) {
                    anyhow::ensure!(
                        free >= need,
                        "not enough free disk space: {} more bytes needed, {} available",
                        need,
                        free
                    );
                }
            }
        }

        if !ranges || total == 0 {
            // Fallback: single stream (server cannot do ranges). The
            // probe's 200 response is handed over so the body is not
            // fetched twice (v2.4.3).
            self.download_single(url, &out, progress.clone(), pause.clone(), cfg, prefetched)
                .await?;
            return Ok(out);
        }

        // Validate mirrors (v2.2, item 4): same size + range support
        // is no longer enough when the origin publishes content
        // validators — the mirror must present the SAME ETag /
        // Last-Modified for whichever validators the origin has,
        // otherwise its chunks could be a different file of identical
        // size interleaved into ours.
        let mut sources: Vec<String> = vec![url.to_string()];
        for m in &urls[1..] {
            if m == url {
                continue;
            }
            if let Ok((mi, _)) = self.probe_full_inner(m, Some(&cfg)).await {
                if mi.size == Some(total)
                    && mi.ranges
                    && mirror_validators_ok(&origin, &mi)
                {
                    sources.push(m.clone());
                }
            }
        }
        progress
            .mirrors
            .store(sources.len(), Ordering::Relaxed);
        let sources = Arc::new(sources);

        // Build or resume chunk map.
        let sp = state_path(&out);
        let chunk_size = if cfg.chunk_bytes > 0 {
            cfg.chunk_bytes.clamp(64 * 1024, 64 * 1024 * 1024)
        } else if cfg.ssd_mode {
            (total / 32).clamp(1024 * 1024, 16 * 1024 * 1024)
        } else {
            (total / 64).clamp(256 * 1024, 4 * 1024 * 1024)
        };
        let mut chunks: Vec<ChunkState> = Vec::new();
        let mut resumed = 0u64;
        if let Ok(text) = std::fs::read_to_string(&sp) {
            if let Ok(st) = serde_json::from_str::<ResumeState>(&text) {
                if st.url == url && st.total == total {
                    // Resume integrity (v2.2, item 2): if a content
                    // validator changed since the sidecar was written,
                    // the file behind this URL was replaced — the
                    // partial bytes on disk belong to the OLD file and
                    // splicing them onto the new one would corrupt it.
                    // Discard the sidecar and restart fresh (the chunk
                    // map below stays empty, so every byte is fetched
                    // again and the preallocated file is rewritten
                    // end to end).
                    let validators_ok = validators_match(
                        &st.etag,
                        &st.last_modified,
                        &origin.etag,
                        &origin.last_modified,
                    );
                    let tiles_ok = chunks_tile(&st.chunks, total);
                    if validators_ok && tiles_ok {
                        let mut loaded = st.chunks;
                        for c in loaded.iter_mut() {
                            // No claim is live at load time; the
                            // split boundary starts at the chunk end.
                            c.claim_to = c.end;
                            c.claimed = false;
                        }
                        resumed = loaded.iter().map(|c| c.got).sum();
                        chunks = loaded;
                    } else {
                        crate::diag::log(&format!(
                            "resume discarded for {}: content validators changed \
                             (etag {:?} -> {:?}, last-modified {:?} -> {:?}) \
                             or chunk map does not tile the file",
                            url, st.etag, origin.etag, st.last_modified,
                            origin.last_modified
                        ));
                        // #7/#20: the user sees WHY it restarted,
                        // on the task itself — not just in the log.
                        if !validators_ok {
                            progress.set_note(
                                "فایل روی سرور عوض شده بود؛ دانلود از اول شروع شد",
                            );
                        } else {
                            progress.set_note(
                                "اطلاعات ادامه‌ی دانلود ناقص بود؛ دانلود از اول شروع شد",
                            );
                        }
                        let _ = std::fs::remove_file(&sp);
                    }
                }
            }
        }
        if chunks.is_empty() {
            let mut start = 0u64;
            while start < total {
                let end = (start + chunk_size - 1).min(total - 1);
                chunks.push(ChunkState {
                    start,
                    end,
                    got: 0,
                    claimed: false,
                    fails: 0,
                    claim_to: end,
                });
                start = end + 1;
            }
        }
        progress.downloaded.store(resumed, Ordering::Relaxed);

        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .open(&out)?;
        // #17: preallocate without the FAT/exFAT start freeze.
        self.preallocate(&file, &out, total, &pause, &cfg).await?;
        let file = Arc::new(file);
        let chunks = Arc::new(Mutex::new(chunks));
        {
            // Publish the initial segment map (resumed chunks included).
            let snap: Vec<f32> = chunks
                .lock()
                .unwrap()
                .iter()
                .map(|c| {
                    let len = c.end - c.start + 1;
                    if len == 0 {
                        1.0
                    } else {
                        c.got as f32 / len as f32
                    }
                })
                .collect();
            *progress.segments.lock().unwrap() = snap;
        }
        // Fast start (v2.1): open with the full worker count right away
        // — the old 8 -> 24 ramp over ~12 s made every download feel
        // slow to "get going" even when the link was fast. Workers that
        // find no claimable chunk exit immediately, so overshooting on
        // small files costs nothing.
        let max_workers = cfg.max_workers.clamp(1, 64);
        let n_chunks = chunks.lock().unwrap().len();
        let target_workers = Arc::new(AtomicUsize::new(
            max_workers.min(n_chunks.max(1)).max(1),
        ));
        let conns: ConnRegistry = Arc::new(Mutex::new(HashMap::new()));
        let next_conn = Arc::new(AtomicU64::new(1));
        let claim_counter = Arc::new(AtomicUsize::new(0));
        let killer_on = cfg.lazy_kill && !cfg.ssd_mode;

        // Periodic state flush (crash safety).
        {
            let chunks_f = chunks.clone();
            let sp_f = sp.clone();
            let url_f = url.to_string();
            let etag_f = origin.etag.clone();
            let lm_f = origin.last_modified.clone();
            let pause_f = pause.clone();
            let prog_f = progress.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    if pause_f.load(Ordering::Relaxed) {
                        break;
                    }
                    // v2.4.3 (audit item 1): also stop when the
                    // download is FINISHED or FAILED. This loop used
                    // to break only on pause, so after Done deleted
                    // the sidecar the still-running loop rewrote it
                    // within 2 s — resurrecting a "resume state" for
                    // a complete file (and leaking the task forever).
                    if matches!(
                        *prog_f.status.lock().unwrap(),
                        Status::Done | Status::Error
                    ) {
                        break;
                    }
                    let snapshot = chunks_f.lock().unwrap().clone();
                    let segs: Vec<f32> = snapshot
                        .iter()
                        .map(|c| {
                            let len = c.end - c.start + 1;
                            if len == 0 {
                                1.0
                            } else {
                                c.got as f32 / len as f32
                            }
                        })
                        .collect();
                    *prog_f.segments.lock().unwrap() = segs;
                    let st = ResumeState {
                        url: url_f.clone(),
                        total,
                        chunks: snapshot,
                        etag: etag_f.clone(),
                        last_modified: lm_f.clone(),
                    };
                    if let Ok(text) = serde_json::to_string(&st) {
                        // Atomic (#9): a torn sidecar must never
                        // replace a valid earlier one.
                        let _ = crate::fsutil::atomic_write(&sp_f, text.as_bytes());
                    }
                }
            });
        }

        // (The adaptive ramp controller is gone: the pool now starts at
        // full size — see the fast-start note above.)

        // Lazy-connection killer: sample every connection once a second;
        // a connection whose windowed rate stays below max(floor,
        // ratio * mean-of-others) for `kill_strikes` consecutive checks is
        // aborted. Its worker un-claims the chunk remainder, so a fresh
        // connection (possibly on another mirror) picks it up.
        if killer_on {
            let conns_k = conns.clone();
            let prog = progress.clone();
            let pause_k = pause.clone();
            tokio::spawn(async move {
                let window = Duration::from_secs(3);
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if pause_k.load(Ordering::Relaxed) {
                        break;
                    }
                    let now = Instant::now();
                    let snapshot: Vec<Arc<ConnInfo>> = {
                        let map = conns_k.lock().unwrap();
                        if map.is_empty() {
                            // Download finished or between claims.
                            if matches!(*prog.status.lock().unwrap(), Status::Done | Status::Error)
                            {
                                break;
                            }
                            continue;
                        }
                        map.values().cloned().collect()
                    };
                    // Refresh samples and compute rates.
                    let mut rates: Vec<Option<f64>> = Vec::with_capacity(snapshot.len());
                    for c in &snapshot {
                        let b = c.bytes.load(Ordering::Relaxed);
                        {
                            let mut s = c.samples.lock().unwrap();
                            s.push((now, b));
                            s.retain(|(t, _)| now.duration_since(*t) <= window + Duration::from_secs(1));
                        }
                        rates.push(c.window_rate(window));
                    }
                    if snapshot.len() < 2 {
                        continue; // never kill the only connection
                    }
                    for (i, c) in snapshot.iter().enumerate() {
                        if c.started.elapsed() < cfg.kill_grace {
                            continue;
                        }
                        let rate = match rates[i] {
                            Some(r) => r,
                            None => continue,
                        };
                        let others: Vec<f64> = rates
                            .iter()
                            .enumerate()
                            .filter(|(j, _)| *j != i)
                            .filter_map(|(_, r)| *r)
                            .collect();
                        if others.is_empty() {
                            continue;
                        }
                        let mean_others =
                            others.iter().sum::<f64>() / others.len() as f64;
                        let threshold =
                            cfg.kill_floor_bps.max(cfg.kill_ratio * mean_others);
                        let mut strikes = c.strikes.lock().unwrap();
                        if rate < threshold {
                            *strikes += 1;
                            if *strikes >= cfg.kill_strikes {
                                c.abort.store(true, Ordering::Relaxed);
                                prog.lazy_kills.fetch_add(1, Ordering::Relaxed);
                            }
                        } else {
                            *strikes = 0;
                        }
                    }
                }
            });
        }

        // Worker pool supervisor. Also acts as the pool watchdog: while
        // unclaimed work remains and the pool has shrunk below target
        // (workers exit when they momentarily find no claim), it tops
        // the pool back up — a download can no longer sit forever with
        // queued chunks and zero active workers.
        let active = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        loop {
            // Tail splitting (#2): the pool target follows the LIVE
            // chunk count (splits grow it), and when a slot is free
            // with no unclaimed chunk left, the largest in-flight
            // remainder is halved so the idle slot takes the tail.
            {
                let n = chunks.lock().unwrap().len();
                target_workers.store(max_workers.min(n.max(1)).max(1), Ordering::Relaxed);
            }
            let want = target_workers.load(Ordering::Relaxed);
            let have = active.load(Ordering::Relaxed);
            // Keep the displayed worker count live (v2.4.3): it used
            // to be written only at spawn time, so the GUI kept
            // showing the initial pool size after workers exited.
            progress.workers.store(have, Ordering::Relaxed);
            let claimable = {
                let ch = chunks.lock().unwrap();
                ch.iter()
                    .any(|c| !c.claimed && c.got < c.end - c.start + 1)
            };
            if have < want && !claimable && !pause.load(Ordering::Relaxed) {
                maybe_split_tail(&chunks, &progress, &cfg);
            }
            let claimable = {
                let ch = chunks.lock().unwrap();
                ch.iter()
                    .any(|c| !c.claimed && c.got < c.end - c.start + 1)
            };
            if have < want && claimable && !pause.load(Ordering::Relaxed) {
                for _ in have..want {
                    active.fetch_add(1, Ordering::Relaxed);
                    progress.workers.store(active.load(Ordering::Relaxed), Ordering::Relaxed);
                    let (c, f, ch, pg, pf, ac) = (
                        self.client(),
                        file.clone(),
                        chunks.clone(),
                        progress.clone(),
                        pause.clone(),
                        active.clone(),
                    );
                    let ctx = WorkerCtx {
                        sources: sources.clone(),
                        conns: conns.clone(),
                        next_conn: next_conn.clone(),
                        claim_counter: claim_counter.clone(),
                        cfg: cfg.clone(),
                    };
                    handles.push(tokio::spawn(async move {
                        worker(c, ctx, f, ch, pg, pf).await;
                        ac.fetch_sub(1, Ordering::Relaxed);
                    }));
                }
            }
            let all_done = {
                let ch = chunks.lock().unwrap();
                ch.iter().all(|c| c.got >= c.end - c.start + 1)
            };
            if all_done {
                break;
            }
            if pause.load(Ordering::Relaxed) && active.load(Ordering::Relaxed) == 0 {
                // Persist and exit as Paused (atomically, #9).
                let snapshot = chunks.lock().unwrap().clone();
                let st = ResumeState {
                    url: url.to_string(),
                    total,
                    chunks: snapshot,
                    etag: origin.etag.clone(),
                    last_modified: origin.last_modified.clone(),
                };
                if let Ok(text) = serde_json::to_string(&st) {
                    let _ = crate::fsutil::atomic_write(&sp, text.as_bytes());
                }
                *progress.status.lock().unwrap() = Status::Paused;
                return Ok(out);
            }
            let fatal_err = progress.error.lock().unwrap().clone();
            if let Some(e) = fatal_err {
                // v2.4.3: do NOT abandon the pool on the first
                // worker's fatal error. The old code returned here
                // immediately, leaving the other workers running
                // detached against a file the caller already
                // considered finished-with-error. Workers now stop
                // on `progress.error` itself (see worker/run_claim),
                // so await every handle, persist the chunk map for
                // a later resume, and only then surface the error.
                // (The caller's pause flag is deliberately NOT
                // touched — the Manager reads it to tell a pause
                // apart from an error.)
                for h in handles.drain(..) {
                    let _ = h.await;
                }
                let snapshot = chunks.lock().unwrap().clone();
                let st = ResumeState {
                    url: url.to_string(),
                    total,
                    chunks: snapshot,
                    etag: origin.etag.clone(),
                    last_modified: origin.last_modified.clone(),
                };
                if let Ok(text) = serde_json::to_string(&st) {
                    let _ = crate::fsutil::atomic_write(&sp, text.as_bytes());
                }
                *progress.status.lock().unwrap() = Status::Error;
                return Err(anyhow!(e));
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }

        for h in handles {
            let _ = h.await;
        }
        let _ = std::fs::remove_file(&sp);
        // #5 honesty: a download assembled from mirrors or resumed
        // across sessions has no end-to-end checksum from any server
        // (HTTP offers none) — say so on the task instead of letting
        // "Done" imply verified.
        if sources.len() > 1 || resumed > 0 {
            progress.set_note(
                "چک‌سام سرور برای بررسی کامل فایل موجود نیست؛ سلامت فایل قابل تأیید نیست",
            );
        }
        *progress.status.lock().unwrap() = Status::Done;
        Ok(out)
    }

    /// Grow `file` to `total` bytes (#17, v2.3). On filesystems
    /// that fill sparse gaps with real zero-writes (FAT/exFAT —
    /// XDM's documented multi-minute start freeze), grow in
    /// 512 KiB steps instead, yielding between steps so the start
    /// path never blocks for the whole file at once. Everywhere
    /// else a single `set_len` (sparse, instant) is used, exactly
    /// as before. `cfg.force_step_alloc` exists so tests can drive
    /// the stepped path on any filesystem.
    async fn preallocate(
        &self,
        file: &File,
        out: &Path,
        total: u64,
        pause: &Arc<AtomicBool>,
        cfg: &EngineConfig,
    ) -> Result<()> {
        let dir = out.parent().unwrap_or_else(|| Path::new("."));
        if !cfg.force_step_alloc && !fs_fills_gaps(dir) {
            file.set_len(total)?;
            return Ok(());
        }
        const STEP: u64 = 512 * 1024;
        let mut cur = file.metadata().map(|m| m.len()).unwrap_or(0);
        while cur < total {
            let next = (cur + STEP).min(total);
            file.set_len(next)?;
            cur = next;
            if pause.load(Ordering::Relaxed) {
                break; // workers will not start; supervisor reports Paused
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    async fn download_single(
        &self,
        url: &str,
        out: &Path,
        progress: Arc<Progress>,
        pause: Arc<AtomicBool>,
        cfg: EngineConfig,
        prefetched: Option<reqwest::Response>,
    ) -> Result<()> {
        // Single-stream downloads (no range support) — v2.3 rework
        // of pitfall #14. A sidecar (`<file>.rdm-single.json`)
        // records how far we got; on (re)start we try to resume
        // with a Range request — some servers accept ranges on GET
        // even though the probe said otherwise — and only when the
        // server refuses (answers 200) do we start over, which is
        // then surfaced on the task as an explicit note (XDM's
        // mustStartOver), never a silent truncation. Transient
        // failures retry with backoff up to the configured budget.
        let sp = single_state_path(out);
        let max_attempts = cfg.max_chunk_retries.max(1);
        let mut attempt: u32 = 0;
        let mut prefetched = prefetched;
        loop {
            attempt += 1;
            match self
                .single_attempt(url, out, &sp, &progress, &pause, &cfg, prefetched.take())
                .await
            {
                Ok(SingleOutcome::Done) => {
                    *progress.status.lock().unwrap() = Status::Done;
                    return Ok(());
                }
                Ok(SingleOutcome::Paused) => {
                    *progress.status.lock().unwrap() = Status::Paused;
                    return Ok(());
                }
                Err(e) => {
                    if pause.load(Ordering::Relaxed) {
                        *progress.status.lock().unwrap() = Status::Paused;
                        return Ok(());
                    }
                    // Fatal statuses were already bailed as anyhow
                    // errors with the status in the message; retry
                    // only transient-looking failures.
                    let msg = format!("{}", e);
                    let fatal = msg.contains("returned 4")
                        || msg.contains(FORBIDDEN_MESSAGE);
                    if fatal || attempt > max_attempts {
                        return Err(e);
                    }
                    if !sleep_unless_paused(&pause, backoff_for(attempt)).await {
                        *progress.status.lock().unwrap() = Status::Paused;
                        return Ok(());
                    }
                }
            }
        }
    }

    async fn single_attempt(
        &self,
        url: &str,
        out: &Path,
        sp: &Path,
        progress: &Arc<Progress>,
        pause: &Arc<AtomicBool>,
        cfg: &EngineConfig,
        prefetched: Option<reqwest::Response>,
    ) -> Result<SingleOutcome> {
        // Load prior partial state, if any.
        let prior: Option<SingleState> = std::fs::read_to_string(sp)
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok())
            .filter(|s: &SingleState| s.url == url && s.got > 0);
        let prior_got = prior.as_ref().map(|s| s.got).unwrap_or(0);
        let on_disk = std::fs::metadata(out).map(|m| m.len()).unwrap_or(0);
        let resume_from = if prior_got > 0 && on_disk >= prior_got {
            prior_got
        } else {
            0
        };

        // v2.4.3: consume the probe's already-open 200 response
        // when there is nothing to resume — the file body is not
        // fetched twice. A resume always issues its own Range
        // request (the prefetched body starts at byte 0).
        let mut resp = match prefetched {
            Some(r) if resume_from == 0 => r,
            _ => {
                let mut req = apply_cfg_headers(self.client().get(url), cfg);
                if resume_from > 0 {
                    req = req.header(
                        reqwest::header::RANGE,
                        format!("bytes={}-", resume_from),
                    );
                }
                req.send().await.context("download request failed")?
            }
        };
        let status = resp.status();
        // Status guard (v2.2, item 6): an error response is not a
        // file. Before this, a 403/404 on a non-range server was
        // streamed to disk and reported as a successful (empty or
        // error-page) download.
        if status == reqwest::StatusCode::FORBIDDEN {
            anyhow::bail!("{}", FORBIDDEN_MESSAGE);
        }
        if status != reqwest::StatusCode::PARTIAL_CONTENT && !status.is_success() {
            anyhow::bail!("download request returned {}", status);
        }
        let header = |h: reqwest::header::HeaderName| {
            resp.headers()
                .get(h)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };
        let etag = header(reqwest::header::ETAG);
        let last_modified = header(reqwest::header::LAST_MODIFIED);

        let mut got: u64;
        let mut file: File;
        if status == reqwest::StatusCode::PARTIAL_CONTENT && resume_from > 0 {
            // Resume accepted — but only if the span really starts
            // where we asked and the file did not change under us.
            let range_ok = parse_content_range(resp.headers())
                .map(|(s, _)| s == resume_from)
                .unwrap_or(false);
            let validators_ok = match &prior {
                Some(p) => validators_match(&p.etag, &p.last_modified, &etag, &last_modified),
                None => true,
            };
            if !range_ok || !validators_ok {
                progress.set_note(
                    "سرور ادامه‌ی دانلود را قبول نکرد؛ دانلود از اول شروع شد",
                );
                file = File::create(out)?;
                got = 0;
            } else {
                // v2.4.3 (critical audit #2): do NOT open with
                // append(true) against the sidecar's word alone.
                // The sidecar is flushed only every 1 MiB, so after
                // a crash the file can hold up to 1 MiB MORE than
                // the recorded `got`; appends would land at the
                // physical end while the Range stream starts at the
                // recorded offset, splicing a duplicated megabyte
                // into the middle of the file. Truncate the
                // unrecorded tail first — appends then land exactly
                // at `resume_from`.
                file = File::options().write(true).open(out)?;
                file.set_len(resume_from)?;
                file.seek(std::io::SeekFrom::End(0))?;
                got = resume_from;
            }
        } else {
            if resume_from > 0 {
                // We asked for a resume and got a fresh 200: the
                // server cannot resume. Explicit, not silent (#14).
                progress.set_note(
                    "سرور ادامه‌ی دانلود را قبول نکرد؛ دانلود از اول شروع شد",
                );
            }
            file = File::create(out)?;
            got = 0;
        }
        if let Some(t) = resp.content_length() {
            progress.total.store(got + t, Ordering::Relaxed);
        }
        progress.downloaded.store(got, Ordering::Relaxed);

        let save_state = |got: u64,
                          file: &File,
                          etag: &Option<String>,
                          lm: &Option<String>|
         -> Result<()> {
            file.sync_all().ok();
            let st = SingleState {
                url: url.to_string(),
                got,
                total: Some(progress.total.load(Ordering::Relaxed)),
                etag: etag.clone(),
                last_modified: lm.clone(),
            };
            let text = serde_json::to_string(&st)?;
            crate::fsutil::atomic_write(sp, text.as_bytes())?;
            Ok(())
        };

        let stall = cfg.stall_timeout;
        let mut last_progress = Instant::now();
        let mut since_save = 0u64;
        loop {
            // Sliced reads: pause lands promptly and a silent
            // server surfaces as an error instead of an eternal hang.
            let item = match tokio::time::timeout(IO_SLICE, resp.chunk()).await {
                Ok(v) => v,
                Err(_) => {
                    if pause.load(Ordering::Relaxed) {
                        save_state(got, &file, &etag, &last_modified)?;
                        return Ok(SingleOutcome::Paused);
                    }
                    if last_progress.elapsed() > stall {
                        save_state(got, &file, &etag, &last_modified)?;
                        anyhow::bail!(
                            "connection stalled (no bytes for {}s)",
                            stall.as_secs()
                        );
                    }
                    continue;
                }
            };
            let chunk = match item {
                Ok(Some(c)) => c,
                Ok(None) => break,
                Err(e) => {
                    save_state(got, &file, &etag, &last_modified)?;
                    return Err(anyhow::Error::new(e).context("stream error"));
                }
            };
            last_progress = Instant::now();
            if pause.load(Ordering::Relaxed) {
                save_state(got, &file, &etag, &last_modified)?;
                return Ok(SingleOutcome::Paused);
            }
            file.write_all(&chunk)
                .map_err(|e| anyhow::anyhow!("disk write failed: {}", e))?;
            got += chunk.len() as u64;
            since_save += chunk.len() as u64;
            progress.downloaded.store(got, Ordering::Relaxed);
            if since_save >= 1024 * 1024 {
                save_state(got, &file, &etag, &last_modified)?;
                since_save = 0;
            }
            if !throttle(progress, cfg.speed_limit_bps, pause).await {
                save_state(got, &file, &etag, &last_modified)?;
                return Ok(SingleOutcome::Paused);
            }
        }
        // Early-EOF guard (audit 2026-12-07, severe): when the size is
        // known (the response carried a Content-Length), EOF before
        // that many bytes is a TRUNCATED download, not a completion.
        // The old code fell through to Done here and deleted the
        // sidecar, blessing a partial file with no way to resume.
        // (reqwest surfaces most truncations as stream errors, but a
        // proxy that re-frames the body can end it cleanly-short.)
        let total = progress.total.load(Ordering::Relaxed);
        if total > 0 && got < total {
            save_state(got, &file, &etag, &last_modified)?;
            anyhow::bail!(
                "connection closed early ({} of {} bytes)",
                got,
                total
            );
        }
        let _ = std::fs::remove_file(sp);
        Ok(SingleOutcome::Done)
    }
}

/// Shared per-download context handed to every worker.
#[derive(Clone)]
struct WorkerCtx {
    sources: Arc<Vec<String>>,
    conns: ConnRegistry,
    next_conn: Arc<AtomicU64>,
    claim_counter: Arc<AtomicUsize>,
    cfg: EngineConfig,
}

/// Minimum in-memory accumulation before a disk write in SSD mode.
const SSD_FLUSH_BYTES: usize = 4 * 1024 * 1024;

async fn worker(
    client: reqwest::Client,
    ctx: WorkerCtx,
    file: Arc<File>,
    chunks: Arc<Mutex<Vec<ChunkState>>>,
    progress: Arc<Progress>,
    pause: Arc<AtomicBool>,
) {
    loop {
        if pause.load(Ordering::Relaxed) {
            return;
        }
        // v2.4.3: a fatal error anywhere in the pool stops every
        // worker — the supervisor awaits all handles before
        // surfacing the error, and a pool that kept claiming would
        // deadlock that wait (and keep writing to a failed file).
        if progress.error.lock().unwrap().is_some() {
            return;
        }
        // Claim the unfinished chunk with the most remaining work.
        let claim = {
            let mut ch = chunks.lock().unwrap();
            let best = ch
                .iter()
                .enumerate()
                .filter(|(_, c)| !c.claimed && c.got < c.end - c.start + 1)
                .max_by_key(|(_, c)| (c.end - c.start + 1) - c.got)
                .map(|(i, _)| i);
            match best {
                Some(i) => {
                    ch[i].claimed = true;
                    // A fresh claim may write to the chunk's end;
                    // a tail split may lower this mid-flight (#2).
                    ch[i].claim_to = ch[i].end;
                    Some((i, ch[i].start + ch[i].got, ch[i].end))
                }
                None => None,
            }
        };
        let (idx, from, to) = match claim {
            Some(v) => v,
            None => return,
        };
        // Round-robin across mirrors for each new claim.
        let url = ctx.sources
            [ctx.claim_counter.fetch_add(1, Ordering::Relaxed) % ctx.sources.len()]
        .clone();

        // Register this connection with the lazy-killer monitor.
        let conn_id = ctx.next_conn.fetch_add(1, Ordering::Relaxed);
        let conn = ConnInfo::new();
        ctx.conns
            .lock()
            .unwrap()
            .insert(conn_id, conn.clone());

        let got_before = {
            let ch = chunks.lock().unwrap();
            ch.get(idx).map(|c| c.got).unwrap_or(0)
        };
        let outcome = run_claim(
            &client,
            &url,
            &file,
            &chunks,
            idx,
            from,
            to,
            &progress,
            &pause,
            &conn,
            ctx.cfg.clone(),
        )
        .await;

        ctx.conns.lock().unwrap().remove(&conn_id);
        let got_now = {
            let ch = chunks.lock().unwrap();
            ch.get(idx).map(|c| c.got).unwrap_or(0)
        };
        let progressed = got_now > got_before;
        // Normalize RetryAfter into Retry + a minimum wait, so the
        // budget/backoff logic below exists exactly once.
        let (outcome, retry_floor) = match outcome {
            ClaimOutcome::RetryAfter(e, d) => (ClaimOutcome::Retry(e), d),
            other => (other, Duration::ZERO),
        };
        match outcome {
            ClaimOutcome::Done => {
                // Stream ended. If the chunk is still incomplete and
                // this claim gained nothing, the server is closing early
                // on us — count it, so we cannot spin forever.
                let complete = {
                    let ch = chunks.lock().unwrap();
                    ch.get(idx)
                        .map(|c| c.got >= c.end - c.start + 1)
                        .unwrap_or(true)
                };
                if complete || progressed {
                    set_fails(&chunks, idx, 0);
                    continue;
                }
                if bump_fails(&chunks, idx) > ctx.cfg.max_chunk_retries {
                    *progress.error.lock().unwrap() = Some(
                        "server keeps closing the connection early".to_string(),
                    );
                    return;
                }
                if !sleep_unless_paused(&pause, backoff_for(get_fails(&chunks, idx))).await {
                    return;
                }
            }
            ClaimOutcome::Killed => {
                // Killed: remainder already un-claimed; loop so this (or a
                // respawned) worker reclaims it with a fresh connection.
                if progressed {
                    set_fails(&chunks, idx, 0);
                }
                continue;
            }
            ClaimOutcome::Paused => return,
            ClaimOutcome::Retry(e) => {
                if progressed {
                    set_fails(&chunks, idx, 0);
                    continue;
                }
                let fails = bump_fails(&chunks, idx);
                if fails > ctx.cfg.max_chunk_retries {
                    *progress.error.lock().unwrap() = Some(format!(
                        "download failed after {} retries: {}",
                        fails, e
                    ));
                    return;
                }
                let wait = backoff_for(fails).max(retry_floor);
                if !sleep_unless_paused(&pause, wait).await {
                    return;
                }
            }
            ClaimOutcome::Forbidden => {
                // Item 6: a couple of attempts only, then the clear
                // user-facing message — never the full retry budget.
                if progressed {
                    set_fails(&chunks, idx, 0);
                    continue;
                }
                let fails = bump_fails(&chunks, idx);
                if fails > FORBIDDEN_MAX_ATTEMPTS {
                    *progress.error.lock().unwrap() =
                        Some(FORBIDDEN_MESSAGE.to_string());
                    return;
                }
                if !sleep_unless_paused(&pause, backoff_for(fails)).await {
                    return;
                }
            }
            ClaimOutcome::RetryAfter(..) => {
                unreachable!("normalized into Retry above")
            }
            ClaimOutcome::Fatal(e) => {
                *progress.error.lock().unwrap() = Some(e);
                return;
            }
        }
    }
}

/// Result of one single-stream attempt (#14).
enum SingleOutcome {
    Done,
    Paused,
}

enum ClaimOutcome {
    /// Stream ended (chunk may still be incomplete on an early close —
    /// the worker judges by whether bytes were gained).
    Done,
    /// Aborted by the lazy-killer monitor; remainder already un-claimed.
    Killed,
    Paused,
    /// Transient failure (network error, stall timeout, 429/5xx):
    /// un-claimed, eligible for a bounded retry with backoff.
    Retry(String),
    /// Transient failure where the server named its own minimum wait
    /// (`Retry-After` on 429/503): retry after at least this delay.
    RetryAfter(String, Duration),
    /// 403 Forbidden (v2.2, item 6): anti-bot / expired-link refusal.
    /// The worker applies a much smaller budget than for transient
    /// errors, then fails with a user-facing message.
    Forbidden,
    /// Non-retryable failure (404/410/416, disk errors): surface now.
    Fatal(String),
}

/// 403s get a couple of attempts, not the full transient budget —
/// an anti-bot wall or an expired signed link does not heal by
/// hammering, and the user should hear about it quickly (item 6).
const FORBIDDEN_MAX_ATTEMPTS: u32 = 2;

/// The user-facing task error for a 403 refusal (item 6) — shown in
/// the GUI instead of a raw status dump.
const FORBIDDEN_MESSAGE: &str =
    "سرور دسترسی را رد کرد (403) — ممکن است لینک منقضی شده باشد یا سرور دانلود مستقیم را مسدود کرده باشد";

/// Longest `Retry-After` the engine will honour; beyond this the
/// normal backoff takes over (a broken or hostile server must not
/// park a download for hours).
const RETRY_AFTER_CAP: Duration = Duration::from_secs(120);

/// Parse a `Content-Range: bytes <start>-<end>/<total|*>` header
/// into (start, end). Anything malformed yields None.
fn parse_content_range(headers: &reqwest::header::HeaderMap) -> Option<(u64, u64)> {
    let v = headers.get(reqwest::header::CONTENT_RANGE)?.to_str().ok()?;
    let v = v.trim().strip_prefix("bytes ")?.trim();
    let (span, _total) = v.split_once('/')?;
    let (s, e) = span.split_once('-')?;
    Some((s.trim().parse().ok()?, e.trim().parse().ok()?))
}

/// Parse a `Retry-After` header (delta-seconds form only), capped
/// at [`RETRY_AFTER_CAP`]. The HTTP-date form is not parsed; the
/// caller falls back to exponential backoff.
fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let v = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let secs: u64 = v.trim().parse().ok()?;
    Some(Duration::from_secs(secs).min(RETRY_AFTER_CAP))
}

fn get_fails(chunks: &Arc<Mutex<Vec<ChunkState>>>, idx: usize) -> u32 {
    let ch = chunks.lock().unwrap();
    ch.get(idx).map(|c| c.fails).unwrap_or(0)
}

fn set_fails(chunks: &Arc<Mutex<Vec<ChunkState>>>, idx: usize, v: u32) {
    let mut ch = chunks.lock().unwrap();
    if let Some(c) = ch.get_mut(idx) {
        c.fails = v;
    }
}

fn bump_fails(chunks: &Arc<Mutex<Vec<ChunkState>>>, idx: usize) -> u32 {
    let mut ch = chunks.lock().unwrap();
    if let Some(c) = ch.get_mut(idx) {
        c.fails += 1;
        c.fails
    } else {
        0
    }
}

/// Exponential backoff for chunk retries: 0.5 s, 1 s, 2 s, 4 s, capped 8 s.
fn backoff_for(fails: u32) -> Duration {
    let shift = fails.saturating_sub(1).min(4);
    Duration::from_millis(500u64 << shift).min(Duration::from_secs(8))
}

/// Download-wide speed cap: sleeps until the bytes downloaded so far
/// are back on schedule for `cap_bps`. Returns false when paused
/// (the caller then exits as Paused).
async fn throttle(progress: &Arc<Progress>, cap_bps: u64, pause: &Arc<AtomicBool>) -> bool {
    if cap_bps == 0 {
        return true;
    }
    loop {
        let wait = {
            let mut anchor = progress.throttle_anchor.lock().unwrap();
            let now = Instant::now();
            let cur = progress.downloaded.load(Ordering::Relaxed);
            let (t0, b0) = *anchor.get_or_insert((now, cur));
            let elapsed = now.duration_since(t0).as_secs_f64();
            let ahead = cur.saturating_sub(b0) as f64 - elapsed * cap_bps as f64;
            if ahead <= 0.0 {
                return true;
            }
            Duration::from_secs_f64(ahead / cap_bps as f64).min(Duration::from_millis(250))
        };
        if !sleep_unless_paused(pause, wait).await {
            return false;
        }
    }
}

/// Sleep in short slices so a pause request lands promptly even while a
/// worker is backing off. Returns false when the worker should exit.
async fn sleep_unless_paused(pause: &Arc<AtomicBool>, total: Duration) -> bool {
    let step = Duration::from_millis(150);
    let mut left = total;
    while left > Duration::ZERO {
        if pause.load(Ordering::Relaxed) {
            return false;
        }
        let s = step.min(left);
        tokio::time::sleep(s).await;
        left -= s;
    }
    !pause.load(Ordering::Relaxed)
}

/// How often a blocked read/send is interrupted to re-check the pause
/// and abort flags — this is what makes pause (and kills) land within
/// ~half a second instead of whenever the server feels like answering.
const IO_SLICE: Duration = Duration::from_millis(500);

/// Fetch one claimed byte range [from, to] and write it positionally.
/// Updates the chunk's `got` only for bytes actually flushed to disk, so a
/// killed/paused claim leaves an accurate, reclaimable remainder.
///
/// Stall watchdog: both the response wait and every body read run in
/// `IO_SLICE` slices. If no bytes arrive for `cfg.stall_timeout`, the
/// connection is dropped and the claim returns `Retry` — regardless of
/// whether the rest of the pool is healthy (the uniform-stall case that
/// used to freeze downloads forever).
#[allow(clippy::too_many_arguments)]
async fn run_claim(
    client: &reqwest::Client,
    url: &str,
    file: &Arc<File>,
    chunks: &Arc<Mutex<Vec<ChunkState>>>,
    idx: usize,
    from: u64,
    to: u64,
    progress: &Arc<Progress>,
    pause: &Arc<AtomicBool>,
    conn: &Arc<ConnInfo>,
    cfg: EngineConfig,
) -> ClaimOutcome {
    // — Response wait, sliced so pause/abort/stall all land promptly. —
    let send_fut = apply_cfg_headers(client.get(url), &cfg)
        .header(reqwest::header::RANGE, format!("bytes={}-{}", from, to))
        .send();
    tokio::pin!(send_fut);
    let wait_start = Instant::now();
    let mut resp = loop {
        match tokio::time::timeout(IO_SLICE, &mut send_fut).await {
            Ok(Ok(r)) => break r,
            Ok(Err(e)) => {
                unclaim(chunks, idx);
                return ClaimOutcome::Retry(format!("request failed: {}", e));
            }
            Err(_) => {
                if pause.load(Ordering::Relaxed)
                    || progress.error.lock().unwrap().is_some()
                {
                    unclaim(chunks, idx);
                    return ClaimOutcome::Paused;
                }
                if conn.abort.load(Ordering::Relaxed) {
                    unclaim(chunks, idx);
                    return ClaimOutcome::Killed;
                }
                if wait_start.elapsed() > (cfg.stall_timeout * 2).max(Duration::from_secs(5)) {
                    unclaim(chunks, idx);
                    progress.lazy_kills.fetch_add(1, Ordering::Relaxed);
                    return ClaimOutcome::Retry(
                        "server did not answer the range request in time".to_string(),
                    );
                }
            }
        }
    };
    match resp.status() {
        reqwest::StatusCode::PARTIAL_CONTENT => {
            // Content-Range validation (v2.2, item 1): the bytes of
            // this response are about to be written positionally at
            // `from`. A 206 whose Content-Range names any OTHER span
            // (a misbehaving server/CDN/proxy answering a different
            // range than requested) would silently corrupt the file,
            // chunk by chunk — reject it and never write a byte.
            match parse_content_range(resp.headers()) {
                // A server may legally return LESS than asked (e < to):
                // the remainder is re-claimed after this stream ends.
                // A WIDER span (e > to, e.g. from -> EOF, a real file-host
                // behaviour) is also safe: the overshoot guard in the
                // stream loop truncates writes at this chunk's current
                // claim_to, so extra bytes are never written. What must
                // never pass is a span starting anywhere but `from`.
                Some((s, e)) if s == from && e >= s => {}
                // No Content-Range at all on a 206: non-compliant but
                // real (v2.1.2 accepted these). Blind acceptance was
                // flagged in the 2026-12-07 audit: with no declared
                // span, a body starting at the WRONG offset would be
                // written positionally and corrupt the file. The
                // compromise that keeps real hosts working: accept
                // only when the response's Content-Length is
                // consistent with the body starting at `from` — either
                // exactly the claimed span, or the rest of the file
                // (from -> EOF). Chunked/unknown length with no
                // Content-Range is unverifiable: reject and retry.
                None => {
                    let span_len = to - from + 1;
                    let total = progress.total();
                    let consistent = match resp.content_length() {
                        Some(cl) => {
                            cl == span_len || (total > 0 && from + cl == total)
                        }
                        None => false,
                    };
                    if !consistent {
                        unclaim(chunks, idx);
                        return ClaimOutcome::Retry(format!(
                            "206 without Content-Range and an inconsistent Content-Length (span {} bytes from {})",
                            span_len, from
                        ));
                    }
                }
                other => {
                    unclaim(chunks, idx);
                    return ClaimOutcome::Retry(format!(
                        "server answered range {}-{} with mismatched Content-Range {:?}",
                        from, to, other
                    ));
                }
            }
        }
        s if s == reqwest::StatusCode::NOT_FOUND
            || s == reqwest::StatusCode::GONE
            || s == reqwest::StatusCode::RANGE_NOT_SATISFIABLE =>
        {
            unclaim(chunks, idx);
            return ClaimOutcome::Fatal(format!("range request returned {}", s));
        }
        s if s == reqwest::StatusCode::FORBIDDEN => {
            // 403 (v2.2, item 6): anti-bot / expired-link refusals do
            // not heal by hammering — the worker gives it a much
            // smaller budget than transient errors and then surfaces
            // a clear, user-facing message.
            unclaim(chunks, idx);
            return ClaimOutcome::Forbidden;
        }
        s if s == reqwest::StatusCode::TOO_MANY_REQUESTS
            || s == reqwest::StatusCode::SERVICE_UNAVAILABLE =>
        {
            // Honour Retry-After when the server sends one (v2.2,
            // item 6): backing off on the server's own schedule is
            // both politer and faster than guessing.
            let after = parse_retry_after(resp.headers());
            unclaim(chunks, idx);
            return match after {
                Some(d) => ClaimOutcome::RetryAfter(
                    format!("range request returned {}", s),
                    d,
                ),
                None => {
                    ClaimOutcome::Retry(format!("range request returned {}", s))
                }
            };
        }
        s => {
            unclaim(chunks, idx);
            return ClaimOutcome::Retry(format!("range request returned {}", s));
        }
    }

    let mut flushed = from; // next byte offset not yet on disk
    let mut buf: Vec<u8> = Vec::new(); // SSD-mode write buffer
    let mut buf_start = from;
    let mut last_progress = Instant::now();

    // — Body read loop, sliced the same way. —
    loop {
        let item = match tokio::time::timeout(IO_SLICE, resp.chunk()).await {
            Ok(v) => v,
            Err(_) => {
                // No data this slice. Pause and killer verdicts first,
                // then the hard stall timeout.
                if pause.load(Ordering::Relaxed)
                    || progress.error.lock().unwrap().is_some()
                {
                    let _ = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx);
                    unclaim(chunks, idx);
                    return ClaimOutcome::Paused;
                }
                if conn.abort.load(Ordering::Relaxed) {
                    let _ = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx);
                    unclaim(chunks, idx);
                    return ClaimOutcome::Killed;
                }
                if last_progress.elapsed() > cfg.stall_timeout {
                    let _ = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx);
                    unclaim(chunks, idx);
                    progress.lazy_kills.fetch_add(1, Ordering::Relaxed);
                    return ClaimOutcome::Retry(format!(
                        "connection stalled (no bytes for {}s)",
                        cfg.stall_timeout.as_secs()
                    ));
                }
                continue;
            }
        };
        let mut bytes = match item {
            Ok(Some(b)) => b,
            Ok(None) => break, // stream ended
            Err(e) => {
                let _ = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx);
                unclaim(chunks, idx);
                return ClaimOutcome::Retry(format!("stream error: {}", e));
            }
        };
        last_progress = Instant::now();
        // Overshoot guard (v2.2, item 1): never accept more bytes
        // than the validated range holds — a server streaming past
        // the range end would overwrite the next chunk's span and
        // over-credit this chunk's `got`. The limit is the chunk's
        // CURRENT `claim_to` (v2.3, #2): a tail split lowers it
        // mid-flight, and this claim must stop exactly there so the
        // split-off remainder is written by its own connection only.
        {
            let limit = {
                let ch = chunks.lock().unwrap();
                ch.get(idx).map(|c| c.claim_to).unwrap_or(to)
            };
            let received = (flushed - from) + buf.len() as u64;
            let allowed = (limit + 1).saturating_sub(from + received);
            if allowed == 0 {
                break; // claim span already complete; extra bytes are junk
            }
            if bytes.len() as u64 > allowed {
                bytes.truncate(allowed as usize);
            }
        }
        conn.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        if pause.load(Ordering::Relaxed) {
            // Bytes already arrived are still valid sequential data —
            // flush them before honouring the pause.
            if cfg.ssd_mode {
                if buf.is_empty() {
                    buf_start = flushed;
                }
                progress
                    .buffered
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                buf.extend_from_slice(&bytes);
            } else if write_at(file, &bytes, flushed).is_ok() {
                let n = bytes.len() as u64;
                progress.downloaded.fetch_add(n, Ordering::Relaxed);
                flushed += n;
                let mut ch = chunks.lock().unwrap();
                if let Some(c) = ch.get_mut(idx) {
                    c.got = flushed - c.start;
                }
            }
            let _ = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx);
            unclaim(chunks, idx);
            return ClaimOutcome::Paused;
        }
        if conn.abort.load(Ordering::Relaxed) {
            // Lazy-killer verdict: flush what we have (it is valid,
            // sequential data), then drop the connection. The
            // remainder stays un-claimed for a fresh connection.
            let _ = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx);
            unclaim(chunks, idx);
            return ClaimOutcome::Killed;
        }
        if cfg.ssd_mode {
            // Shared buffer budget (#16, v2.3): `ssd_flush_bytes` is
            // the TOTAL across all connections of this download, not
            // a per-connection threshold. Incoming bytes are fed in
            // ≤64 KiB sub-slices; whenever the SHARED buffered total
            // reaches the budget, this connection flushes its own
            // buffer. Provable peak: budget + 64 KiB × connections.
            let mut rest = &bytes[..];
            while !rest.is_empty() {
                let take = rest.len().min(64 * 1024);
                if buf.is_empty() {
                    buf_start = flushed + buf.len() as u64;
                }
                buf.extend_from_slice(&rest[..take]);
                progress
                    .buffered
                    .fetch_add(take as u64, Ordering::Relaxed);
                rest = &rest[take..];
                if progress.buffered.load(Ordering::Relaxed)
                    >= cfg.ssd_flush_bytes.max(1) as u64
                {
                    match flush_buffer(file, &mut buf, buf_start, progress, chunks, idx) {
                        Ok(f) => {
                            flushed = f;
                            buf_start = flushed;
                        }
                        Err(e) => {
                            unclaim(chunks, idx);
                            return ClaimOutcome::Fatal(e);
                        }
                    }
                    if !throttle(progress, cfg.speed_limit_bps, pause).await {
                        unclaim(chunks, idx);
                        return ClaimOutcome::Paused;
                    }
                }
            }
        } else {
            // Write straight through at the running offset.
            if write_at(file, &bytes, flushed).is_err() {
                unclaim(chunks, idx);
                return ClaimOutcome::Fatal("disk write failed".to_string());
            }
            let n = bytes.len() as u64;
            progress.downloaded.fetch_add(n, Ordering::Relaxed);
            flushed += n;
            {
                let mut ch = chunks.lock().unwrap();
                if let Some(c) = ch.get_mut(idx) {
                    c.got = flushed - c.start;
                }
            }
            if !throttle(progress, cfg.speed_limit_bps, pause).await {
                unclaim(chunks, idx);
                return ClaimOutcome::Paused;
            }
        }
    }
    if let Err(e) = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx) {
        unclaim(chunks, idx);
        return ClaimOutcome::Fatal(e);
    }
    // Stream ended: if the server closed early, un-claim so the
    // remainder is retried instead of looping forever.
    let remaining = {
        let ch = chunks.lock().unwrap();
        ch.get(idx)
            .map(|c| (c.end - c.start + 1).saturating_sub(c.got))
            .unwrap_or(0)
    };
    if remaining > 0 && flushed <= to {
        unclaim(chunks, idx);
    }
    ClaimOutcome::Done
}

/// Write the accumulated SSD-mode buffer once, at its starting offset, and
/// credit the bytes to progress + chunk state. Returns the offset just past
/// the last written byte. In normal mode the buffer is never used because
/// every network chunk is written through immediately.
fn flush_buffer(
    file: &Arc<File>,
    buf: &mut Vec<u8>,
    buf_start: u64,
    progress: &Arc<Progress>,
    chunks: &Arc<Mutex<Vec<ChunkState>>>,
    idx: usize,
) -> Result<u64, String> {
    if buf.is_empty() {
        return Ok(buf_start);
    }
    // Tail split (#2): never write past the chunk's current
    // `claim_to` — bytes beyond it belong to the split-off chunk,
    // whose own connection refetches them.
    let held = buf.len() as u64;
    {
        let ch = chunks.lock().unwrap();
        if let Some(c) = ch.get(idx) {
            let allowed = (c.claim_to + 1).saturating_sub(buf_start) as usize;
            if buf.len() > allowed {
                buf.truncate(allowed);
            }
        }
    }
    // SSD accounting (#16): everything that was held leaves the
    // shared buffer pool, including any split-truncated tail.
    progress.buffered.fetch_sub(held, Ordering::Relaxed);
    if buf.is_empty() {
        return Ok(buf_start);
    }
    write_at(file, buf, buf_start).map_err(|_| "disk write failed".to_string())?;
    let n = buf.len() as u64;
    progress.downloaded.fetch_add(n, Ordering::Relaxed);
    let mut ch = chunks.lock().unwrap();
    if let Some(c) = ch.get_mut(idx) {
        c.got += n;
    }
    buf.clear();
    Ok(buf_start + n)
}

/// Tail splitting (#2, v2.3) — XDM's `splitChuck` / TailRacer idea
/// with ABDM's safe-zone discipline: when no unclaimed chunk exists
/// but a worker slot is free, halve the claimed chunk with the
/// largest remaining span. The running connection keeps
/// `[start, mid)` — its `claim_to` is lowered so `run_claim` stops
/// exactly at the split point — and the remainder becomes a new
/// unclaimed chunk for the idle worker. Each side keeps at least
/// 1 MiB, so a split is always worth a fresh connection. Disabled in
/// SSD mode (the same no-churn reasoning as the lazy killer).
fn maybe_split_tail(
    chunks: &Arc<Mutex<Vec<ChunkState>>>,
    progress: &Arc<Progress>,
    cfg: &EngineConfig,
) {
    if !cfg.tail_split || cfg.ssd_mode {
        return;
    }
    const MIN_SIDE: u64 = 1024 * 1024;
    let mut ch = chunks.lock().unwrap();
    let mut best: Option<usize> = None;
    let mut best_rem = 0u64;
    for (i, c) in ch.iter().enumerate() {
        let len = c.end - c.start + 1;
        if c.claimed && c.got < len {
            let rem = len - c.got;
            if rem > best_rem {
                best_rem = rem;
                best = Some(i);
            }
        }
    }
    let Some(i) = best else { return };
    if best_rem < 2 * MIN_SIDE {
        return;
    }
    let half = best_rem / 2;
    let (mid, old_end) = {
        let c = &ch[i];
        (c.start + c.got + half, c.end)
    };
    let new_chunk = ChunkState {
        start: mid,
        end: old_end,
        got: 0,
        claimed: false,
        fails: 0,
        claim_to: old_end,
    };
    ch[i].end = mid - 1;
    ch[i].claim_to = mid - 1;
    ch.push(new_chunk);
    progress.splits.fetch_add(1, Ordering::Relaxed);
}

fn unclaim(chunks: &Arc<Mutex<Vec<ChunkState>>>, idx: usize) {
    let mut ch = chunks.lock().unwrap();
    if let Some(c) = ch.get_mut(idx) {
        c.claimed = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderMap;

    // — Item 3: filename sanitization —

    #[test]
    fn sanitize_strips_path_traversal() {
        assert_eq!(sanitize_filename("../../evil.exe"), "evil.exe");
        assert_eq!(sanitize_filename("..\\..\\evil.exe"), "evil.exe");
        assert_eq!(sanitize_filename("/etc/passwd"), "passwd");
        assert_eq!(sanitize_filename("C:\\Windows\\evil.exe"), "evil.exe");
        assert_eq!(sanitize_filename(".."), "download.bin");
        assert_eq!(sanitize_filename("."), "download.bin");
        assert_eq!(sanitize_filename(""), "download.bin");
        assert_eq!(sanitize_filename("normal file.mp4"), "normal file.mp4");
        assert_eq!(sanitize_filename("\"quoted.zip\""), "quoted.zip");
    }

    #[test]
    fn content_disposition_names_are_sanitized() {
        // Hostile header: the name must land INSIDE the download dir.
        let cd = "attachment; filename=\"../../evil.exe\"";
        assert_eq!(
            filename_from_content_disposition(cd).as_deref(),
            Some("evil.exe")
        );
        let cd = "attachment; filename=/abs/path/movie.mkv";
        assert_eq!(
            filename_from_content_disposition(cd).as_deref(),
            Some("movie.mkv")
        );
        // RFC 5987 form wins and is percent-decoded.
        let cd = "attachment; filename*=UTF-8''%D9%81%DB%8C%D9%84%D9%85.mp4";
        assert_eq!(
            filename_from_content_disposition(cd).as_deref(),
            Some("فیلم.mp4")
        );
        assert_eq!(filename_from_content_disposition("inline"), None);
    }

    // — Item 1: Content-Range parsing —

    #[test]
    fn content_range_parses_exact_span() {
        let mut h = HeaderMap::new();
        h.insert(
            reqwest::header::CONTENT_RANGE,
            "bytes 100-199/4096".parse().unwrap(),
        );
        assert_eq!(parse_content_range(&h), Some((100, 199)));
        let mut h2 = HeaderMap::new();
        h2.insert(
            reqwest::header::CONTENT_RANGE,
            "bytes 0-0/*".parse().unwrap(),
        );
        assert_eq!(parse_content_range(&h2), Some((0, 0)));
        assert_eq!(parse_content_range(&HeaderMap::new()), None);
    }

    // — Item 6: Retry-After parsing —

    #[test]
    fn retry_after_parses_seconds_and_caps() {
        let mut h = HeaderMap::new();
        h.insert(reqwest::header::RETRY_AFTER, "3".parse().unwrap());
        assert_eq!(parse_retry_after(&h), Some(Duration::from_secs(3)));
        let mut h2 = HeaderMap::new();
        h2.insert(reqwest::header::RETRY_AFTER, "99999".parse().unwrap());
        assert_eq!(parse_retry_after(&h2), Some(RETRY_AFTER_CAP));
        // HTTP-date form is deliberately not parsed.
        let mut h3 = HeaderMap::new();
        h3.insert(
            reqwest::header::RETRY_AFTER,
            "Wed, 21 Oct 2015 07:28:00 GMT".parse().unwrap(),
        );
        assert_eq!(parse_retry_after(&h3), None);
    }

    // — Windows ProxyServer parsing (the v2.4.1 system-proxy fix) —
    #[test]
    fn proxy_server_bare_host_port() {
        assert_eq!(
            parse_proxy_server("127.0.0.1:10809").as_deref(),
            Some("http://127.0.0.1:10809")
        );
        assert_eq!(parse_proxy_server("").as_deref(), None);
        assert_eq!(parse_proxy_server("   ").as_deref(), None);
    }

    #[test]
    fn proxy_server_per_protocol_list() {
        // The shape v2rayN/Clash write when protocols differ.
        assert_eq!(
            parse_proxy_server("http=127.0.0.1:10808;https=127.0.0.1:10809;socks=127.0.0.1:10810")
                .as_deref(),
            Some("http://127.0.0.1:10809")
        );
        // Socks-only falls back to socks5h (DNS resolved by the
        // proxy — v2.4.3).
        assert_eq!(
            parse_proxy_server("socks=127.0.0.1:10810").as_deref(),
            Some("socks5h://127.0.0.1:10810")
        );
        // An entry that already has a scheme passes through.
        assert_eq!(
            parse_proxy_server("https=http://127.0.0.1:9000").as_deref(),
            Some("http://127.0.0.1:9000")
        );
    }

    // — Item 7: proxy resolution mirrors the client builder —

    #[test]
    fn resolved_proxy_mirrors_engine_modes() {
        let e = Engine::new().expect("engine");
        e.apply_proxy("http", "127.0.0.1:8080", "");
        assert_eq!(
            e.resolved_proxy_url().as_deref(),
            Some("http://127.0.0.1:8080")
        );
        e.apply_proxy("socks5", "socks5://127.0.0.1:1080", "");
        assert_eq!(
            e.resolved_proxy_url().as_deref(),
            Some("socks5h://127.0.0.1:1080")
        );
        e.apply_proxy("http", "", "");
        assert_eq!(e.resolved_proxy_url(), None);
        e.apply_proxy("none", "127.0.0.1:8080", "");
        assert_eq!(e.resolved_proxy_url(), None);
    }

    // — v2.4.3: SOCKS DNS + NoProxy translation + CD case —

    #[test]
    fn manual_proxy_url_upgrades_socks_to_socks5h() {
        assert_eq!(
            manual_proxy_url("socks5", "127.0.0.1:1080"),
            "socks5h://127.0.0.1:1080"
        );
        assert_eq!(
            manual_proxy_url("socks5", "socks5://127.0.0.1:1080"),
            "socks5h://127.0.0.1:1080"
        );
        assert_eq!(
            manual_proxy_url("socks5", "socks5h://127.0.0.1:1080"),
            "socks5h://127.0.0.1:1080"
        );
        assert_eq!(
            manual_proxy_url("http", "127.0.0.1:8080"),
            "http://127.0.0.1:8080"
        );
    }

    #[test]
    fn no_proxy_translation_handles_windows_patterns() {
        assert_eq!(translate_no_proxy_str("127.*"), "127.0.0.0/8");
        assert_eq!(translate_no_proxy_str("192.168.*"), "192.168.0.0/16");
        assert_eq!(translate_no_proxy_str("*.local"), ".local");
        assert_eq!(translate_no_proxy_str("<local>"), "localhost");
        assert_eq!(
            translate_no_proxy_str("localhost;127.*;<local>;*.lan"),
            "localhost,127.0.0.0/8,localhost,.lan"
        );
        assert_eq!(translate_no_proxy_str(""), "");
        assert!(translate_no_proxy("127.*").is_some());
    }

    #[test]
    fn classify_probe_error_kinds() {
        assert!(classify_probe_error("error sending request: tls handshake eof certificate verify failed").contains("TLS"));
        assert!(classify_probe_error("connect tunnel failed: proxy CONNECT 502").contains("پراکسی"));
        assert!(classify_probe_error("operation timed out after 15s").contains("Timeout"));
        assert!(classify_probe_error("dns error: failed to lookup address information").contains("DNS"));
        assert!(classify_probe_error("probe request returned 404 Not Found").contains("404"));
        assert!(classify_probe_error(FORBIDDEN_MESSAGE).contains("403"));
    }

    fn meta(total: Option<u64>, etag: Option<&str>, lm: Option<&str>) -> SidecarMeta {
        SidecarMeta {
            url: "https://old.example/f.bin".into(),
            total,
            etag: etag.map(|s| s.to_string()),
            last_modified: lm.map(|s| s.to_string()),
            single: false,
        }
    }

    fn probe_info(size: Option<u64>, ranges: bool, etag: Option<&str>, lm: Option<&str>) -> ProbeInfo {
        ProbeInfo {
            size,
            ranges,
            name: "f.bin".into(),
            etag: etag.map(|s| s.to_string()),
            last_modified: lm.map(|s| s.to_string()),
            status: 206,
        }
    }

    #[test]
    fn fresh_link_matching_pair_accepted() {
        let m = meta(Some(100), Some("\"v1\""), Some("Mon"));
        let p = probe_info(Some(100), true, Some("\"v1\""), Some("Mon"));
        assert!(check_fresh_link(&m, &p).is_ok());
        // Validators absent on one side cannot mismatch.
        let p2 = probe_info(Some(100), true, None, None);
        assert!(check_fresh_link(&m, &p2).is_ok());
    }

    #[test]
    fn fresh_link_size_mismatch_rejected() {
        let m = meta(Some(100), None, None);
        let p = probe_info(Some(101), true, None, None);
        let err = check_fresh_link(&m, &p).unwrap_err();
        assert!(err.contains("یکی نیست"), "{}", err);
        // Unknown size on either side also refuses.
        assert!(check_fresh_link(&m, &probe_info(None, true, None, None)).is_err());
        assert!(check_fresh_link(&meta(None, None, None), &p).is_err());
    }

    #[test]
    fn fresh_link_etag_mismatch_rejected() {
        let m = meta(Some(100), Some("\"v1\""), None);
        let p = probe_info(Some(100), true, Some("\"v2\""), None);
        assert!(check_fresh_link(&m, &p).unwrap_err().contains("ETag"));
        // Last-Modified mismatch refuses too.
        let m2 = meta(Some(100), None, Some("Mon"));
        let p2 = probe_info(Some(100), true, None, Some("Tue"));
        assert!(check_fresh_link(&m2, &p2).is_err());
    }

    #[test]
    fn fresh_link_no_range_rejected() {
        let m = meta(Some(100), Some("\"v1\""), None);
        let p = probe_info(Some(100), false, Some("\"v1\""), None);
        assert!(check_fresh_link(&m, &p).unwrap_err().contains("Range"));
    }

    #[test]
    fn content_disposition_param_names_are_case_insensitive() {
        let cd = "attachment; FileName=\"Movie.MKV\"";
        assert_eq!(
            filename_from_content_disposition(cd).as_deref(),
            Some("Movie.MKV")
        );
        let cd = "attachment; FILENAME*=UTF-8''Report%20Final.pdf";
        assert_eq!(
            filename_from_content_disposition(cd).as_deref(),
            Some("Report Final.pdf")
        );
    }

    // — v2.4.3: local-server regression tests —
    //
    // A tiny one-request-per-connection HTTP server on a thread.
    // The handler sees the raw request head and returns
    // (status, extra headers, body). `Connection: close` is always
    // sent, so every engine request is a fresh connection the
    // accept loop can serve sequentially.

    fn serve<F>(handler: F) -> (u16, std::thread::JoinHandle<()>)
    where
        F: Fn(&str) -> (u16, Vec<(String, String)>, Vec<u8>) + Send + Sync + 'static,
    {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handler = std::sync::Arc::new(handler);
        let th = std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut s) = stream else { break };
                let h = handler.clone();
                std::thread::spawn(move || {
                    let mut buf: Vec<u8> = Vec::new();
                    let mut tmp = [0u8; 4096];
                    loop {
                        match s.read(&mut tmp) {
                            Ok(0) => return,
                            Ok(n) => {
                                buf.extend_from_slice(&tmp[..n]);
                                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                    break;
                                }
                            }
                            Err(_) => return,
                        }
                    }
                    let head = String::from_utf8_lossy(&buf).into_owned();
                    let (status, headers, body) = h(&head);
                    let reason = match status {
                        200 => "OK",
                        206 => "Partial Content",
                        404 => "Not Found",
                        416 => "Range Not Satisfiable",
                        _ => "X",
                    };
                    let mut out = format!(
                        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        status,
                        reason,
                        body.len()
                    );
                    for (k, v) in headers {
                        out.push_str(&format!("{}: {}\r\n", k, v));
                    }
                    out.push_str("\r\n");
                    let _ = s.write_all(out.as_bytes());
                    let _ = s.write_all(&body);
                });
            }
        });
        (port, th)
    }

    fn range_of(head: &str) -> Option<String> {
        head.lines()
            .find(|l| l.to_ascii_lowercase().starts_with("range:"))
            .map(|l| l.split(':').nth(1).unwrap_or("").trim().to_string())
    }

    #[tokio::test]
    async fn probe_retries_without_range_when_range_is_rejected() {
        // Audit A5: a server that 416s the bytes=0-0 probe but serves
        // a plain GET must not block the download at probe time.
        let (port, _th) = serve(|head| {
            if range_of(head).is_some() {
                (416, vec![], b"no ranges here".to_vec())
            } else {
                (200, vec![], b"hello".to_vec())
            }
        });
        let e = Engine::new().expect("engine");
        e.apply_proxy("none", "", "");
        let url = format!("http://127.0.0.1:{}/file.bin", port);
        let (size, ranges, _name) = e.probe(&url).await.expect("probe must succeed");
        assert_eq!(size, Some(5));
        assert!(!ranges);
    }

    #[tokio::test]
    async fn probe_rejects_http_error_status() {
        // v2.4.3: an error page is not a file — the probe must fail
        // instead of reporting the error page's length as the size.
        let (port, _th) = serve(|_head| (404, vec![], b"not found page".to_vec()));
        let e = Engine::new().expect("engine");
        e.apply_proxy("none", "", "");
        let url = format!("http://127.0.0.1:{}/missing.bin", port);
        let err = e.probe_full(&url).await.expect_err("probe must fail");
        assert!(format!("{}", err).contains("404"), "err: {}", err);
    }

    #[tokio::test]
    async fn completed_download_does_not_resurrect_its_sidecar() {
        // Audit item 1 (severe): the periodic state-save loop used to
        // break only on pause, so within 2 s of completion it rewrote
        // the .rdm.json the completion path had just deleted.
        let body: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let body2 = body.clone();
        let (port, _th) = serve(move |head| {
            let total = body2.len();
            if let Some(r) = range_of(head) {
                let span = r.trim_start_matches("bytes=");
                let mut it = span.split('-');
                let start: usize = it.next().unwrap_or("0").parse().unwrap_or(0);
                let end: usize = it
                    .next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(total - 1);
                let slice = body2[start..=end.min(total - 1)].to_vec();
                (
                    206,
                    vec![(
                        "Content-Range".to_string(),
                        format!("bytes {}-{}/{}", start, end, total),
                    )],
                    slice,
                )
            } else {
                (200, vec![], body2.clone())
            }
        });
        let dir = std::env::temp_dir().join(format!("rdm-eng-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let e = Engine::new().expect("engine");
        e.apply_proxy("none", "", "");
        let url = format!("http://127.0.0.1:{}/file.bin", port);
        let progress = Progress::new();
        let out = e
            .download(&url, &dir, Arc::new(AtomicBool::new(false)), progress)
            .await
            .expect("download must succeed");
        assert_eq!(std::fs::read(&out).unwrap(), body);
        let sp = state_path(&out);
        assert!(!sp.exists(), "sidecar must be gone at completion");
        tokio::time::sleep(Duration::from_millis(2600)).await;
        assert!(
            !sp.exists(),
            "sidecar was resurrected by the state-save loop after Done"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn single_stream_resume_truncates_unrecorded_tail() {
        // Critical audit #2: the single-stream sidecar is flushed
        // every 1 MiB, so the file can hold MORE bytes than the
        // sidecar records. Resuming with append(true) spliced the
        // Range stream onto the physical end — duplicating bytes.
        // The fix truncates the file to the recorded offset first.
        let body: Vec<u8> = (0..3000u32).map(|i| (i % 253) as u8).collect();
        let body2 = body.clone();
        let (port, _th) = serve(move |head| {
            let total = body2.len();
            match range_of(head).as_deref() {
                Some("bytes=0-0") | None => (200, vec![], body2.clone()),
                Some(r) => {
                    let start: usize = r
                        .trim_start_matches("bytes=")
                        .trim_end_matches('-')
                        .parse()
                        .unwrap_or(0);
                    (
                        206,
                        vec![(
                            "Content-Range".to_string(),
                            format!("bytes {}-{}/{}", start, total - 1, total),
                        )],
                        body2[start..].to_vec(),
                    )
                }
            }
        });
        let dir = std::env::temp_dir().join(format!("rdm-eng1-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let url = format!("http://127.0.0.1:{}/file.bin", port);
        // Crash state: the file already holds the FULL body (bytes
        // written but never recorded), the sidecar says 1000.
        let out = dir.join("file.bin");
        std::fs::write(&out, &body).unwrap();
        std::fs::write(
            single_state_path(&out),
            format!("{{\"url\":\"{}\",\"got\":1000}}", url),
        )
        .unwrap();
        let e = Engine::new().expect("engine");
        e.apply_proxy("none", "", "");
        let progress = Progress::new();
        let got = e
            .download(&url, &dir, Arc::new(AtomicBool::new(false)), progress)
            .await
            .expect("resume must succeed");
        assert_eq!(got, out);
        assert_eq!(
            std::fs::read(&out).unwrap(),
            body,
            "resumed file must be byte-exact, not spliced"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // — Items 2 + 4: validator comparison —

    #[test]
    fn resume_validators_require_agreement_when_both_present() {
        let a = Some("\"v1\"".to_string());
        let b = Some("\"v2\"".to_string());
        assert!(validators_match(&a, &None, &a, &None));
        assert!(!validators_match(&a, &None, &b, &None));
        // Missing on either side proves nothing.
        assert!(validators_match(&a, &None, &None, &None));
        assert!(validators_match(&None, &None, &b, &None));
    }

    #[test]
    fn mirror_must_prove_what_origin_publishes() {
        let info = |etag: Option<&str>, lm: Option<&str>| ProbeInfo {
            size: Some(10),
            ranges: true,
            name: "f".into(),
            etag: etag.map(|s| s.to_string()),
            last_modified: lm.map(|s| s.to_string()),
            status: 206,
        };
        let origin = info(Some("\"x\""), None);
        assert!(mirror_validators_ok(&origin, &info(Some("\"x\""), None)));
        assert!(!mirror_validators_ok(&origin, &info(Some("\"y\""), None)));
        // Origin publishes an ETag, mirror presents none: not admitted.
        assert!(!mirror_validators_ok(&origin, &info(None, None)));
        // Origin publishes nothing: size+ranges is all anyone can check.
        let bare = info(None, None);
        assert!(mirror_validators_ok(&bare, &info(None, None)));
    }
}
