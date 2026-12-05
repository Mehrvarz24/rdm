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
//! - SSD-protection mode (`EngineConfig::ssd_mode`): large sequential
//!   buffered writes (>= 4 MiB per flush) and no killer churn.

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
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
}

/// Tunables for a download run.
#[derive(Clone, Copy, Debug)]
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
    /// SSD mode: flush threshold for the in-memory write buffer.
    pub ssd_flush_bytes: usize,
    /// If the target file already exists (finished earlier, no resume
    /// sidecar), download to "name (1).ext" instead of overwriting.
    pub auto_rename: bool,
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
            max_workers: 24,
            chunk_bytes: 0,
            speed_limit_bps: 0,
            ssd_flush_bytes: SSD_FLUSH_BYTES,
            auto_rename: false,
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
}

#[derive(Serialize, Deserialize)]
struct ResumeState {
    url: String,
    total: u64,
    chunks: Vec<ChunkState>,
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
            0.0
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
}

pub struct Engine {
    /// The live HTTP client, behind a lock so the proxy configuration
    /// can be swapped at runtime (Settings → apply on save, no
    /// restart). Read it through [`Engine::client`].
    client: std::sync::RwLock<reqwest::Client>,
    proxy: Mutex<(String, String, String)>,
}

pub fn filename_from_url(url: &str) -> String {
    let tail = url
        .split(['?', '#'])
        .next()
        .unwrap_or(url)
        .rsplit('/')
        .next()
        .unwrap_or("download.bin");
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
    if name.trim().is_empty() || name == "." {
        "download.bin".to_string()
    } else {
        name.trim().to_string()
    }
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

impl Engine {
    pub fn new() -> Result<Self> {
        // Default proxy behaviour: "system" (environment variables).
        let client = Self::build_client("system", "", "")?;
        Ok(Self {
            client: std::sync::RwLock::new(client),
            proxy: Mutex::new(("system".to_string(), String::new(), String::new())),
        })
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
            Ok(c) => {
                *self.client.write().unwrap() = c;
                *self.proxy.lock().unwrap() =
                    (mode.to_string(), addr.to_string(), bypass.to_string());
            }
            Err(e) => {
                crate::diag::log(&format!("apply_proxy failed: {}", e));
            }
        }
    }

    fn build_client(mode: &str, addr: &str, bypass: &str) -> Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder()
            .user_agent("RDM/0.1 (+segmented downloader)")
            .pool_max_idle_per_host(32)
            .connect_timeout(Duration::from_secs(15))
            // Backstop only: the engine's own slice-based stall watchdog
            // (default 10 s) is the primary defence; this just guarantees
            // no single read can hang a worker forever.
            .read_timeout(Duration::from_secs(60))
            // Deterministic proxy handling: reqwest's built-in env
            // detection is disabled and proxies are configured
            // explicitly per mode below.
            .no_proxy();
        let no_proxy = if bypass.trim().is_empty() {
            None
        } else {
            reqwest::NoProxy::from_string(bypass)
        };
        match mode {
            "none" => {}
            "http" | "socks5" => {
                let addr = addr.trim();
                if !addr.is_empty() {
                    let url = if addr.contains("://") {
                        addr.to_string()
                    } else {
                        format!("{}://{}", mode, addr)
                    };
                    let mut p = reqwest::Proxy::all(&url)
                        .with_context(|| format!("invalid proxy address: {}", addr))?;
                    if let Some(np) = no_proxy {
                        p = p.no_proxy(Some(np));
                    }
                    builder = builder.proxy(p);
                }
            }
            _ => {
                // "system" (and any unknown value): proxy from the
                // environment (HTTPS_PROXY etc.), like browsers do.
                for var in ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"] {
                    if let Ok(p) = std::env::var(var) {
                        if !p.is_empty() {
                            if let Ok(proxy) = reqwest::Proxy::all(&p) {
                                builder = builder.proxy(proxy);
                            }
                            break;
                        }
                    }
                }
            }
        }
        Ok(builder.build()?)
    }

    /// Probe the URL: returns (total_size, range_supported, suggested_filename)
    pub async fn probe(&self, url: &str) -> Result<(Option<u64>, bool, String)> {
        let resp = tokio::time::timeout(
            Duration::from_secs(30),
            self.client()
                .get(url)
                .header(reqwest::header::RANGE, "bytes=0-0")
                .send(),
        )
        .await
        .context("probe timed out")?
        .context("probe request failed")?;
        let mut name = filename_from_url(url);
        if let Some(cd) = resp.headers().get(reqwest::header::CONTENT_DISPOSITION) {
            if let Ok(s) = cd.to_str() {
                if let Some(pos) = s.find("filename=") {
                    let f = s[pos + 9..].trim().trim_matches('"').trim_matches('\'');
                    if !f.is_empty() {
                        name = f.to_string();
                    }
                }
            }
        }
        if resp.status() == reqwest::StatusCode::PARTIAL_CONTENT {
            let total = resp
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.rsplit('/').next())
                .and_then(|n| n.parse::<u64>().ok());
            return Ok((total, true, name));
        }
        let total = resp.content_length();
        Ok((total, false, name))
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
        let (total_opt, ranges, name) = self.probe(url).await?;
        let mut out = dir.join(&name);
        // Auto-rename: a finished file with the same name (and no
        // resume sidecar — a sidecar means "resume me", same path)
        // is kept; the new download goes to "name (1).ext" etc.
        if cfg.auto_rename && out.exists() && !has_resume_sidecar(&out) {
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
                // A candidate with a live sidecar is a resumable
                // earlier attempt of this same download — take it.
                if !cand.exists() || has_resume_sidecar(&cand) {
                    out = cand;
                    break;
                }
            }
        }
        let total = total_opt.unwrap_or(0);
        progress.total.store(total, Ordering::Relaxed);

        if !ranges || total == 0 {
            // Fallback: single stream (server cannot do ranges).
            self.download_single(url, &out, progress.clone(), pause.clone())
                .await?;
            return Ok(out);
        }

        // Validate mirrors: same size + range support, else skip.
        let mut sources: Vec<String> = vec![url.to_string()];
        for m in &urls[1..] {
            if m == url {
                continue;
            }
            if let Ok((Some(sz), true, _)) = self.probe(m).await {
                if sz == total {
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
                    resumed = st.chunks.iter().map(|c| c.got).sum();
                    chunks = st.chunks;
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
        file.set_len(total)?;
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
            let pause_f = pause.clone();
            let prog_f = progress.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    if pause_f.load(Ordering::Relaxed) {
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
                    };
                    if let Ok(text) = serde_json::to_string(&st) {
                        let _ = std::fs::write(&sp_f, text);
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
            let want = target_workers.load(Ordering::Relaxed);
            let have = active.load(Ordering::Relaxed);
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
                        cfg,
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
                // Persist and exit as Paused.
                let snapshot = chunks.lock().unwrap().clone();
                let st = ResumeState {
                    url: url.to_string(),
                    total,
                    chunks: snapshot,
                };
                if let Ok(text) = serde_json::to_string(&st) {
                    let _ = std::fs::write(&sp, text);
                }
                *progress.status.lock().unwrap() = Status::Paused;
                return Ok(out);
            }
            if let Some(e) = progress.error.lock().unwrap().clone() {
                *progress.status.lock().unwrap() = Status::Error;
                return Err(anyhow!(e));
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }

        for h in handles {
            let _ = h.await;
        }
        let _ = std::fs::remove_file(&sp);
        *progress.status.lock().unwrap() = Status::Done;
        Ok(out)
    }

    async fn download_single(
        &self,
        url: &str,
        out: &Path,
        progress: Arc<Progress>,
        pause: Arc<AtomicBool>,
    ) -> Result<()> {
        let mut resp = self.client().get(url).send().await?;
        let mut file = File::create(out)?;
        let mut got = 0u64;
        let stall = EngineConfig::default().stall_timeout;
        let mut last_progress = Instant::now();
        loop {
            // Sliced reads: pause lands promptly and a silent server
            // surfaces as an error instead of an eternal hang (a
            // single-stream download cannot resume, so there is no
            // retry here — but it must not freeze).
            let item = match tokio::time::timeout(IO_SLICE, resp.chunk()).await {
                Ok(v) => v,
                Err(_) => {
                    if pause.load(Ordering::Relaxed) {
                        *progress.status.lock().unwrap() = Status::Paused;
                        return Ok(());
                    }
                    if last_progress.elapsed() > stall {
                        anyhow::bail!(
                            "connection stalled (no bytes for {}s)",
                            stall.as_secs()
                        );
                    }
                    continue;
                }
            };
            let chunk = match item? {
                Some(c) => c,
                None => break,
            };
            last_progress = Instant::now();
            if pause.load(Ordering::Relaxed) {
                *progress.status.lock().unwrap() = Status::Paused;
                return Ok(());
            }
            file.write_all(&chunk)?;
            got += chunk.len() as u64;
            progress.downloaded.store(got, Ordering::Relaxed);
        }
        *progress.status.lock().unwrap() = Status::Done;
        Ok(())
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
            ctx.cfg,
        )
        .await;

        ctx.conns.lock().unwrap().remove(&conn_id);
        let got_now = {
            let ch = chunks.lock().unwrap();
            ch.get(idx).map(|c| c.got).unwrap_or(0)
        };
        let progressed = got_now > got_before;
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
                if !sleep_unless_paused(&pause, backoff_for(fails)).await {
                    return;
                }
            }
            ClaimOutcome::Fatal(e) => {
                *progress.error.lock().unwrap() = Some(e);
                return;
            }
        }
    }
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
    /// Non-retryable failure (404/410/416, disk errors): surface now.
    Fatal(String),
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
    let send_fut = client
        .get(url)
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
                if pause.load(Ordering::Relaxed) {
                    unclaim(chunks, idx);
                    return ClaimOutcome::Paused;
                }
                if conn.abort.load(Ordering::Relaxed) {
                    unclaim(chunks, idx);
                    return ClaimOutcome::Killed;
                }
                if wait_start.elapsed() > cfg.stall_timeout.max(Duration::from_secs(5)) {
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
        reqwest::StatusCode::PARTIAL_CONTENT => {}
        s if s == reqwest::StatusCode::NOT_FOUND
            || s == reqwest::StatusCode::GONE
            || s == reqwest::StatusCode::RANGE_NOT_SATISFIABLE =>
        {
            unclaim(chunks, idx);
            return ClaimOutcome::Fatal(format!("range request returned {}", s));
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
                if pause.load(Ordering::Relaxed) {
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
        let bytes = match item {
            Ok(Some(b)) => b,
            Ok(None) => break, // stream ended
            Err(e) => {
                let _ = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx);
                unclaim(chunks, idx);
                return ClaimOutcome::Retry(format!("stream error: {}", e));
            }
        };
        last_progress = Instant::now();
        conn.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        if pause.load(Ordering::Relaxed) {
            // Bytes already arrived are still valid sequential data —
            // flush them before honouring the pause.
            if cfg.ssd_mode {
                if buf.is_empty() {
                    buf_start = flushed;
                }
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
            if buf.is_empty() {
                buf_start = flushed;
            }
            buf.extend_from_slice(&bytes);
            if buf.len() >= cfg.ssd_flush_bytes.max(1) {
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

fn unclaim(chunks: &Arc<Mutex<Vec<ChunkState>>>, idx: usize) {
    let mut ch = chunks.lock().unwrap();
    if let Some(c) = ch.get_mut(idx) {
        c.claimed = false;
    }
}
