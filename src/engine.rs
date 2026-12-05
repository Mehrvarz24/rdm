//! Segmented HTTP download engine: parallel range chunks, adaptive worker
//! count, crash-safe resume via a sidecar state file, positional writes so
//! memory stays flat (64 KiB streaming buffers only).
//!
//! Flagship additions:
//! - Lazy-connection killer: a monitor watches per-connection throughput
//!   over a sliding window; a connection that stays far below the pack's
//!   average gets aborted and its remaining range is reclaimed by a fresh
//!   connection (the claimed-flag model makes the remainder reclaimable).
//! - Multi-source/mirror downloads: workers claim chunks from any mirror
//!   whose probed size matches the primary file.
//! - SSD-protection mode (`EngineConfig::ssd_mode`): large sequential
//!   buffered writes (>= 4 MiB per flush) and no killer churn.

use anyhow::{anyhow, Context, Result};
use futures_util::StreamExt;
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
    pub client: reqwest::Client,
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

impl Engine {
    pub fn new() -> Result<Self> {
        let mut builder = reqwest::Client::builder()
            .user_agent("RDM/0.1 (+segmented downloader)")
            .pool_max_idle_per_host(32);
        // Honour proxy from environment (HTTPS_PROXY etc.), like browsers do.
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
        let client = builder.build()?;
        Ok(Self { client })
    }

    /// Probe the URL: returns (total_size, range_supported, suggested_filename)
    pub async fn probe(&self, url: &str) -> Result<(Option<u64>, bool, String)> {
        let resp = self
            .client
            .get(url)
            .header(reqwest::header::RANGE, "bytes=0-0")
            .send()
            .await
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
        let out = dir.join(&name);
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
        let chunk_size = if cfg.ssd_mode {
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
        let target_workers = Arc::new(AtomicUsize::new(8));
        let max_workers = 24usize;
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

        // Adaptive controller: grow workers while it helps.
        {
            let target = target_workers.clone();
            let prog = progress.clone();
            let pause_c = pause.clone();
            tokio::spawn(async move {
                let mut last_speed = 0.0f64;
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                    if pause_c.load(Ordering::Relaxed) {
                        break;
                    }
                    let cur = prog.speed_bps();
                    let w = target.load(Ordering::Relaxed);
                    if cur >= last_speed * 0.9 && w < max_workers {
                        target.store(w + 4, Ordering::Relaxed);
                    }
                    last_speed = cur;
                }
            });
        }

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

        // Worker pool supervisor.
        let active = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        loop {
            let want = target_workers.load(Ordering::Relaxed);
            let have = active.load(Ordering::Relaxed);
            if have < want && !pause.load(Ordering::Relaxed) {
                for _ in have..want {
                    active.fetch_add(1, Ordering::Relaxed);
                    progress.workers.store(active.load(Ordering::Relaxed), Ordering::Relaxed);
                    let (c, f, ch, pg, pf, ac) = (
                        self.client.clone(),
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
        let mut resp = self.client.get(url).send().await?;
        let mut file = File::create(out)?;
        let mut got = 0u64;
        while let Some(chunk) = resp.chunk().await? {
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
            ctx.cfg.ssd_mode,
        )
        .await;

        ctx.conns.lock().unwrap().remove(&conn_id);
        match outcome {
            ClaimOutcome::Done | ClaimOutcome::Killed => {
                // Killed: remainder already un-claimed; loop so this (or a
                // respawned) worker reclaims it with a fresh connection.
                continue;
            }
            ClaimOutcome::Paused => return,
            ClaimOutcome::Fatal(e) => {
                *progress.error.lock().unwrap() = Some(e);
                return;
            }
        }
    }
}

enum ClaimOutcome {
    Done,
    Killed,
    Paused,
    Fatal(String),
}

/// Fetch one claimed byte range [from, to] and write it positionally.
/// Updates the chunk's `got` only for bytes actually flushed to disk, so a
/// killed/paused claim leaves an accurate, reclaimable remainder.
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
    ssd_mode: bool,
) -> ClaimOutcome {
    let resp = client
        .get(url)
        .header(reqwest::header::RANGE, format!("bytes={}-{}", from, to))
        .send()
        .await;
    let mut resp = match resp {
        Ok(r) if r.status() == reqwest::StatusCode::PARTIAL_CONTENT => r,
        Ok(r) => {
            unclaim(chunks, idx);
            return ClaimOutcome::Fatal(format!("range request returned {}", r.status()));
        }
        Err(e) => {
            unclaim(chunks, idx);
            return ClaimOutcome::Fatal(format!("request failed: {}", e));
        }
    };

    let mut flushed = from; // next byte offset not yet on disk
    let mut buf: Vec<u8> = Vec::new(); // SSD-mode write buffer
    let mut buf_start = from;
    let mut stream_err: Option<String> = None;

    while let Some(item) = resp.chunk().await.transpose() {
        match item {
            Ok(bytes) => {
                conn.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                if pause.load(Ordering::Relaxed) {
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
                if ssd_mode {
                    if buf.is_empty() {
                        buf_start = flushed;
                    }
                    buf.extend_from_slice(&bytes);
                    if buf.len() >= SSD_FLUSH_BYTES {
                        match flush_buffer(file, &mut buf, buf_start, progress, chunks, idx) {
                            Ok(f) => {
                                flushed = f;
                                buf_start = flushed;
                            }
                            Err(e) => {
                                stream_err = Some(e);
                                break;
                            }
                        }
                    }
                } else {
                    // Write straight through at the running offset.
                    if write_at(file, &bytes, flushed).is_err() {
                        stream_err = Some("disk write failed".to_string());
                        break;
                    }
                    let n = bytes.len() as u64;
                    progress.downloaded.fetch_add(n, Ordering::Relaxed);
                    flushed += n;
                    let mut ch = chunks.lock().unwrap();
                    if let Some(c) = ch.get_mut(idx) {
                        c.got = flushed - c.start;
                    }
                }
            }
            Err(e) => {
                stream_err = Some(format!("stream error: {}", e));
                break;
            }
        }
    }
    if stream_err.is_none() {
        if let Err(e) = flush_buffer(file, &mut buf, buf_start, progress, chunks, idx) {
            stream_err = Some(e);
        }
    }
    if let Some(e) = stream_err {
        unclaim(chunks, idx);
        return ClaimOutcome::Fatal(e);
    }
    // Claim fully written (or stream ended): if the server closed early,
    // un-claim so the remainder is retried instead of looping forever.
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
