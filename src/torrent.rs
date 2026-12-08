//! Torrent downloads via librqbit (pure Rust). Magnet links and .torrent files.
//!
//! v2.1: the task Manager owns the torrent lifecycle through `TorrentJob` —
//! pause/resume/delete act on the live librqbit handle instead of only
//! flipping a flag the torrent never saw, and real stats (speed, peers,
//! piece map) are polled into `TorrentProgress` for the UI.

use anyhow::{anyhow, Result};
use librqbit::limits::LimitsConfig;
use librqbit::{AddTorrent, ManagedTorrent, Session, SessionOptions};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Default)]
pub struct TorrentProgress {
    pub total: Mutex<u64>,
    pub downloaded: Mutex<u64>,
    pub name: Mutex<String>,
    pub peers: Mutex<usize>,
    pub speed_bps: Mutex<f64>,
    pub segments: Mutex<Vec<f32>>,
    pub paused: Mutex<bool>,
    pub finished: Mutex<bool>,
    pub error: Mutex<Option<String>>,
}

/// Tunables for a torrent session, fed from Settings via the Manager.
#[derive(Clone, Copy)]
pub struct TorrentOpts {
    pub upload_bps: u64,
    /// Download cap in bytes/sec (0 = unlimited). v2.4.3: this field
    /// did not exist and the session was always built with
    /// `download_bps: None`, so the Settings speed cap silently
    /// never applied to torrents.
    pub download_bps: u64,
    pub port: u16,
    pub dht: bool,
}

impl Default for TorrentOpts {
    fn default() -> Self {
        Self {
            upload_bps: 0,
            download_bps: 0,
            port: 6881,
            dht: true,
        }
    }
}

/// A live torrent under Manager ownership.
pub struct TorrentJob {
    session: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    progress: Arc<TorrentProgress>,
    dir: PathBuf,
    last_sample: Mutex<(Instant, u64)>,
}

impl TorrentJob {
    pub async fn start(
        src: &str,
        dir: &Path,
        opts: TorrentOpts,
        progress: Arc<TorrentProgress>,
        client: reqwest::Client,
    ) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let mut sopts = SessionOptions::default();
        sopts.disable_dht = !opts.dht;
        // Fastresume (v2.4.3): librqbit keeps resume data next to
        // the output so a restarted session re-checks pieces fast
        // instead of re-hashing/re-downloading from zero.
        sopts.fastresume = true;
        if opts.port > 0 {
            let end = opts.port.saturating_add(10).max(opts.port.saturating_add(1));
            sopts.listen_port_range = Some(opts.port..end);
        }
        // Rate limits (v2.4.3): apply BOTH caps — the download cap
        // used to be hard-wired to None here.
        let nz = |v: u64| -> Option<NonZeroU32> {
            if v > 0 {
                NonZeroU32::new(v.min(u32::MAX as u64) as u32)
            } else {
                None
            }
        };
        if opts.upload_bps > 0 || opts.download_bps > 0 {
            sopts.ratelimits = LimitsConfig {
                upload_bps: nz(opts.upload_bps),
                download_bps: nz(opts.download_bps),
            };
        }
        let session = Session::new_with_opts(dir.to_path_buf(), sopts)
            .await
            .map_err(|e| anyhow!("torrent session failed: {}", e))?;
        let lower = src.trim_start().to_ascii_lowercase();
        let add = if lower.starts_with("magnet:") {
            AddTorrent::from_url(src)
        } else if lower.starts_with("http://") || lower.starts_with("https://") {
            // v2.4.3 (critical audit #6): an http(s) .torrent URL was
            // sent to fs::read and always failed. Fetch the .torrent
            // bytes through the engine's (proxy-aware) client.
            let resp = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                client.get(src).send(),
            )
            .await
            .map_err(|_| anyhow!("timed out fetching .torrent file"))?
            .map_err(|e| anyhow!("fetching .torrent file failed: {}", e))?;
            if !resp.status().is_success() {
                return Err(anyhow!(
                    "fetching .torrent file returned {}",
                    resp.status()
                ));
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| anyhow!("reading .torrent file failed: {}", e))?;
            AddTorrent::from_bytes(bytes.to_vec())
        } else {
            AddTorrent::from_bytes(std::fs::read(src)?)
        };
        let resp = session
            .add_torrent(add, None)
            .await
            .map_err(|e| anyhow!("add torrent failed: {}", e))?;
        let handle = resp
            .into_handle()
            .ok_or_else(|| anyhow!("torrent handle missing (already added?)"))?;
        if let Some(name) = handle.name() {
            *progress.name.lock().unwrap() = name;
        }
        Ok(Self {
            session,
            handle,
            progress,
            dir: dir.to_path_buf(),
            last_sample: Mutex::new((Instant::now(), 0)),
        })
    }

    /// Refresh TorrentProgress from the live handle stats.
    pub fn poll(&self) {
        let stats = self.handle.stats();
        let p = &self.progress;
        if let Some(e) = &stats.error {
            *p.error.lock().unwrap() = Some(e.clone());
        }
        *p.total.lock().unwrap() = stats.total_bytes;
        *p.downloaded.lock().unwrap() = stats.progress_bytes;
        *p.paused.lock().unwrap() = self.handle.is_paused();
        if stats.finished {
            *p.finished.lock().unwrap() = true;
        }
        if let Some(name) = self.handle.name() {
            let mut n = p.name.lock().unwrap();
            if n.is_empty() {
                *n = name;
            }
        }
        let mut speed = None;
        if let Some(live) = &stats.live {
            *p.peers.lock().unwrap() = live.snapshot.peer_stats.live;
            speed = Some(live.download_speed.mbps * 1024.0 * 1024.0);
            let checked = live.snapshot.downloaded_and_checked_pieces;
            if let Some(total_pieces) = self.total_pieces() {
                if total_pieces > 0 {
                    *p.segments.lock().unwrap() = piece_segments(total_pieces, checked);
                }
            }
        }
        let sp = match speed {
            Some(s) if s > 0.0 => s,
            _ => self.delta_speed(stats.progress_bytes),
        };
        *p.speed_bps.lock().unwrap() = sp;
    }

    fn delta_speed(&self, downloaded: u64) -> f64 {
        let mut s = self.last_sample.lock().unwrap();
        let dt = s.0.elapsed().as_secs_f64();
        if dt < 0.5 {
            return *self.progress.speed_bps.lock().unwrap();
        }
        let v = (downloaded.saturating_sub(s.1)) as f64 / dt;
        *s = (Instant::now(), downloaded);
        v
    }

    fn total_pieces(&self) -> Option<u64> {
        self.handle
            .with_metadata(|m| m.lengths.iter_piece_infos().count() as u64)
            .ok()
    }

    pub async fn pause(&self) {
        if let Err(e) = self.session.pause(&self.handle).await {
            crate::diag::log(&format!("torrent pause failed: {}", e));
        }
    }

    pub async fn resume(&self) {
        if let Err(e) = self.session.unpause(&self.handle).await {
            crate::diag::log(&format!("torrent resume failed: {}", e));
        }
    }

    /// Stop the torrent session entirely. Files on disk are left in place.
    pub async fn stop(&self) {
        if let Err(e) = self.session.delete(self.handle.id().into(), false).await {
            crate::diag::log(&format!("torrent stop failed: {}", e));
        }
    }

    pub fn is_finished(&self) -> bool {
        *self.progress.finished.lock().unwrap()
    }

    pub fn error(&self) -> Option<String> {
        self.progress.error.lock().unwrap().clone()
    }

    pub fn output_path(&self) -> PathBuf {
        self.dir.join(self.handle.name().unwrap_or_else(|| "torrent".to_string()))
    }
}

/// Bucket the checked-piece count into at most 256 segment fractions.
/// Note: BitTorrent pieces complete out of order; this is a prefix-fill
/// approximation of the piece map (exact per-piece bitfield access is not
/// exposed by librqbit's public stats API).
fn piece_segments(total_pieces: u64, checked: u64) -> Vec<f32> {
    let n = total_pieces.min(256) as usize;
    if n == 0 {
        return Vec::new();
    }
    let per = total_pieces as f64 / n as f64;
    (0..n)
        .map(|i| {
            let start = (i as f64 * per) as u64;
            let end = (((i + 1) as f64 * per) as u64).min(total_pieces);
            if end <= start {
                return 0.0;
            }
            let have = checked.saturating_sub(start).min(end - start);
            have as f32 / (end - start) as f32
        })
        .collect()
}

/// Blocking helper kept for the CLI: run a torrent to completion.
pub async fn download(
    magnet_or_file: &str,
    dir: &Path,
    pause: Arc<AtomicBool>,
    progress: Arc<TorrentProgress>,
) -> Result<PathBuf> {
    let client = crate::engine::Engine::new()
        .map(|e| e.client())
        .unwrap_or_else(|_| reqwest::Client::new());
    let job = TorrentJob::start(
        magnet_or_file,
        dir,
        TorrentOpts::default(),
        progress,
        client,
    )
    .await?;
    loop {
        if pause.load(Ordering::Relaxed) {
            job.pause().await;
            return Err(anyhow!("paused"));
        }
        job.poll();
        if let Some(e) = job.error() {
            return Err(anyhow!(e));
        }
        if job.is_finished() {
            return Ok(job.output_path());
        }
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    }
}
