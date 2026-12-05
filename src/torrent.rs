//! Torrent downloads via librqbit (pure Rust). Magnet links and .torrent files.

use anyhow::{anyhow, Result};
use librqbit::{AddTorrent, Session};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub struct TorrentProgress {
    pub total: Mutex<u64>,
    pub downloaded: Mutex<u64>,
    pub name: Mutex<String>,
    pub peers: Mutex<usize>,
    pub finished: Mutex<bool>,
    pub error: Mutex<Option<String>>,
}

pub async fn download(
    magnet_or_file: &str,
    dir: &Path,
    pause: Arc<AtomicBool>,
    progress: Arc<TorrentProgress>,
) -> Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    let session = Session::new(dir.to_path_buf())
        .await
        .map_err(|e| anyhow!("torrent session failed: {}", e))?;
    let add = if magnet_or_file.starts_with("magnet:") {
        AddTorrent::from_url(magnet_or_file)
    } else {
        let bytes = std::fs::read(magnet_or_file)?;
        AddTorrent::from_bytes(bytes)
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
    loop {
        if pause.load(Ordering::Relaxed) {
            let _ = session.pause(&handle).await;
            return Err(anyhow!("paused"));
        }
        let stats = handle.stats();
        if let Some(e) = &stats.error {
            return Err(anyhow!("torrent error: {}", e));
        }
        *progress.total.lock().unwrap() = stats.total_bytes;
        *progress.downloaded.lock().unwrap() = stats.progress_bytes;
        if stats.finished {
            *progress.finished.lock().unwrap() = true;
            let name = handle.name().unwrap_or_else(|| "torrent".to_string());
            return Ok(dir.join(name));
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}
