//! Persistent user settings (JSON) — the same model the retired egui
//! GUI used, kept byte-compatible so existing `settings.json` files
//! keep working: `%APPDATA%\RDM\settings.json` on Windows,
//! `~/.config/rdm/settings.json` (or `$XDG_CONFIG_HOME/rdm/…`)
//! elsewhere.
//!
//! v2.1 («هیچی ظاهری نباشه» — nothing decorative): every field here is
//! wired into the engine/Manager by [`Settings::apply`]. Controls the
//! engine cannot honestly support were removed from the UI and from
//! this struct (HTTP/3 toggle, bandwidth autopilot, scheduling window,
//! battery saver, run-at-startup, verify-after-download).

use crate::tasks::Manager;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::Ordering;

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub download_dir: String,
    pub quality: String,
    pub categorize: bool,
    // — features (wired to the engine via Manager) —
    pub lazy_kill: bool,
    pub kill_threshold_pct: f64,
    pub multi_source: bool,
    pub ssd_mode: bool,
    pub dedupe: bool,
    // — engine tuning (wired in v2.1) —
    /// Parallel connections per HTTP download (0 = engine default 8).
    pub connections: u32,
    /// Fixed chunk size in KiB (0 = adaptive).
    pub chunk_kb: u32,
    /// Per-chunk retry budget (0 = engine default 10).
    pub retries: u32,
    /// Download-wide speed cap in KB/s (0 = unlimited).
    pub speed_limit_kbps: u64,
    /// Max tasks running at once, all kinds (0 = default 3);
    /// extra tasks wait as Queued and auto-start (v2.2, item 5).
    pub max_concurrent: u32,
    /// SSD mode write-buffer size in MiB.
    pub ssd_buffer_mb: u32,
    /// Auto-revive dead links (search for a replacement copy).
    pub revive_auto: bool,
    /// Torrent upload cap in KB/s (0 = unlimited).
    pub torrent_upload_kbps: u64,
    /// Torrent listen port (first of a small range).
    pub torrent_port: u16,
    /// Enable DHT for torrents.
    pub torrent_dht: bool,
    /// Keep seeding after a torrent completes.
    pub seed_after: bool,
    // — proxy (item 17, wired in v2.1) —
    /// "system" | "none" | "http" | "socks5"
    pub proxy_mode: String,
    /// host:port for manual proxy modes.
    pub proxy_addr: String,
    /// Comma-separated no-proxy list for manual modes.
    pub proxy_bypass: String,
    // — video (wired in v2.1) —
    pub video_subtitles: bool,
    pub video_sub_lang: String,
    pub video_embed_subs: bool,
    // — behaviour (wired in v2.1) —
    /// Restored in-progress tasks resume automatically.
    pub auto_resume: bool,
    /// Existing finished file → download to "name (1).ext".
    pub auto_rename: bool,
    /// Watch the clipboard for links and offer to download them.
    pub clipboard_watch: bool,
    /// Show a notification when a download completes.
    pub notify_done: bool,
    /// Play a sound when a download completes.
    pub sound_done: bool,
    // — appearance —
    pub accent: usize,
    pub dark: bool,
    pub lang_en: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            download_dir: String::new(),
            quality: "best".to_string(),
            categorize: false,
            lazy_kill: true,
            kill_threshold_pct: 10.0,
            multi_source: true,
            ssd_mode: false,
            dedupe: true,
            connections: 0,
            chunk_kb: 0,
            retries: 0,
            speed_limit_kbps: 0,
            max_concurrent: 0,
            ssd_buffer_mb: 4,
            revive_auto: false,
            torrent_upload_kbps: 0,
            torrent_port: 6881,
            torrent_dht: true,
            seed_after: false,
            proxy_mode: "system".to_string(),
            proxy_addr: String::new(),
            proxy_bypass: String::new(),
            video_subtitles: false,
            video_sub_lang: "fa".to_string(),
            video_embed_subs: false,
            auto_resume: true,
            auto_rename: false,
            clipboard_watch: false,
            notify_done: true,
            sound_done: false,
            accent: 0,
            dark: false,
            lang_en: false,
        }
    }
}

/// Where `settings.json` lives (same paths the egui GUI used).
pub fn config_path() -> PathBuf {
    #[cfg(target_os = "windows")]
    {
        if let Ok(app) = std::env::var("APPDATA") {
            return PathBuf::from(app).join("RDM").join("settings.json");
        }
    }
    if let Ok(x) = std::env::var("XDG_CONFIG_HOME") {
        if !x.is_empty() {
            return PathBuf::from(x).join("rdm").join("settings.json");
        }
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home)
        .join(".config")
        .join("rdm")
        .join("settings.json")
}

/// The folder holding settings.json (tasks.json and tools/ live here).
pub fn config_dir() -> PathBuf {
    config_path()
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Fallback download folder when the setting is empty:
/// `~/Downloads/RDM`.
pub fn default_download_dir() -> PathBuf {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join("Downloads").join("RDM")
}

impl Settings {
    /// Load from `path`; any problem (missing file, bad JSON) yields
    /// defaults — settings must never break startup.
    pub fn load_from(path: &PathBuf) -> Settings {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default()
    }

    /// Persist to `path`, creating the parent folder if needed.
    /// Atomic (v2.3, pitfall #9): a torn settings.json silently
    /// reset every setting to defaults; tmp+rename means the file on
    /// disk is always a complete previous or new state.
    pub fn save_to(&self, path: &PathBuf) -> std::io::Result<()> {
        let text = serde_json::to_string_pretty(self)
            .unwrap_or_else(|_| "{}".to_string());
        crate::fsutil::atomic_write(path, text.as_bytes())
    }

    /// The folder new downloads go to (setting or fallback).
    pub fn download_dir_path(&self) -> PathBuf {
        if self.download_dir.trim().is_empty() {
            default_download_dir()
        } else {
            PathBuf::from(&self.download_dir)
        }
    }

    /// Push every field into the Manager/engine so it genuinely takes
    /// effect for new downloads (v2.1: no stored-but-dead settings).
    pub fn apply(&self, manager: &std::sync::Arc<Manager>) {
        {
            let mut cfg = manager.config.lock().unwrap();
            cfg.lazy_kill = self.lazy_kill;
            cfg.ssd_mode = self.ssd_mode;
            cfg.kill_ratio = (self.kill_threshold_pct / 100.0).clamp(0.01, 0.9);
            // Audit fix (2026-12-07): 0 is documented as "engine
            // default" — it must actually RESET to the default, not
            // silently keep whatever value was applied before (the
            // settings file and the running engine diverged until a
            // restart otherwise).
            if self.connections > 0 {
                cfg.max_workers = (self.connections as usize).clamp(1, 128);
            } else {
                cfg.max_workers = crate::engine::EngineConfig::default().max_workers;
            }
            cfg.chunk_bytes = if self.chunk_kb > 0 {
                (self.chunk_kb as u64 * 1024).clamp(64 * 1024, 64 * 1024 * 1024)
            } else {
                0
            };
            if self.retries > 0 {
                cfg.max_chunk_retries = self.retries;
            } else {
                cfg.max_chunk_retries =
                    crate::engine::EngineConfig::default().max_chunk_retries;
            }
            cfg.speed_limit_bps = self.speed_limit_kbps.saturating_mul(1000);
            cfg.ssd_flush_bytes =
                (self.ssd_buffer_mb as usize).clamp(1, 256) * 1024 * 1024;
            cfg.auto_rename = self.auto_rename;
        }
        // Item 5 (v2.2): the concurrency cap, applied live — raising
        // it immediately starts queued tasks.
        manager.set_max_active(if self.max_concurrent == 0 {
            crate::tasks::DEFAULT_MAX_ACTIVE
        } else {
            (self.max_concurrent as usize).clamp(1, 64)
        });
        manager.dedupe.store(self.dedupe, Ordering::Relaxed);
        manager
            .multi_source
            .store(self.multi_source, Ordering::Relaxed);
        manager
            .categorize
            .store(self.categorize, Ordering::Relaxed);
        manager
            .auto_revive
            .store(self.revive_auto, Ordering::Relaxed);
        manager
            .auto_resume
            .store(self.auto_resume, Ordering::Relaxed);
        manager
            .seed_after
            .store(self.seed_after, Ordering::Relaxed);
        {
            let mut vo = manager.video_opts.lock().unwrap();
            vo.format = self.quality.clone();
            vo.subtitles = self.video_subtitles;
            vo.sub_lang = self.video_sub_lang.clone();
            vo.embed_subs = self.video_embed_subs;
        }
        {
            let mut to = manager.torrent_opts.lock().unwrap();
            to.upload_bps = self.torrent_upload_kbps.saturating_mul(1000);
            // v2.4.3: the global download speed cap now reaches
            // torrents too (it used to stop at the HTTP engine
            // because TorrentOpts had no download field at all).
            to.download_bps = self.speed_limit_kbps.saturating_mul(1000);
            to.port = self.torrent_port;
            to.dht = self.torrent_dht;
        }
        // Item 17: the in-app proxy is applied to the live HTTP client.
        manager
            .engine()
            .apply_proxy(&self.proxy_mode, &self.proxy_addr, &self.proxy_bypass);
    }
}
