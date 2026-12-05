//! Persistent user settings (JSON) — the same model the retired egui
//! GUI used, kept byte-compatible so existing `settings.json` files
//! keep working: `%APPDATA%\RDM\settings.json` on Windows,
//! `~/.config/rdm/settings.json` (or `$XDG_CONFIG_HOME/rdm/…`)
//! elsewhere.
//!
//! Fields fall into two groups, exactly as before:
//! - **wired**: pushed into the `Manager`/engine by [`Settings::apply`]
//!   (lazy killer, SSD mode, dedupe, multi-source, categorize, plus the
//!   download folder / video quality the frontends read directly).
//! - **stored**: persisted and shown in the UI, but the engine does
//!   not enforce them yet (HTTP/3, speed cap, autopilot, scheduling,
//!   torrent upload cap, SSD buffer size, auto-revive). See
//!   BUILD_NOTES.md for the honest list.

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
    // — stored settings (engine hook partial; see BUILD_NOTES) —
    pub http3: bool,
    pub ssd_buffer_mb: u32,
    pub revive_auto: bool,
    pub autopilot: bool,
    pub autopilot_cap_pct: u32,
    pub schedule_enabled: bool,
    pub schedule_from: String,
    pub schedule_to: String,
    pub speed_limit_kbps: u64,
    pub torrent_upload_kbps: u64,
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
            http3: false,
            ssd_buffer_mb: 64,
            revive_auto: false,
            autopilot: false,
            autopilot_cap_pct: 20,
            schedule_enabled: false,
            schedule_from: "22:00".to_string(),
            schedule_to: "06:00".to_string(),
            speed_limit_kbps: 0,
            torrent_upload_kbps: 0,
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
    pub fn save_to(&self, path: &PathBuf) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let text = serde_json::to_string_pretty(self)
            .unwrap_or_else(|_| "{}".to_string());
        std::fs::write(path, text)
    }

    /// The folder new downloads go to (setting or fallback).
    pub fn download_dir_path(&self) -> PathBuf {
        if self.download_dir.trim().is_empty() {
            default_download_dir()
        } else {
            PathBuf::from(&self.download_dir)
        }
    }

    /// Push the wired fields into the Manager so new downloads use
    /// them (identical mapping to the egui GUI's `sync_manager`).
    pub fn apply(&self, manager: &Manager) {
        {
            let mut cfg = manager.config.lock().unwrap();
            cfg.lazy_kill = self.lazy_kill;
            cfg.ssd_mode = self.ssd_mode;
            cfg.kill_ratio = (self.kill_threshold_pct / 100.0).clamp(0.01, 0.9);
        }
        manager.dedupe.store(self.dedupe, Ordering::Relaxed);
        manager
            .multi_source
            .store(self.multi_source, Ordering::Relaxed);
        manager
            .categorize
            .store(self.categorize, Ordering::Relaxed);
    }
}
