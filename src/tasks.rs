//! Task manager shared by the GUI and (indirectly) the CLI: unified state
//! for HTTP / video / torrent downloads, link classification, categorizing.
//!
//! v2.1 changes:
//! - **Persistence (item 15):** tasks are saved to `tasks.json` next to
//!   settings on every change (plus a periodic saver) and restored on
//!   launch; tasks that were running auto-resume (HTTP resumes from its
//!   `.rdm.json` sidecar), paused stay paused, done stay done.
//! - **Torrent lifecycle (items 7+8):** the Manager owns the librqbit
//!   job — pause/resume/remove act on the live session, and real stats
//!   (speed, peers, pieces) are polled into the task state.
//! - **Dedupe verdict (item 1):** a "duplicate" only completes a task
//!   after the existing file is hash-verified AND has no live resume
//!   sidecar; size alone never completes anything.
//! - ZIP children carry `parent`/`entry` so the UI can group them and
//!   never create duplicates for the same entry.
//! - **Live progress (v2.1.2):** the running HTTP job's engine
//!   `Progress` is published on the task (`Task::live`) and synced
//!   into the task state synchronously at snapshot/save time
//!   (`Task::sync_live`) — no detached poll task between the engine
//!   and the GUI. `run_http` also reports completion explicitly, so
//!   a resume that races a pause wind-down restarts the run instead
//!   of being swallowed.
//! - **Concurrency queue (v2.2, item 5):** at most `max_active`
//!   tasks (default 3, from Settings) run at once across all kinds;
//!   the rest park as `Status::Queued` and auto-start FIFO as slots
//!   free (`Manager::pump_queue`).
//! - **Video proxy (v2.2, item 7):** video downloads pass the
//!   engine's resolved proxy to yt-dlp (`--proxy`).

use crate::engine::{Engine, EngineConfig, Progress, Status};
use crate::torrent::{TorrentJob, TorrentOpts, TorrentProgress};
use crate::ytdlp::{VideoOptions, VideoProgress};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::runtime::Handle;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Http,
    Video,
    Torrent,
}

impl Kind {
    pub fn label(&self) -> &'static str {
        match self {
            Kind::Http => "HTTP",
            Kind::Video => "Video",
            Kind::Torrent => "Torrent",
        }
    }
    fn from_label(s: &str) -> Kind {
        match s {
            "Video" => Kind::Video,
            "Torrent" => Kind::Torrent,
            _ => Kind::Http,
        }
    }
}

/// The host part of a URL, lowercased, without userinfo or port.
fn host_of(url: &str) -> Option<String> {
    let after = url.split("://").nth(1)?;
    let authority = after.split(['/', '?', '#']).next()?;
    let host = authority.rsplit('@').next()?;
    let host = host.split(':').next()?;
    if host.is_empty() {
        None
    } else {
        Some(host.to_ascii_lowercase())
    }
}

/// True when `host` IS `suffix` or a subdomain of it.
fn host_matches(host: &str, suffix: &str) -> bool {
    host == suffix
        || host
            .strip_suffix(suffix)
            .map(|rest| rest.ends_with('.'))
            .unwrap_or(false)
}

pub fn classify(url: &str) -> Kind {
    let u = url.to_lowercase();
    if u.starts_with("magnet:") || u.ends_with(".torrent") {
        return Kind::Torrent;
    }
    const VIDEO_HOSTS: &[&str] = &[
        "youtube.com",
        "youtu.be",
        "instagram.com",
        "tiktok.com",
        "x.com",
        "twitter.com",
        "aparat.com",
        "facebook.com",
        "vimeo.com",
        "dailymotion.com",
        "twitch.tv",
        "soundcloud.com",
        "reddit.com",
    ];
    // v2.4.3: match on the HOST, not on a substring of the whole
    // URL. The old `u.contains(h)` test classified dropbox.com,
    // box.com and firefox.com as "x.com" video links (and any URL
    // with a video host's name in its path/query as a video).
    if let Some(host) = host_of(url) {
        if VIDEO_HOSTS.iter().any(|h| host_matches(&host, h)) {
            return Kind::Video;
        }
    }
    Kind::Http
}

pub struct TaskState {
    pub name: Mutex<String>,
    pub total: AtomicU64,
    pub downloaded: AtomicU64,
    pub speed_bps: Mutex<f64>,
    pub status: Mutex<Status>,
    pub error: Mutex<Option<String>>,
    /// The raw engine/tool error behind `error` (#20, v2.3): the
    /// task shows the short human-readable explanation; the detail
    /// view can still show the raw string for debugging.
    pub error_raw: Mutex<Option<String>>,
    pub path: Mutex<Option<PathBuf>>,
    pub workers: AtomicUsize,
    /// Per-chunk completion fractions mirrored from engine Progress.
    pub segments: Mutex<Vec<f32>>,
    /// Mirrors actually in use for this download (1 = single source).
    pub mirrors_used: AtomicUsize,
    /// Lazy connections killed during this run.
    pub lazy_kills: AtomicUsize,
    /// Informational note (e.g. dedupe verdicts), shown in the GUI.
    pub note: Mutex<Option<String>>,
    /// Connected peers (torrent only).
    pub peers: AtomicUsize,
}

impl TaskState {
    fn new(name: String) -> Arc<Self> {
        Arc::new(Self {
            name: Mutex::new(name),
            total: AtomicU64::new(0),
            downloaded: AtomicU64::new(0),
            speed_bps: Mutex::new(0.0),
            status: Mutex::new(Status::Running),
            error: Mutex::new(None),
            error_raw: Mutex::new(None),
            path: Mutex::new(None),
            workers: AtomicUsize::new(0),
            segments: Mutex::new(Vec::new()),
            mirrors_used: AtomicUsize::new(1),
            lazy_kills: AtomicUsize::new(0),
            note: Mutex::new(None),
            peers: AtomicUsize::new(0),
        })
    }
    pub fn pct(&self) -> f64 {
        let t = self.total.load(Ordering::Relaxed);
        if t == 0 {
            // Unknown size: -1 = indeterminate (see Progress::pct).
            if self.downloaded.load(Ordering::Relaxed) > 0 {
                -1.0
            } else {
                0.0
            }
        } else {
            self.downloaded.load(Ordering::Relaxed) as f64 * 100.0 / t as f64
        }
    }
}

pub struct Task {
    pub id: u64,
    pub kind: Kind,
    pub url: String,
    pub dir: PathBuf,
    pub quality: String,
    /// Extra mirror URLs for the same file (HTTP only; may be empty).
    pub mirrors: Vec<String>,
    pub state: Arc<TaskState>,
    pub pause: Arc<AtomicBool>,
    /// Parent archive task id (selective-ZIP children only).
    pub parent: Option<u64>,
    /// Archive entry name (selective-ZIP children only).
    pub entry: Option<String>,
    /// Per-task Cookie header (v2.4.3, old audit #11), sent with
    /// every request of this task's HTTP download.
    pub cookie: Option<String>,
    /// Per-task Referer header (v2.4.3, old audit #11).
    pub referer: Option<String>,
    /// Live torrent job owned by the Manager (torrent tasks only).
    pub torrent_job: Mutex<Option<Arc<TorrentJob>>>,
    /// Live engine progress of the running HTTP download (HTTP tasks
    /// only, set for the duration of `run_http`). This is the shared
    /// state [`Task::sync_live`] reads: snapshots sync from it on
    /// every poll, so the GUI can never sit on stale numbers while
    /// the engine is moving bytes (v2.1.2).
    pub live: Mutex<Option<Arc<Progress>>>,
    /// Live yt-dlp progress of the running video download (video
    /// tasks only, set for the duration of `run_video`). Same
    /// publish-and-sync model as `live` (#3, v2.3): before this, a
    /// detached poll task copied the numbers and could be lost.
    pub live_video: Mutex<Option<Arc<crate::ytdlp::VideoProgress>>>,
    /// Set by remove(): background loops must stop touching this task.
    pub removed: Arc<AtomicBool>,
    /// A run() future is currently active for this task.
    pub running: Arc<AtomicBool>,
    /// Auto-revive was already attempted for this task.
    pub revived: Arc<AtomicBool>,
}

impl Task {
    /// A copy of this task pointing at a new primary URL (v2.5,
    /// fresh link): the identity fields are plain values behind
    /// Arc<Task>, so a URL swap replaces the Arc in the Manager's
    /// list while sharing all live state (progress, pause flag,
    /// status) with the original.
    fn with_url(&self, url: String, mirrors: Vec<String>) -> Arc<Self> {
        Arc::new(Self {
            id: self.id,
            kind: self.kind,
            url,
            dir: self.dir.clone(),
            quality: self.quality.clone(),
            mirrors,
            state: self.state.clone(),
            pause: self.pause.clone(),
            parent: self.parent,
            entry: self.entry.clone(),
            cookie: self.cookie.clone(),
            referer: self.referer.clone(),
            torrent_job: Mutex::new(None),
            live: Mutex::new(None),
            live_video: Mutex::new(None),
            removed: self.removed.clone(),
            running: self.running.clone(),
            revived: self.revived.clone(),
        })
    }

    fn new(
        id: u64,
        kind: Kind,
        url: &str,
        dir: PathBuf,
        quality: &str,
        mirrors: Vec<String>,
        name: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            kind,
            url: url.to_string(),
            dir,
            quality: quality.to_string(),
            mirrors,
            state: TaskState::new(name),
            pause: Arc::new(AtomicBool::new(false)),
            parent: None,
            entry: None,
            cookie: None,
            referer: None,
            torrent_job: Mutex::new(None),
            live: Mutex::new(None),
            live_video: Mutex::new(None),
            removed: Arc::new(AtomicBool::new(false)),
            running: Arc::new(AtomicBool::new(false)),
            revived: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Pull the running HTTP job's live progress into the task state
    /// (v2.1.2). Called on every snapshot read (the Tauri
    /// `list_tasks`/`snapshot` path) and before every persistence
    /// save, so what the GUI shows is always the engine's current
    /// numbers — the same poll-the-job model the torrent path uses,
    /// except the read happens synchronously at snapshot time and
    /// cannot be lost with a detached background task. No-op when no
    /// HTTP download is running for this task.
    pub fn sync_live(&self) {
        // Video leg (#3): same model as HTTP below — run_video
        // publishes an Arc<VideoProgress> on the task and snapshots
        // copy from it here, synchronously. (Before v2.3 a detached
        // poll task did this copying; if it died, the GUI froze.)
        // Status is NOT touched: the run() wrapper owns it.
        if let Some(vp) = self.live_video.lock().unwrap().clone() {
            let st = &self.state;
            let note = vp.note.lock().unwrap().clone();
            if !note.is_empty() {
                *st.note.lock().unwrap() = Some(note);
            }
            let total_b = *vp.total_bytes.lock().unwrap();
            if total_b > 0 {
                st.total.store(total_b, Ordering::Relaxed);
                st.downloaded
                    .store(*vp.downloaded_bytes.lock().unwrap(), Ordering::Relaxed);
            } else {
                st.total.store(100, Ordering::Relaxed);
                st.downloaded
                    .store(*vp.pct.lock().unwrap() as u64, Ordering::Relaxed);
            }
            *st.speed_bps.lock().unwrap() = *vp.speed_bps.lock().unwrap();
            let title = vp.title.lock().unwrap().clone();
            if !title.is_empty() {
                *st.name.lock().unwrap() = title;
            }
            return;
        }
        let progress = match self.live.lock().unwrap().clone() {
            Some(p) => p,
            None => return,
        };
        let st = &self.state;
        st.total.store(progress.total(), Ordering::Relaxed);
        st.downloaded
            .store(progress.downloaded.load(Ordering::Relaxed), Ordering::Relaxed);
        *st.speed_bps.lock().unwrap() = progress.speed_bps();
        st.workers
            .store(progress.workers.load(Ordering::Relaxed), Ordering::Relaxed);
        st.mirrors_used
            .store(progress.mirrors.load(Ordering::Relaxed), Ordering::Relaxed);
        st.lazy_kills
            .store(progress.lazy_kills.load(Ordering::Relaxed), Ordering::Relaxed);
        let segs = progress.segments.lock().unwrap().clone();
        *st.segments.lock().unwrap() = segs;
        // Engine note (#5/#7/#14): restart/integrity information the
        // engine wants on the task. First note wins on both sides.
        if let Some(n) = progress.note.lock().unwrap().clone() {
            let mut tn = st.note.lock().unwrap();
            if tn.is_none() {
                *tn = Some(n);
            }
        }
        // Status: terminal engine states always win; an engine that
        // is still Running must never un-pause a task the user (or
        // the restore path) parked as Paused.
        let ps = *progress.status.lock().unwrap();
        let mut cur = st.status.lock().unwrap();
        match ps {
            Status::Done | Status::Error | Status::Paused => *cur = ps,
            // The engine never reports Queued (only the Manager parks
            // tasks in it); treat it like Running defensively.
            Status::Running | Status::Queued => {
                if *cur != Status::Paused {
                    *cur = Status::Running;
                }
            }
        }
    }
}

pub struct Manager {
    pub tasks: Arc<Mutex<Vec<Arc<Task>>>>,
    engine: Arc<Engine>,
    next_id: AtomicU64,
    rt: Handle,
    pub categorize: Arc<AtomicBool>,
    /// Engine configuration applied to new HTTP downloads (GUI settings).
    pub config: Arc<Mutex<EngineConfig>>,
    /// GUI settings toggles: consult the dedupe index for HTTP downloads.
    pub dedupe: Arc<AtomicBool>,
    /// GUI settings toggle: allow mirror URLs to be used.
    pub multi_source: Arc<AtomicBool>,
    /// Video options (format/subtitles) applied to new video tasks.
    pub video_opts: Arc<Mutex<VideoOptions>>,
    /// Torrent session options applied to new torrent tasks.
    pub torrent_opts: Arc<Mutex<TorrentOpts>>,
    /// Keep seeding finished torrents instead of stopping the session.
    pub seed_after: Arc<AtomicBool>,
    /// Restored tasks that were running resume automatically.
    pub auto_resume: Arc<AtomicBool>,
    /// On HTTP failure, search for a replacement copy automatically.
    pub auto_revive: Arc<AtomicBool>,
    /// Concurrency cap (v2.2, item 5): how many tasks may run at
    /// once across ALL kinds. Tasks beyond the cap park as
    /// `Status::Queued` and auto-start FIFO as slots free — before
    /// this, every added task started immediately at full worker
    /// count and N tasks saturated the link/disk together.
    pub max_active: Arc<AtomicUsize>,
    /// Runs currently holding a concurrency slot.
    active_runs: Arc<AtomicUsize>,
    /// Where tasks.json lives (set by enable_persistence).
    persist_path: Mutex<Option<PathBuf>>,
}

/// Default concurrency cap when the setting is unset (item 5).
pub const DEFAULT_MAX_ACTIVE: usize = 3;

pub fn category_for(path: &Path) -> Option<&'static str> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_lowercase();
    Some(match ext.as_str() {
        "mp4" | "mkv" | "webm" | "avi" | "mov" => "Video",
        "mp3" | "m4a" | "flac" | "ogg" | "wav" => "Audio",
        "zip" | "rar" | "7z" | "tar" | "gz" | "xz" => "Archives",
        "pdf" | "doc" | "docx" | "txt" | "epub" | "ppt" | "pptx" | "xls" | "xlsx" => "Docs",
        "exe" | "msi" | "dmg" | "deb" | "rpm" | "appimage" => "Programs",
        "jpg" | "jpeg" | "png" | "gif" | "webp" | "svg" => "Images",
        _ => return None,
    })
}

/// Map a raw engine/tool error to a short user-facing explanation
/// (#20, v2.3). The raw string is kept separately on the task
/// (`error_raw`) for the detail view. Messages that are already
/// user-facing (the engine's 403 text) pass through unchanged.
pub fn explain_error(raw: &str) -> String {
    let r = raw;
    if r.contains("سرور دسترسی را رد کرد") {
        return r.to_string();
    }
    if r.contains("403") {
        return "سرور دسترسی را رد کرد (403) — لینک ممکن است منقضی شده باشد یا سرور دانلود مستقیم را بسته باشد".to_string();
    }
    if r.contains("404") {
        return "فایل روی سرور پیدا نشد (404) — لینک اشتباه است یا فایل حذف شده".to_string();
    }
    if r.contains("410") {
        return "فایل از روی سرور حذف شده است (410)".to_string();
    }
    if r.contains("416") {
        return "سرور ادامه‌ی دانلود را قبول نکرد (416) — دانلود را از اول شروع کنید".to_string();
    }
    if r.contains("401") {
        return "سرور ورود می‌خواهد (401) — این لینک نیاز به حساب کاربری دارد".to_string();
    }
    if r.contains("429") {
        return "سرور به‌خاطر درخواست زیاد موقتاً رد کرد (429) — کمی بعد دوباره تلاش کنید".to_string();
    }
    if r.contains("500") || r.contains("502") || r.contains("503") || r.contains("504") {
        return "سرور موقتاً مشکل دارد (5xx) — کمی بعد دوباره تلاش کنید".to_string();
    }
    if r.contains("disk write failed") || r.contains("No space") || r.contains("no space") {
        return "نوشتن روی دیسک ناموفق بود — فضای خالی و دسترسی پوشه را بررسی کنید".to_string();
    }
    if r.contains("differs from the copy") {
        return "فایل دانلودشده با نسخه‌ی قبلی همین لینک فرق دارد — سرور فایل را عوض کرده است".to_string();
    }
    if r.contains("stalled") || r.contains("did not answer") {
        return "اتصال گیر کرد و پاسخی نیامد — دوباره تلاش کنید".to_string();
    }
    if r.contains("timed out") || r.contains("timeout") {
        return "اتصال طول کشید و قطع شد — شبکه را بررسی و دوباره تلاش کنید".to_string();
    }
    if r.contains("request failed")
        || r.contains("connect")
        || r.contains("dns")
        || r.contains("DNS")
    {
        return "اتصال به سرور برقرار نشد — شبکه یا پروکسی را بررسی کنید".to_string();
    }
    if r.contains("closing the connection early") {
        return "سرور اتصال را زود قطع می‌کند — دوباره تلاش کنید".to_string();
    }
    "دانلود ناموفق بود — جزئیات فنی در صفحه‌ی جزئیات هست".to_string()
}

pub fn categorize_file(path: &Path) -> PathBuf {
    if let (Some(cat), Some(parent), Some(fname)) =
        (category_for(path), path.parent(), path.file_name())
    {
        let target_dir = parent.join(cat);
        if std::fs::create_dir_all(&target_dir).is_ok() {
            let target = target_dir.join(fname);
            if std::fs::rename(path, &target).is_ok() {
                return target;
            }
            // Cross-volume fallback (#19, v2.3): rename cannot move
            // across filesystems, so copy + delete instead of
            // silently leaving the file uncategorized.
            if std::fs::copy(path, &target).is_ok() {
                let _ = std::fs::remove_file(path);
                return target;
            }
        }
    }
    path.to_path_buf()
}

// ---------------------------------------------------------------------
// Persistence (item 15)
// ---------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct SavedTask {
    id: u64,
    kind: String,
    url: String,
    dir: String,
    quality: String,
    mirrors: Vec<String>,
    name: String,
    /// running | paused | done | error
    status: String,
    path: Option<String>,
    total: u64,
    downloaded: u64,
    parent: Option<u64>,
    entry: Option<String>,
    note: Option<String>,
    error: Option<String>,
    /// Raw error string behind the friendly `error` (#20).
    #[serde(default)]
    error_raw: Option<String>,
    /// Per-task Cookie header (v2.4.3, old audit #11).
    #[serde(default)]
    cookie: Option<String>,
    /// Per-task Referer header (v2.4.3, old audit #11).
    #[serde(default)]
    referer: Option<String>,
}

impl Manager {
    pub fn new(rt: Handle) -> Arc<Self> {
        Arc::new(Self {
            tasks: Arc::new(Mutex::new(Vec::new())),
            engine: Arc::new(Engine::new().expect("http client")),
            next_id: AtomicU64::new(1),
            rt,
            categorize: Arc::new(AtomicBool::new(false)),
            config: Arc::new(Mutex::new(EngineConfig::default())),
            dedupe: Arc::new(AtomicBool::new(true)),
            multi_source: Arc::new(AtomicBool::new(true)),
            video_opts: Arc::new(Mutex::new(VideoOptions::default())),
            torrent_opts: Arc::new(Mutex::new(TorrentOpts::default())),
            seed_after: Arc::new(AtomicBool::new(false)),
            auto_resume: Arc::new(AtomicBool::new(true)),
            auto_revive: Arc::new(AtomicBool::new(false)),
            max_active: Arc::new(AtomicUsize::new(DEFAULT_MAX_ACTIVE)),
            active_runs: Arc::new(AtomicUsize::new(0)),
            persist_path: Mutex::new(None),
        })
    }

    pub fn engine(&self) -> Arc<Engine> {
        self.engine.clone()
    }

    pub fn handle(&self) -> Handle {
        self.rt.clone()
    }

    /// Turn on task persistence at `path` (tasks.json next to
    /// settings.json) and start the periodic saver.
    pub fn enable_persistence(self: &Arc<Self>, path: PathBuf) {
        *self.persist_path.lock().unwrap() = Some(path);
        self.save_now();
        let mgr = self.clone();
        self.rt.spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                mgr.save_now();
            }
        });
    }

    /// Write the current task list to tasks.json (no-op when disabled).
    pub fn save_now(&self) {
        let path = match self.persist_path.lock().unwrap().clone() {
            Some(p) => p,
            None => return,
        };
        let saved: Vec<SavedTask> = {
            let tasks = self.tasks.lock().unwrap();
            tasks
                .iter()
                .filter(|t| !t.removed.load(Ordering::Relaxed))
                .map(|t| {
                    // Persist the engine's live numbers, not whatever
                    // the state last happened to hold (v2.1.2).
                    t.sync_live();
                    let st = &t.state;
                    let status = match *st.status.lock().unwrap() {
                        Status::Done => "done",
                        Status::Paused => "paused",
                        Status::Error => "error",
                        Status::Running => "running",
                        // Persisted as "queued"; restore treats it
                        // like "running" (re-queues through the gate).
                        Status::Queued => "queued",
                    };
                    SavedTask {
                        id: t.id,
                        kind: t.kind.label().to_string(),
                        url: t.url.clone(),
                        dir: t.dir.display().to_string(),
                        quality: t.quality.clone(),
                        mirrors: t.mirrors.clone(),
                        name: st.name.lock().unwrap().clone(),
                        status: status.to_string(),
                        path: st
                            .path
                            .lock()
                            .unwrap()
                            .as_ref()
                            .map(|p| p.display().to_string()),
                        total: st.total.load(Ordering::Relaxed),
                        downloaded: st.downloaded.load(Ordering::Relaxed),
                        parent: t.parent,
                        entry: t.entry.clone(),
                        note: st.note.lock().unwrap().clone(),
                        error: st.error.lock().unwrap().clone(),
                        error_raw: st.error_raw.lock().unwrap().clone(),
                        cookie: t.cookie.clone(),
                        referer: t.referer.clone(),
                    }
                })
                .collect()
        };
        if let Ok(text) = serde_json::to_string_pretty(&saved) {
            // v2.4.3: through fsutil::atomic_write like every other
            // state file (unique temp name + fsync + rename) — the
            // hand-rolled tmp+rename here shared one fixed temp name
            // between the periodic saver and event-driven saves, so
            // two overlapping saves could interleave into a torn
            // tasks.json (the exact bug fsutil was built to kill).
            let _ = crate::fsutil::atomic_write(&path, text.as_bytes());
        }
    }

    /// Restore tasks from a tasks.json written by a previous run.
    /// Running tasks auto-resume (unless the auto-resume setting is
    /// off); paused stay paused; done/error restore as-is.
    pub fn restore_from(self: &Arc<Self>, path: &Path) {
        let text = match std::fs::read_to_string(path) {
            Ok(t) => t,
            Err(_) => return,
        };
        let saved: Vec<SavedTask> = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(_) => return,
        };
        let mut to_run: Vec<Arc<Task>> = Vec::new();
        for s in saved {
            let kind = Kind::from_label(&s.kind);
            let mut task = Task::new(
                s.id,
                kind,
                &s.url,
                PathBuf::from(&s.dir),
                &s.quality,
                s.mirrors,
                s.name,
            );
            Arc::get_mut(&mut task).unwrap().parent = s.parent;
            Arc::get_mut(&mut task).unwrap().entry = s.entry;
            Arc::get_mut(&mut task).unwrap().cookie = s.cookie;
            Arc::get_mut(&mut task).unwrap().referer = s.referer;
            let st = &task.state;
            st.total.store(s.total, Ordering::Relaxed);
            st.downloaded.store(s.downloaded, Ordering::Relaxed);
            if let Some(p) = &s.path {
                *st.path.lock().unwrap() = Some(PathBuf::from(p));
            }
            if let Some(n) = &s.note {
                *st.note.lock().unwrap() = Some(n.clone());
            }
            self.next_id
                .fetch_max(s.id + 1, Ordering::Relaxed);
            match s.status.as_str() {
                "done" => {
                    *st.status.lock().unwrap() = Status::Done;
                }
                "error" => {
                    *st.status.lock().unwrap() = Status::Error;
                    *st.error.lock().unwrap() = s.error.clone();
                    *st.error_raw.lock().unwrap() = s.error_raw.clone();
                }
                "paused" => {
                    task.pause.store(true, Ordering::Relaxed);
                    *st.status.lock().unwrap() = Status::Paused;
                    // Show real on-disk progress for paused HTTP tasks.
                    if kind == Kind::Http {
                        let file = task
                            .dir
                            .join(crate::engine::filename_from_url(&task.url));
                        let found = crate::engine::sidecar_progress(&file)
                            .map(|(t, g, sg)| (file.clone(), t, g, sg))
                            // #10 wart: the original file may carry a
                            // Content-Disposition name the URL cannot
                            // reproduce — find its sidecar by URL.
                            .or_else(|| {
                                crate::engine::sidecar_progress_for_url(
                                    &task.dir,
                                    &task.url,
                                )
                            });
                        if let Some((file, total, got, segs)) = found {
                            st.total.store(total, Ordering::Relaxed);
                            st.downloaded.store(got, Ordering::Relaxed);
                            *st.segments.lock().unwrap() = segs;
                            if st.path.lock().unwrap().is_none() {
                                *st.path.lock().unwrap() = Some(file);
                            }
                        }
                    }
                }
                _ => {
                    // Was running when the app closed.
                    if self.auto_resume.load(Ordering::Relaxed) {
                        to_run.push(task.clone());
                    } else {
                        task.pause.store(true, Ordering::Relaxed);
                        *st.status.lock().unwrap() = Status::Paused;
                    }
                }
            }
            self.tasks.lock().unwrap().push(task);
        }
        for t in to_run {
            self.run(t);
        }
        self.save_now();
    }

    pub fn add(self: &Arc<Self>, url: &str, kind: Kind, dir: PathBuf, quality: &str) -> Arc<Task> {
        self.add_with_mirrors(url, kind, dir, quality, Vec::new())
    }

    pub fn add_with_mirrors(
        self: &Arc<Self>,
        url: &str,
        kind: Kind,
        dir: PathBuf,
        quality: &str,
        mirrors: Vec<String>,
    ) -> Arc<Task> {
        self.add_with_options(url, kind, dir, quality, mirrors, None, None)
    }

    /// `add_with_mirrors` plus the per-task Cookie/Referer headers
    /// (v2.4.3). The headers are set BEFORE the run starts, so the
    /// engine's first probe already carries them.
    #[allow(clippy::too_many_arguments)]
    pub fn add_with_options(
        self: &Arc<Self>,
        url: &str,
        kind: Kind,
        dir: PathBuf,
        quality: &str,
        mirrors: Vec<String>,
        cookie: Option<String>,
        referer: Option<String>,
    ) -> Arc<Task> {
        let name = match kind {
            Kind::Http => crate::engine::filename_from_url(url),
            Kind::Video => url.to_string(),
            Kind::Torrent => "torrent".to_string(),
        };
        let mut task = Task::new(
            self.next_id.fetch_add(1, Ordering::Relaxed),
            kind,
            url,
            dir,
            quality,
            mirrors,
            name,
        );
        if let Some(t) = Arc::get_mut(&mut task) {
            t.cookie = cookie;
            t.referer = referer;
        }
        self.tasks.lock().unwrap().push(task.clone());
        self.run(task.clone());
        self.save_now();
        task
    }

    /// Register an already-finished local file as a completed task
    /// (used for selective ZIP extraction results).
    pub fn note_task(self: &Arc<Self>, name: String, path: PathBuf, dir: PathBuf) -> Arc<Task> {
        self.note_task_inner(name, path, dir, None, None, "")
    }

    /// Register a selective-ZIP child under its parent archive task.
    /// The archive URL is kept on the task so children stay deduped
    /// even when the archive itself was never added as a task.
    pub fn note_task_child(
        self: &Arc<Self>,
        name: String,
        path: PathBuf,
        dir: PathBuf,
        parent: u64,
        entry: String,
        archive_url: &str,
    ) -> Arc<Task> {
        self.note_task_inner(name, path, dir, Some(parent), Some(entry), archive_url)
    }

    fn note_task_inner(
        self: &Arc<Self>,
        name: String,
        path: PathBuf,
        dir: PathBuf,
        parent: Option<u64>,
        entry: Option<String>,
        url: &str,
    ) -> Arc<Task> {
        let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let mut task = Task::new(
            self.next_id.fetch_add(1, Ordering::Relaxed),
            Kind::Http,
            url,
            dir,
            "",
            Vec::new(),
            name,
        );
        Arc::get_mut(&mut task).unwrap().parent = parent;
        Arc::get_mut(&mut task).unwrap().entry = entry;
        task.state.total.store(size, Ordering::Relaxed);
        task.state.downloaded.store(size, Ordering::Relaxed);
        *task.state.status.lock().unwrap() = Status::Done;
        *task.state.path.lock().unwrap() = Some(path);
        self.tasks.lock().unwrap().push(task.clone());
        self.save_now();
        task
    }

    /// Find an existing selective-ZIP child for (parent, entry) so a
    /// repeated «فقط این» never creates a duplicate task.
    pub fn find_child(&self, parent: u64, entry: &str) -> Option<Arc<Task>> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.parent == Some(parent) && t.entry.as_deref() == Some(entry))
            .cloned()
    }

    /// Same dedupe for children whose parent archive was never added
    /// as a task itself: they remember the archive URL instead.
    pub fn find_child_by_url(&self, url: &str, entry: &str) -> Option<Arc<Task>> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.url == url && t.entry.as_deref() == Some(entry))
            .cloned()
    }

    /// Pause a task. HTTP/video workers notice the flag within ~500 ms
    /// (sliced I/O); torrents are paused on the live session at once.
    pub fn pause(self: &Arc<Self>, task: &Arc<Task>) {
        task.pause.store(true, Ordering::Relaxed);
        if task.kind == Kind::Torrent {
            if let Some(job) = task.torrent_job.lock().unwrap().clone() {
                self.rt.spawn(async move {
                    job.pause().await;
                });
            }
        }
        {
            let mut st = task.state.status.lock().unwrap();
            if *st == Status::Running || *st == Status::Queued {
                *st = Status::Paused;
            }
        }
        self.save_now();
    }

    pub fn resume(self: &Arc<Self>, task: &Arc<Task>) {
        // v2.4.3: never "resume" a finished task — it would restart
        // the download from scratch and flip a Done row back to
        // Running. (The wind-down race the old audit pointed at —
        // resume arriving while a run is still stopping — is handled
        // in run()'s completion path, which re-runs the task when
        // the pause flag was cleared mid-wind-down.)
        if *task.state.status.lock().unwrap() == Status::Done {
            return;
        }
        task.pause.store(false, Ordering::Relaxed);
        *task.state.status.lock().unwrap() = Status::Running;
        *task.state.error.lock().unwrap() = None;
        if task.kind == Kind::Torrent {
            if let Some(job) = task.torrent_job.lock().unwrap().clone() {
                let t = task.clone();
                self.rt.spawn(async move {
                    job.resume().await;
                    let _ = t;
                });
                self.save_now();
                return;
            }
        }
        if !task.running.load(Ordering::Relaxed) {
            self.run(task.clone());
        }
        self.save_now();
    }

    /// Fresh link for a partial download (v2.5, IDM-style
    /// change-URL): validate the candidate URL against the task's
    /// resume sidecar — same total size, matching ETag /
    /// Last-Modified when both sides expose them, range support
    /// required — and only then swap the URL in the sidecar, the
    /// task record and the mirrors. Any mismatch refuses and leaves
    /// the partial untouched.
    pub async fn change_task_url(
        self: &Arc<Self>,
        task: &Arc<Task>,
        new_url: &str,
    ) -> Result<Arc<Task>, String> {
        if task.kind != Kind::Http {
            return Err("لینک تازه فقط برای دانلودهای HTTP است".to_string());
        }
        let status = *task.state.status.lock().unwrap();
        if status != Status::Paused && status != Status::Error {
            return Err(
                "لینک تازه فقط برای دانلودِ متوقف‌شده یا خطادار ممکن است".to_string(),
            );
        }
        let path = task
            .state
            .path
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "برای این دانلود فایل نیمه‌کاره‌ای ثبت نشده است".to_string())?;
        let meta = crate::engine::sidecar_meta(&path)
            .ok_or_else(|| "فایل ادامهٔ دانلود (sidecar) پیدا نشد".to_string())?;
        let mut cfg = self.config.lock().unwrap().clone();
        cfg.cookie = task.cookie.clone();
        cfg.referer = task.referer.clone();
        let probe = self
            .engine
            .probe_full_cfg(new_url, &cfg)
            .await
            .map_err(|e| format!("بررسی لینک تازه ناموفق بود: {}", e))?;
        crate::engine::check_fresh_link(&meta, &probe)?;
        crate::engine::sidecar_set_url(&path, new_url)?;
        // Task record: swap the Arc for one with the new URL; the
        // old URL drops out of the mirrors, the new one leads.
        let old_url = task.url.clone();
        let mut mirrors: Vec<String> = task
            .mirrors
            .iter()
            .filter(|m| m.as_str() != old_url && m.as_str() != new_url)
            .cloned()
            .collect();
        mirrors.insert(0, new_url.to_string());
        let swapped = task.with_url(new_url.to_string(), mirrors);
        {
            let mut tasks = self.tasks.lock().unwrap();
            if let Some(slot) = tasks.iter_mut().find(|t| t.id == task.id) {
                *slot = swapped.clone();
            }
        }
        *swapped.state.note.lock().unwrap() =
            Some("لینک تازه جایگزین شد؛ دانلود از همان بایت‌های قبلی ادامه پیدا می‌کند".to_string());
        *swapped.state.error.lock().unwrap() = None;
        if status == Status::Error {
            *swapped.state.status.lock().unwrap() = Status::Paused;
        }
        self.save_now();
        Ok(swapped)
    }

    /// Remove a task. For torrents this stops the librqbit session
    /// (files on disk are left in place, as before).
    pub fn remove(self: &Arc<Self>, id: u64) {
        let job = {
            let mut tasks = self.tasks.lock().unwrap();
            let mut job = None;
            if let Some(t) = tasks.iter().find(|t| t.id == id) {
                t.pause.store(true, Ordering::Relaxed);
                t.removed.store(true, Ordering::Relaxed);
                job = t.torrent_job.lock().unwrap().clone();
            }
            tasks.retain(|t| t.id != id);
            job
        };
        if let Some(job) = job {
            self.rt.spawn(async move {
                job.stop().await;
            });
        }
        self.save_now();
    }

    /// Try to take a concurrency slot (item 5). On success returns
    /// whether the grant was COUNTED in `active_runs` (false when
    /// the cap is 0 = unlimited); the token must be handed back to
    /// [`Manager::release_slot`] when the run ends.
    fn try_acquire_slot(&self) -> Option<bool> {
        let max = self.max_active.load(Ordering::Relaxed);
        if max == 0 {
            return Some(false);
        }
        loop {
            let cur = self.active_runs.load(Ordering::Relaxed);
            if cur >= max {
                return None;
            }
            if self
                .active_runs
                .compare_exchange(cur, cur + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Some(true);
            }
        }
    }

    fn release_slot(&self, counted: bool) {
        if counted {
            self.active_runs.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Update the concurrency cap (wired from Settings) and start
    /// any queued tasks the new cap admits.
    pub fn set_max_active(self: &Arc<Self>, n: usize) {
        self.max_active.store(n, Ordering::Relaxed);
        self.pump_queue();
    }

    /// Start queued tasks (FIFO — the task list is insertion
    /// ordered) while slots are free. Called whenever a run ends or
    /// the cap changes.
    fn pump_queue(self: &Arc<Self>) {
        let queued: Vec<Arc<Task>> = {
            let tasks = self.tasks.lock().unwrap();
            tasks
                .iter()
                .filter(|t| {
                    !t.removed.load(Ordering::Relaxed)
                        && !t.pause.load(Ordering::Relaxed)
                        && *t.state.status.lock().unwrap() == Status::Queued
                })
                .cloned()
                .collect()
        };
        for t in queued {
            if !self.run(t) {
                break; // cap reached again
            }
        }
    }

    /// Start a task's run, subject to the concurrency cap (item 5).
    /// Returns true when the run started (or was already running);
    /// when no slot is free the task is parked as `Status::Queued`
    /// and false is returned — it auto-starts via `pump_queue` when
    /// a running task finishes.
    fn run(self: &Arc<Self>, task: Arc<Task>) -> bool {
        if task.running.load(Ordering::Relaxed) {
            return true;
        }
        let counted = match self.try_acquire_slot() {
            Some(c) => c,
            None => {
                *task.state.status.lock().unwrap() = Status::Queued;
                self.save_now();
                return false;
            }
        };
        if task.running.swap(true, Ordering::Relaxed) {
            // Lost a race with another starter; hand the slot back.
            self.release_slot(counted);
            return true;
        }
        let mgr = self.clone();
        self.rt.spawn(async move {
            let st = task.state.clone();
            let result = match task.kind {
                Kind::Http => mgr
                    .run_http(&task)
                    .await
                    .map(|(p, completed)| (p, completed)),
                Kind::Video => mgr.run_video(&task).await.map(|p| (p, true)),
                Kind::Torrent => mgr.run_torrent(&task).await,
            };
            task.running.store(false, Ordering::Relaxed);
            match result {
                Ok((_, false)) => {
                    // The engine stopped WITHOUT finishing (pause).
                    // If a resume raced in while the workers were
                    // winding down, it found `running` still set and
                    // could not start a new run — honour it now
                    // instead of parking the task forever (v2.1.2:
                    // "press resume and it stays at zero").
                    if !task.pause.load(Ordering::Relaxed)
                        && !task.removed.load(Ordering::Relaxed)
                    {
                        *st.status.lock().unwrap() = Status::Running;
                        mgr.save_now();
                        mgr.run(task.clone());
                    } else {
                        *st.status.lock().unwrap() = Status::Paused;
                        mgr.save_now();
                    }
                }
                Ok((mut path, true)) => {
                    if mgr.categorize.load(Ordering::Relaxed) && task.kind == Kind::Http {
                        path = categorize_file(&path);
                    }
                    // v2.4.3: the dedupe hash + record is AWAITED
                    // before the task is marked Done. It used to be a
                    // detached spawn_blocking: quitting the app in
                    // that window lost the record entirely, and its
                    // integrity check raced the Done write below
                    // (whichever store landed last won, so a flagged
                    // file could still end up shown as Done).
                    let mut integrity_failed = false;
                    if task.kind == Kind::Http && mgr.dedupe.load(Ordering::Relaxed) {
                        // Hash the finished file and record it in the
                        // dedupe index; flag an identical earlier copy.
                        let p2 = path.clone();
                        let u2 = task.url.clone();
                        let st2 = st.clone();
                        let flagged = Arc::new(AtomicBool::new(false));
                        let flagged2 = flagged.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            if let Ok(size) = std::fs::metadata(&p2).map(|m| m.len()) {
                                if let Ok(hash) = crate::dedupe::hash_file(&p2) {
                                    let mut idx = crate::dedupe::DedupeIndex::open_default();
                                    // Integrity cross-check (#5, v2.3):
                                    // this URL completed before with a
                                    // DIFFERENT hash at the SAME size —
                                    // the server changed the file (or a
                                    // mirror/resume splice corrupted
                                    // it). Flag the task instead of
                                    // silently blessing the new bytes.
                                    // The hash is NOT recorded in that
                                    // case: recording it would bless
                                    // the suspect bytes as the URL's
                                    // known-good copy.
                                    let mut mismatch = false;
                                    if let Some((prev_hash, prev_size)) =
                                        idx.hash_for_url(&u2)
                                    {
                                        if prev_size == size && prev_hash != hash {
                                            mismatch = true;
                                            *st2.error_raw.lock().unwrap() = Some(format!(
                                                "integrity: this URL previously produced sha256 {} but now produced {} at the same size",
                                                prev_hash, hash
                                            ));
                                            *st2.error.lock().unwrap() =
                                                Some(explain_error("differs from the copy"));
                                            flagged2.store(true, Ordering::Relaxed);
                                        }
                                    }
                                    if let crate::dedupe::Verdict::Duplicate {
                                        path: other, ..
                                    } = idx.check_hash(size, &hash)
                                    {
                                        if other != p2 {
                                            *st2.note.lock().unwrap() = Some(format!(
                                                "identical copy exists: {}",
                                                other.display()
                                            ));
                                        }
                                    }
                                    if !mismatch {
                                        let _ = idx.record(&hash, &p2, size, Some(&u2));
                                    }
                                }
                            }
                        })
                        .await;
                        integrity_failed = flagged.load(Ordering::Relaxed);
                    }
                    *st.path.lock().unwrap() = Some(path);
                    // completed == true: the file is whole, whatever
                    // the pause flag did in the final instant — unless
                    // the integrity cross-check just flagged it.
                    *st.status.lock().unwrap() = if integrity_failed {
                        Status::Error
                    } else {
                        Status::Done
                    };
                }
                Err(e) => {
                    if task.pause.load(Ordering::Relaxed)
                        || task.removed.load(Ordering::Relaxed)
                    {
                        *st.status.lock().unwrap() = Status::Paused;
                    } else {
                        // #20: the task shows a short human-readable
                        // explanation; the raw string stays available
                        // in the detail view (error_raw).
                        *st.error_raw.lock().unwrap() = Some(e.clone());
                        *st.error.lock().unwrap() = Some(explain_error(&e));
                        *st.status.lock().unwrap() = Status::Error;
                        if task.kind == Kind::Http {
                            mgr.maybe_auto_revive(&task);
                        }
                    }
                }
            }
            mgr.save_now();
            // Item 5: this run's slot is free again — hand it to
            // the longest-waiting queued task.
            mgr.release_slot(counted);
            mgr.pump_queue();
        });
        true
    }

    /// Auto-revive (wired setting): a failed HTTP download searches
    /// for a replacement copy once and starts it as a new task.
    fn maybe_auto_revive(self: &Arc<Self>, task: &Arc<Task>) {
        if !self.auto_revive.load(Ordering::Relaxed) {
            return;
        }
        if task.revived.swap(true, Ordering::Relaxed) {
            return;
        }
        let mgr = self.clone();
        let task = task.clone();
        self.rt.spawn(async move {
            let cands = crate::revive::revive(
                &mgr.engine,
                &task.url,
                None,
                None,
                None,
            )
            .await;
            if let Some(best) = cands.into_iter().next() {
                *task.state.note.lock().unwrap() = Some(format!(
                    "auto-revive: trying {} ({})",
                    best.url, best.source
                ));
                let nt = mgr.add_with_mirrors(
                    &best.url,
                    Kind::Http,
                    task.dir.clone(),
                    "",
                    Vec::new(),
                );
                *nt.state.note.lock().unwrap() = Some(format!(
                    "revived copy of {}",
                    task.url
                ));
            }
        });
    }

    /// Run one HTTP download. Returns the path plus whether the
    /// download actually completed (`false` = the engine stopped for
    /// a pause with work remaining) — the caller uses that to tell a
    /// finished download apart from a wound-down one, which the old
    /// code conflated (a resume racing the wind-down could park the
    /// task at "done"/paused with a partial file).
    async fn run_http(self: &Arc<Self>, task: &Arc<Task>) -> Result<(PathBuf, bool), String> {
        let st = task.state.clone();
        // Dedupe short-circuit (item 1): a URL+size match completes
        // ONLY when the existing file hash-verifies against the index
        // AND has no live resume sidecar. Size alone proves nothing —
        // the engine preallocates full-size partial files.
        // Only pay for the extra probe round-trip when this URL is
        // actually in the index (it used to probe EVERY new download
        // twice before the first byte, doubling start latency).
        let seen_before = self.dedupe.load(Ordering::Relaxed)
            && crate::dedupe::DedupeIndex::open_default()
                .hash_for_url(&task.url)
                .is_some();
        if seen_before {
            if let Ok((Some(sz), _, _)) = self.engine.probe(&task.url).await {
                let idx = crate::dedupe::DedupeIndex::open_default();
                if let crate::dedupe::Verdict::Duplicate { path, sha256 } =
                    idx.check_url(Some(&task.url), Some(sz))
                {
                    if path.exists() && !crate::engine::has_resume_sidecar(&path) {
                        let verified = tokio::task::spawn_blocking({
                            let p = path.clone();
                            move || {
                                crate::dedupe::hash_file(&p)
                                    .map(|h| h == sha256)
                                    .unwrap_or(false)
                            }
                        })
                        .await
                        .unwrap_or(false);
                        if verified {
                            st.total.store(sz, Ordering::Relaxed);
                            st.downloaded.store(sz, Ordering::Relaxed);
                            *st.note.lock().unwrap() = Some(format!(
                                "already downloaded: {}",
                                path.display()
                            ));
                            *st.status.lock().unwrap() = Status::Done;
                            return Ok((path, true));
                        }
                    }
                }
            }
        }
        let progress = Progress::new();
        // v2.4.3: surface a proxy warning (PAC detected) on the task
        // itself instead of leaving it only in the log file.
        if st.note.lock().unwrap().is_none() {
            if let Some(note) = self.engine.proxy_note() {
                *st.note.lock().unwrap() = Some(note);
            }
        }
        // v2.1.2: publish the live engine progress on the task BEFORE
        // the download starts. Snapshots (`list_tasks`) and the
        // persistence saver now sync from this handle synchronously
        // via `Task::sync_live` — replacing the detached poll task
        // that used to be the only bridge between the engine and the
        // task state (when it died or stalled, the GUI froze on stale
        // numbers while bytes kept landing on disk).
        *task.live.lock().unwrap() = Some(progress.clone());
        let mut cfg = self.config.lock().unwrap().clone();
        // Per-task Cookie/Referer (v2.4.3) override the global config.
        if task.cookie.is_some() {
            cfg.cookie = task.cookie.clone();
        }
        if task.referer.is_some() {
            cfg.referer = task.referer.clone();
        }
        let mut urls = vec![task.url.clone()];
        if self.multi_source.load(Ordering::Relaxed) {
            urls.extend(task.mirrors.iter().cloned());
        }
        let r = self
            .engine
            .download_mirrors(&urls, &task.dir, task.pause.clone(), progress.clone(), cfg)
            .await;
        // Final sync so the state holds the engine's exact terminal
        // numbers, then drop the live handle (syncs become no-ops).
        task.sync_live();
        *task.live.lock().unwrap() = None;
        match r {
            Ok(p) => {
                let completed = *progress.status.lock().unwrap() == Status::Done;
                *st.status.lock().unwrap() = if completed {
                    Status::Done
                } else {
                    Status::Paused
                };
                Ok((p, completed))
            }
            Err(e) => Err(e.to_string()),
        }
    }

    async fn run_video(self: &Arc<Self>, task: &Arc<Task>) -> Result<PathBuf, String> {
        let st = task.state.clone();
        let vp = Arc::new(VideoProgress::default());
        // #3 (v2.3): publish the live yt-dlp progress on the task —
        // snapshots copy from it synchronously in `Task::sync_live`,
        // exactly like the HTTP leg. The detached poll task that
        // used to bridge these numbers is gone.
        *task.live_video.lock().unwrap() = Some(vp.clone());
        let mut opts = self.video_opts.lock().unwrap().clone();
        if !task.quality.is_empty() {
            opts.format = task.quality.clone();
        }
        // Item 7 (v2.2): yt-dlp follows the same proxy as the HTTP
        // engine — resolved exactly the way the engine resolves it —
        // instead of silently bypassing the in-app proxy.
        let r = crate::ytdlp::download(
            &task.url,
            &task.dir,
            &opts,
            task.pause.clone(),
            vp.clone(),
            self.engine.resolved_proxy_url(),
            self.engine.client(),
        )
        .await;
        // Final sync, then drop the live handle (as run_http does).
        task.sync_live();
        *task.live_video.lock().unwrap() = None;
        match r {
            Ok(p) => {
                let sz = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                if sz > 0 {
                    st.total.store(sz, Ordering::Relaxed);
                    st.downloaded.store(sz, Ordering::Relaxed);
                } else {
                    st.downloaded.store(100, Ordering::Relaxed);
                }
                *st.status.lock().unwrap() = Status::Done;
                Ok(p)
            }
            Err(e) => Err(e.to_string()),
        }
    }

    async fn run_torrent(
        self: &Arc<Self>,
        task: &Arc<Task>,
    ) -> Result<(PathBuf, bool), String> {
        let st = task.state.clone();
        let tp = Arc::new(TorrentProgress::default());
        let opts = *self.torrent_opts.lock().unwrap();
        let job = TorrentJob::start(
            &task.url,
            &task.dir,
            opts,
            tp.clone(),
            self.engine.client(),
        )
            .await
            .map_err(|e| e.to_string())?;
        let job = Arc::new(job);
        *task.torrent_job.lock().unwrap() = Some(job.clone());
        loop {
            if task.removed.load(Ordering::Relaxed) {
                job.stop().await;
                return Err("removed".to_string());
            }
            if task.pause.load(Ordering::Relaxed) {
                // Audit fix (2026-12-07, severe): a paused torrent
                // used to keep this monitor loop — and with it the
                // task's concurrency-queue slot — alive forever, so
                // queued tasks starved behind a paused torrent. Exit
                // instead: the wrapper marks the task Paused and
                // releases the slot; resume starts a fresh run and
                // librqbit resumes from the files already on disk.
                let out = job.output_path();
                job.pause().await;
                job.stop().await;
                *task.torrent_job.lock().unwrap() = None;
                return Ok((out, false));
            }
            job.poll();
            st.total.store(*tp.total.lock().unwrap(), Ordering::Relaxed);
            st.downloaded
                .store(*tp.downloaded.lock().unwrap(), Ordering::Relaxed);
            *st.speed_bps.lock().unwrap() = *tp.speed_bps.lock().unwrap();
            st.peers.store(*tp.peers.lock().unwrap(), Ordering::Relaxed);
            *st.segments.lock().unwrap() = tp.segments.lock().unwrap().clone();
            let n = tp.name.lock().unwrap().clone();
            if !n.is_empty() {
                *st.name.lock().unwrap() = n;
            }
            if let Some(e) = job.error() {
                return Err(e);
            }
            if job.is_finished() {
                *st.status.lock().unwrap() = Status::Done;
                if !self.seed_after.load(Ordering::Relaxed) {
                    job.stop().await;
                    *task.torrent_job.lock().unwrap() = None;
                }
                return Ok((job.output_path(), true));
            }
            *st.status.lock().unwrap() = if task.pause.load(Ordering::Relaxed) {
                Status::Paused
            } else {
                Status::Running
            };
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        }
    }
}

pub fn human_bytes(n: u64) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB", "TB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} {}", n, UNITS[i])
    } else {
        format!("{:.1} {}", v, UNITS[i])
    }
}

pub fn human_speed(bps: f64) -> String {
    format!("{}/s", human_bytes(bps.max(0.0) as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_matches_video_hosts_by_host_not_substring() {
        // v2.4.3 regression: substring matching classified these as
        // "x.com" video links.
        assert_eq!(classify("https://dropbox.com/s/abc/file.zip"), Kind::Http);
        assert_eq!(classify("https://www.box.com/shared/xyz"), Kind::Http);
        assert_eq!(classify("https://firefox.com/download"), Kind::Http);
        assert_eq!(
            classify("https://example.com/?next=youtube.com/watch"),
            Kind::Http
        );
        // Real video hosts, exact and as subdomains, still classify.
        assert_eq!(classify("https://x.com/user/status/1"), Kind::Video);
        assert_eq!(classify("https://www.youtube.com/watch?v=1"), Kind::Video);
        assert_eq!(classify("https://m.tiktok.com/v/1"), Kind::Video);
        assert_eq!(classify("magnet:?xt=urn:btih:abc"), Kind::Torrent);
        assert_eq!(classify("https://example.com/f.torrent"), Kind::Torrent);
    }

    #[tokio::test]
    async fn persistence_roundtrip_restores_done_and_paused() {
        let dir = std::env::temp_dir().join(format!("rdm-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let tasks_path = dir.join("tasks.json");

        // Save phase: one completed ZIP child (no network involved).
        let rt = Handle::current();
        let mgr = Manager::new(rt.clone());
        mgr.enable_persistence(tasks_path.clone());
        let file = dir.join("done.bin");
        std::fs::write(&file, b"hello").unwrap();
        mgr.note_task_child("done.bin".into(), file.clone(), dir.clone(), 99, "done.bin".into(), "");
        mgr.save_now();
        let text = std::fs::read_to_string(&tasks_path).unwrap();
        assert!(text.contains("done.bin"));

        // Restore phase: hand-written list with a paused HTTP task whose
        // progress must come back from its .rdm.json sidecar.
        let target = dir.join("big.bin");
        std::fs::write(&target, vec![0u8; 16]).unwrap();
        std::fs::write(
            dir.join("big.bin.rdm.json"),
            r#"{"url":"https://example.com/big.bin","total":16,"chunks":[{"start":0,"end":15,"got":8}]}"#,
        )
        .unwrap();
        // JSON-escape the dir before interpolating it by hand: on
        // Windows the path contains backslashes, which are escape
        // characters in JSON — the unescaped string was invalid
        // JSON there and restore silently yielded zero tasks (the
        // first windows-latest CI run caught exactly this).
        let dir_s = dir.display().to_string().replace('\\', "\\\\");
        let json = format!(
            r#"[
              {{"id": 5, "kind": "HTTP", "url": "https://example.com/big.bin",
                "dir": "{dir}", "quality": "", "mirrors": [], "name": "big.bin",
                "status": "paused", "path": null, "total": 0, "downloaded": 0,
                "parent": null, "entry": null, "note": null, "error": null}},
              {{"id": 6, "kind": "HTTP", "url": "", "dir": "{dir}",
                "quality": "", "mirrors": [], "name": "done.bin",
                "status": "done", "path": "{dir}/done.bin", "total": 5,
                "downloaded": 5, "parent": 99, "entry": "done.bin",
                "note": null, "error": null}}
            ]"#,
            dir = dir_s
        );
        std::fs::write(&tasks_path, json).unwrap();

        let mgr2 = Manager::new(rt);
        mgr2.restore_from(&tasks_path);
        let tasks = mgr2.tasks.lock().unwrap();
        assert_eq!(tasks.len(), 2);
        let child = tasks.iter().find(|t| t.parent == Some(99)).unwrap();
        assert_eq!(*child.state.status.lock().unwrap(), Status::Done);
        let http = tasks.iter().find(|t| t.url.contains("big.bin")).unwrap();
        assert_eq!(*http.state.status.lock().unwrap(), Status::Paused);
        assert_eq!(http.state.total.load(Ordering::Relaxed), 16);
        assert_eq!(http.state.downloaded.load(Ordering::Relaxed), 8);
        drop(tasks);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
