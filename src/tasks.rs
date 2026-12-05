//! Task manager shared by the GUI and (indirectly) the CLI: unified state
//! for HTTP / video / torrent downloads, link classification, categorizing.

use crate::engine::{Engine, EngineConfig, Progress, Status};
use crate::torrent::TorrentProgress;
use crate::ytdlp::VideoProgress;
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
    if VIDEO_HOSTS.iter().any(|h| u.contains(h)) {
        return Kind::Video;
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
            path: Mutex::new(None),
            workers: AtomicUsize::new(0),
            segments: Mutex::new(Vec::new()),
            mirrors_used: AtomicUsize::new(1),
            lazy_kills: AtomicUsize::new(0),
            note: Mutex::new(None),
        })
    }
    pub fn pct(&self) -> f64 {
        let t = self.total.load(Ordering::Relaxed);
        if t == 0 {
            0.0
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
}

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
        }
    }
    path.to_path_buf()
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
        })
    }

    pub fn engine(&self) -> Arc<Engine> {
        self.engine.clone()
    }

    pub fn handle(&self) -> Handle {
        self.rt.clone()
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
        let name = match kind {
            Kind::Http => crate::engine::filename_from_url(url),
            Kind::Video => url.to_string(),
            Kind::Torrent => "torrent".to_string(),
        };
        let task = Arc::new(Task {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            kind,
            url: url.to_string(),
            dir,
            quality: quality.to_string(),
            mirrors,
            state: TaskState::new(name),
            pause: Arc::new(AtomicBool::new(false)),
        });
        self.tasks.lock().unwrap().push(task.clone());
        self.run(task.clone());
        task
    }

    /// Register an already-finished local file as a completed task
    /// (used for selective ZIP extraction results).
    pub fn note_task(self: &Arc<Self>, name: String, path: PathBuf, dir: PathBuf) -> Arc<Task> {
        let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let task = Arc::new(Task {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            kind: Kind::Http,
            url: String::new(),
            dir,
            quality: String::new(),
            mirrors: Vec::new(),
            state: TaskState::new(name),
            pause: Arc::new(AtomicBool::new(false)),
        });
        task.state.total.store(size, Ordering::Relaxed);
        task.state.downloaded.store(size, Ordering::Relaxed);
        *task.state.status.lock().unwrap() = Status::Done;
        *task.state.path.lock().unwrap() = Some(path);
        self.tasks.lock().unwrap().push(task.clone());
        task
    }

    pub fn resume(self: &Arc<Self>, task: &Arc<Task>) {
        task.pause.store(false, Ordering::Relaxed);
        *task.state.status.lock().unwrap() = Status::Running;
        *task.state.error.lock().unwrap() = None;
        self.run(task.clone());
    }

    pub fn remove(self: &Arc<Self>, id: u64) {
        let mut tasks = self.tasks.lock().unwrap();
        if let Some(t) = tasks.iter().find(|t| t.id == id) {
            t.pause.store(true, Ordering::Relaxed);
        }
        tasks.retain(|t| t.id != id);
    }

    fn run(self: &Arc<Self>, task: Arc<Task>) {
        let mgr = self.clone();
        self.rt.spawn(async move {
            let st = task.state.clone();
            let result = match task.kind {
                Kind::Http => {
                    // Dedupe short-circuit: this URL (with this size) was
                    // downloaded before and the file is still on disk —
                    // reuse it instead of spending bandwidth again.
                    let dup_path: Option<PathBuf> = {
                        let mut found = None;
                        if mgr.dedupe.load(Ordering::Relaxed) {
                        if let Ok((Some(sz), _, _)) = mgr.engine.probe(&task.url).await {
                            let idx = crate::dedupe::DedupeIndex::open_default();
                            if let crate::dedupe::Verdict::Duplicate { path, .. } =
                                idx.check_url(Some(&task.url), Some(sz))
                            {
                                if path.exists() {
                                    st.total.store(sz, Ordering::Relaxed);
                                    st.downloaded.store(sz, Ordering::Relaxed);
                                    *st.note.lock().unwrap() = Some(format!(
                                        "already downloaded: {}",
                                        path.display()
                                    ));
                                    found = Some(path);
                                }
                            }
                        }
                        }
                        found
                    };
                    if let Some(p) = dup_path {
                        *st.status.lock().unwrap() = Status::Done;
                        Ok(p)
                    } else {
                    let progress = Progress::new();
                    let poll = {
                        let progress = progress.clone();
                        let st = st.clone();
                        tokio::spawn(async move {
                            loop {
                                st.total
                                    .store(progress.total(), Ordering::Relaxed);
                                st.downloaded.store(
                                    progress.downloaded.load(Ordering::Relaxed),
                                    Ordering::Relaxed,
                                );
                                *st.speed_bps.lock().unwrap() = progress.speed_bps();
                                st.workers
                                    .store(progress.workers.load(Ordering::Relaxed), Ordering::Relaxed);
                                st.mirrors_used.store(
                                    progress.mirrors.load(Ordering::Relaxed),
                                    Ordering::Relaxed,
                                );
                                st.lazy_kills.store(
                                    progress.lazy_kills.load(Ordering::Relaxed),
                                    Ordering::Relaxed,
                                );
                                *st.segments.lock().unwrap() =
                                    progress.segments.lock().unwrap().clone();
                                let s = *progress.status.lock().unwrap();
                                *st.status.lock().unwrap() = s;
                                if matches!(s, Status::Done | Status::Error | Status::Paused) {
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                            }
                        })
                    };
                    let cfg = *mgr.config.lock().unwrap();
                    let mut urls = vec![task.url.clone()];
                    if mgr.multi_source.load(Ordering::Relaxed) {
                        urls.extend(task.mirrors.iter().cloned());
                    }
                    let r = mgr
                        .engine
                        .download_mirrors(
                            &urls,
                            &task.dir,
                            task.pause.clone(),
                            progress.clone(),
                            cfg,
                        )
                        .await;
                    let _ = poll.await;
                    match r {
                        Ok(p) => {
                            *st.status.lock().unwrap() =
                                if task.pause.load(Ordering::Relaxed) {
                                    Status::Paused
                                } else {
                                    Status::Done
                                };
                            Ok(p)
                        }
                        Err(e) => Err(e.to_string()),
                    }
                    }
                }
                Kind::Video => {
                    let vp = Arc::new(VideoProgress::default());
                    st.total.store(100, Ordering::Relaxed);
                    let poll = {
                        let vp = vp.clone();
                        let st = st.clone();
                        tokio::spawn(async move {
                            loop {
                                let pct = *vp.pct.lock().unwrap();
                                st.downloaded.store(pct as u64, Ordering::Relaxed);
                                if let Some(t) = {
                                    let t = vp.title.lock().unwrap();
                                    if t.is_empty() { None } else { Some(t.clone()) }
                                } {
                                    *st.name.lock().unwrap() = t;
                                }
                                if pct >= 100.0 {
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                            }
                        })
                    };
                    let r = crate::ytdlp::download(&task.url, &task.dir, &task.quality, vp).await;
                    let _ = poll.await;
                    match r {
                        Ok(p) => {
                            st.downloaded.store(100, Ordering::Relaxed);
                            *st.status.lock().unwrap() = Status::Done;
                            Ok(p)
                        }
                        Err(e) => Err(e.to_string()),
                    }
                }
                Kind::Torrent => {
                    let tp = Arc::new(TorrentProgress::default());
                    let poll = {
                        let tp = tp.clone();
                        let st = st.clone();
                        tokio::spawn(async move {
                            loop {
                                st.total.store(*tp.total.lock().unwrap(), Ordering::Relaxed);
                                st.downloaded
                                    .store(*tp.downloaded.lock().unwrap(), Ordering::Relaxed);
                                let n = tp.name.lock().unwrap().clone();
                                if !n.is_empty() {
                                    *st.name.lock().unwrap() = n;
                                }
                                if *tp.finished.lock().unwrap() {
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                            }
                        })
                    };
                    let r = crate::torrent::download(
                        &task.url,
                        &task.dir,
                        task.pause.clone(),
                        tp.clone(),
                    )
                    .await;
                    let _ = poll.await;
                    match r {
                        Ok(p) => {
                            *st.status.lock().unwrap() = Status::Done;
                            Ok(p)
                        }
                        Err(e) => Err(e.to_string()),
                    }
                }
            };
            match result {
                Ok(mut path) => {
                    if mgr.categorize.load(Ordering::Relaxed) && task.kind == Kind::Http {
                        path = categorize_file(&path);
                    }
                    if task.kind == Kind::Http && mgr.dedupe.load(Ordering::Relaxed) {
                        // Hash the finished file and record it in the
                        // dedupe index; flag an identical earlier copy.
                        let p2 = path.clone();
                        let u2 = task.url.clone();
                        let st2 = st.clone();
                        tokio::task::spawn_blocking(move || {
                            if let Ok(size) = std::fs::metadata(&p2).map(|m| m.len()) {
                                if let Ok(hash) = crate::dedupe::hash_file(&p2) {
                                    let mut idx = crate::dedupe::DedupeIndex::open_default();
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
                                    let _ = idx.record(&hash, &p2, size, Some(&u2));
                                }
                            }
                        });
                    }
                    *st.path.lock().unwrap() = Some(path);
                    if *st.status.lock().unwrap() != Status::Paused {
                        *st.status.lock().unwrap() = Status::Done;
                    }
                }
                Err(e) => {
                    if task.pause.load(Ordering::Relaxed) {
                        *st.status.lock().unwrap() = Status::Paused;
                    } else {
                        *st.error.lock().unwrap() = Some(e);
                        *st.status.lock().unwrap() = Status::Error;
                    }
                }
            }
        });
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
