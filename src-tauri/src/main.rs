//! RDM desktop app (Tauri v2 shell).
//!
//! The frontend is the approved HTML design (`../ui/index.html`);
//! this file is only a bridge: it exposes the existing `rdm` library
//! (engine + `Manager`) as Tauri commands. No download logic lives
//! here — classification, dedupe, mirrors, the lazy killer, SSD mode
//! and friends all stay in the library, configured through
//! `rdm::settings::Settings` exactly as the retired egui GUI did.

// Release Windows builds use the GUI subsystem (no console window).
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use rdm::engine::Status;
use rdm::settings::Settings;
use rdm::tasks::{classify, Kind, Manager, Task};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

struct AppState {
    manager: Arc<Manager>,
    settings: Mutex<Settings>,
    settings_path: PathBuf,
}

// ---------------------------------------------------------------------------
// Snapshots (library state -> JSON for the frontend)
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct TaskSnapshot {
    id: u64,
    name: String,
    /// "http" | "video" | "torrent"
    kind: String,
    url: String,
    /// Folder the download was started in.
    dir: String,
    /// Final file path once known.
    path: Option<String>,
    /// "running" | "paused" | "done" | "error"
    state: String,
    error: Option<String>,
    /// Raw error string behind the friendly `error` (#20, v2.3).
    error_raw: Option<String>,
    total: u64,
    downloaded: u64,
    pct: f64,
    speed_bps: f64,
    eta_secs: Option<f64>,
    connections: usize,
    segments: Vec<f32>,
    mirrors_used: usize,
    lazy_kills: usize,
    note: Option<String>,
    /// Parent archive task id (selective-ZIP children only).
    parent: Option<u64>,
    /// Archive entry name (selective-ZIP children only).
    entry: Option<String>,
    /// Connected peers (torrent only).
    peers: usize,
}

fn snapshot(task: &Arc<Task>) -> TaskSnapshot {
    // v2.1.2: pull the running HTTP job's live engine progress into
    // the task state first, so every snapshot shows current bytes /
    // speed / chunk states — never a stale copy.
    task.sync_live();
    let st = &task.state;
    let total = st.total.load(Ordering::Relaxed);
    let downloaded = st.downloaded.load(Ordering::Relaxed);
    let speed = *st.speed_bps.lock().unwrap();
    let eta_secs = if speed > 1.0 && total > downloaded {
        Some((total - downloaded) as f64 / speed)
    } else {
        None
    };
    TaskSnapshot {
        id: task.id,
        name: st.name.lock().unwrap().clone(),
        kind: match task.kind {
            Kind::Http => "http",
            Kind::Video => "video",
            Kind::Torrent => "torrent",
        }
        .to_string(),
        url: task.url.clone(),
        dir: task.dir.display().to_string(),
        path: st
            .path
            .lock()
            .unwrap()
            .as_ref()
            .map(|p| p.display().to_string()),
        state: match *st.status.lock().unwrap() {
            Status::Running => "running",
            Status::Paused => "paused",
            Status::Done => "done",
            Status::Error => "error",
            Status::Queued => "queued",
        }
        .to_string(),
        error: st.error.lock().unwrap().clone(),
        error_raw: st.error_raw.lock().unwrap().clone(),
        total,
        downloaded,
        pct: st.pct(),
        speed_bps: speed,
        eta_secs,
        connections: st.workers.load(Ordering::Relaxed),
        segments: st.segments.lock().unwrap().clone(),
        mirrors_used: st.mirrors_used.load(Ordering::Relaxed),
        lazy_kills: st.lazy_kills.load(Ordering::Relaxed),
        note: st.note.lock().unwrap().clone(),
        parent: task.parent,
        entry: task.entry.clone(),
        peers: st.peers.load(Ordering::Relaxed),
    }
}

fn find_task(state: &AppState, id: u64) -> Option<Arc<Task>> {
    state
        .manager
        .tasks
        .lock()
        .unwrap()
        .iter()
        .find(|t| t.id == id)
        .cloned()
}

// ---------------------------------------------------------------------------
// Task commands
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default)]
struct AddOpts {
    quality: Option<String>,
    mirrors: Vec<String>,
    dir: Option<String>,
    /// Per-task Cookie header (v2.4.3, old audit #11).
    cookie: Option<String>,
    /// Per-task Referer header (v2.4.3, old audit #11).
    referer: Option<String>,
}

/// Add a download. Classification matches the CLI: magnet/.torrent ->
/// torrent, known video hosts -> yt-dlp, everything else -> HTTP
/// (ZIP URLs are routed by the frontend through `zip_list`/`zip_get`
/// for the selective flow, with this command as the whole-file
/// fallback).
#[tauri::command]
fn add_task(state: tauri::State<AppState>, url: String, opts: Option<AddOpts>) -> TaskSnapshot {
    let opts = opts.unwrap_or_default();
    let (dir, quality) = {
        let s = state.settings.lock().unwrap();
        (
            opts.dir
                .map(PathBuf::from)
                .unwrap_or_else(|| s.download_dir_path()),
            opts.quality.unwrap_or_else(|| s.quality.clone()),
        )
    };
    let kind = classify(&url);
    let task = state.manager.add_with_options(
        &url,
        kind,
        dir,
        &quality,
        opts.mirrors,
        opts.cookie,
        opts.referer,
    );
    snapshot(&task)
}

#[tauri::command]
fn pause_task(state: tauri::State<AppState>, id: u64) -> bool {
    match find_task(&state, id) {
        Some(t) => {
            // Manager::pause flips the flag (HTTP/video workers wind
            // down within ~500 ms thanks to sliced I/O) and pauses the
            // live torrent session for torrent tasks.
            state.manager.pause(&t);
            true
        }
        None => false,
    }
}

#[tauri::command]
fn resume_task(state: tauri::State<AppState>, id: u64) -> bool {
    match find_task(&state, id) {
        Some(t) => {
            state.manager.resume(&t);
            true
        }
        None => false,
    }
}

#[tauri::command]
fn remove_task(state: tauri::State<AppState>, id: u64) {
    state.manager.remove(id);
}

#[tauri::command]
fn list_tasks(state: tauri::State<AppState>) -> Vec<TaskSnapshot> {
    state
        .manager
        .tasks
        .lock()
        .unwrap()
        .iter()
        .map(snapshot)
        .collect()
}

// ---------------------------------------------------------------------------
// ZIP selective download
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct ZipEntryDto {
    name: String,
    method: u16,
    compressed_size: u64,
    uncompressed_size: u64,
    is_dir: bool,
}

#[tauri::command]
async fn zip_list(
    state: tauri::State<'_, AppState>,
    url: String,
) -> Result<Vec<ZipEntryDto>, String> {
    let engine = state.manager.engine();
    let entries = rdm::zipview::list(&engine, &url)
        .await
        .map_err(|e| e.to_string())?;
    Ok(entries
        .iter()
        .map(|e| ZipEntryDto {
            name: e.name.clone(),
            method: e.method,
            compressed_size: e.compressed_size,
            uncompressed_size: e.uncompressed_size,
            is_dir: e.is_dir(),
        })
        .collect())
}

/// Extract one entry of a remote ZIP (range requests only) and
/// register the result as a completed task under its parent archive
/// task. A repeated call for the same (parent, entry) returns the
/// existing child's path instead of extracting a duplicate (item 12).
#[tauri::command]
async fn zip_get(
    state: tauri::State<'_, AppState>,
    url: String,
    entry: String,
    dest_dir: Option<String>,
    parent: Option<u64>,
) -> Result<String, String> {
    if let Some(pid) = parent {
        if let Some(child) = state.manager.find_child(pid, &entry) {
            if let Some(p) = child.state.path.lock().unwrap().clone() {
                if p.exists() {
                    return Ok(p.display().to_string());
                }
            }
        }
    } else if let Some(child) = state.manager.find_child_by_url(&url, &entry) {
        if let Some(p) = child.state.path.lock().unwrap().clone() {
            if p.exists() {
                return Ok(p.display().to_string());
            }
        }
    }
    let engine = state.manager.engine();
    let dir = dest_dir.map(PathBuf::from).unwrap_or_else(|| {
        state.settings.lock().unwrap().download_dir_path()
    });
    let path = rdm::zipview::extract_by_name(&engine, &url, &entry, &dir)
        .await
        .map_err(|e| e.to_string())?;
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| entry.clone());
    match parent {
        Some(pid) => {
            state
                .manager
                .note_task_child(name, path.clone(), dir, pid, entry, &url);
        }
        None => {
            // No parent task exists for this archive: parent id 0 is
            // never a real task (ids start at 1), and the archive URL
            // stored on the child keeps (url, entry) dedupe working.
            state
                .manager
                .note_task_child(name, path.clone(), dir, 0, entry, &url);
        }
    }
    Ok(path.display().to_string())
}

// ---------------------------------------------------------------------------
// Dead-link revival
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct CandidateDto {
    url: String,
    source: String,
    note: String,
    score: i64,
}

#[tauri::command]
async fn revive(
    state: tauri::State<'_, AppState>,
    url: String,
) -> Result<Vec<CandidateDto>, String> {
    let engine = state.manager.engine();
    let name = rdm::engine::filename_from_url(&url);
    let cands = rdm::revive::revive(&engine, &url, Some(&name), None, None).await;
    Ok(cands
        .iter()
        .map(|c| CandidateDto {
            url: c.url.clone(),
            source: c.source.clone(),
            note: c.note.clone(),
            score: c.score,
        })
        .collect())
}

/// Start downloading from a revival candidate. v2.4.3 (critical
/// audit #3): the candidate is the PRIMARY URL — the old code passed
/// the DEAD url as primary and the live candidate as a "mirror",
/// so the engine probed the dead origin first, named the file from
/// it, owned the resume state by it, and discarded the candidate
/// whenever the dead origin's probe failed outright.
#[tauri::command]
fn start_revived(
    state: tauri::State<AppState>,
    url: String,
    candidate: String,
) -> TaskSnapshot {
    let (dir, quality) = {
        let s = state.settings.lock().unwrap();
        (s.download_dir_path(), s.quality.clone())
    };
    let task = state
        .manager
        .add_with_mirrors(&candidate, Kind::Http, dir, &quality, vec![]);
    *task.state.note.lock().unwrap() = Some(format!("revived copy of {}", url));
    snapshot(&task)
}

// ---------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------

#[tauri::command]
fn get_settings(state: tauri::State<AppState>) -> Settings {
    state.settings.lock().unwrap().clone()
}

#[tauri::command]
fn save_settings(state: tauri::State<AppState>, settings: Settings) -> Result<(), String> {
    // Persist FIRST, then push into the engine and swap the in-memory
    // copy (audit 2026-12-07): applying first meant a failed save left
    // the running engine on the new values while the file and UI kept
    // the old ones until a restart silently flipped behaviour.
    settings
        .save_to(&state.settings_path)
        .map_err(|e| e.to_string())?;
    settings.apply(&state.manager);
    *state.settings.lock().unwrap() = settings;
    Ok(())
}

#[tauri::command]
fn default_settings() -> Settings {
    Settings::default()
}

// ---------------------------------------------------------------------------
// Misc
// ---------------------------------------------------------------------------

/// Native folder picker (item 3): returns the chosen folder path, or
/// None when the user cancels.
#[tauri::command]
async fn pick_folder() -> Option<String> {
    rfd::AsyncFileDialog::new()
        .pick_folder()
        .await
        .map(|h| h.path().display().to_string())
}

/// Current clipboard text (item 5): the frontend polls this when the
/// clipboard-watch setting is on and offers to download new links —
/// it never auto-starts anything.
#[tauri::command]
fn clipboard_text() -> Result<String, String> {
    let mut cb = arboard::Clipboard::new().map_err(|e| e.to_string())?;
    cb.get_text().map_err(|e| e.to_string())
}

/// Connection troubleshooter (v2.5): probe a URL through the
/// direct / system-proxy / manual-proxy matrix and report each
/// attempt in plain Persian, ready to copy-paste back for support.
#[tauri::command]
async fn troubleshoot(
    state: tauri::State<'_, AppState>,
    url: String,
) -> Result<Vec<rdm::engine::ProbeAttempt>, String> {
    let proxy = {
        let s = state.settings.lock().unwrap();
        (
            s.proxy_mode.clone(),
            s.proxy_addr.clone(),
            s.proxy_bypass.clone(),
        )
    };
    Ok(state.manager.engine().troubleshoot(&url, &proxy).await)
}

/// Fresh link for a partial download (v2.5): validate the new URL
/// against the task's resume sidecar and swap it in only when it
/// provably serves the same file.
#[tauri::command]
async fn change_task_url(
    state: tauri::State<'_, AppState>,
    id: u64,
    new_url: String,
) -> Result<TaskSnapshot, String> {
    let task = find_task(&state, id).ok_or_else(|| "task not found".to_string())?;
    let swapped = state.manager.change_task_url(&task, &new_url).await?;
    Ok(snapshot(&swapped))
}

/// Copy text to the clipboard natively (v2.4.3): the frontend used
/// `navigator.clipboard`, which the Tauri webview denies without a
/// permission grant in some configurations, so "copy link" could
/// silently do nothing.
#[tauri::command]
fn copy_text(text: String) -> Result<(), String> {
    let mut cb = arboard::Clipboard::new().map_err(|e| e.to_string())?;
    cb.set_text(text).map_err(|e| e.to_string())
}

/// Export the settings JSON through a native save dialog (v2.4.3):
/// the frontend used to trigger a Blob download, which lands in the
/// webview's download machinery (or nowhere) instead of asking the
/// user where the file should go. Returns false on cancel.
#[tauri::command]
async fn export_settings(json: String) -> Result<bool, String> {
    let picked = rfd::AsyncFileDialog::new()
        .set_file_name("rdm-settings.json")
        .add_filter("JSON", &["json"])
        .save_file()
        .await;
    match picked {
        Some(handle) => {
            std::fs::write(handle.path(), json).map_err(|e| e.to_string())?;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// SHA-256 of a local file (detail-page verify button): lets the user
/// confirm a finished download's integrity against a known hash.
#[tauri::command]
async fn hash_file(path: String) -> Result<String, String> {
    tokio::task::spawn_blocking(move || rdm::dedupe::hash_file(std::path::Path::new(&path)))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
}

/// Open a file's folder (or the folder itself) in the OS file
/// manager — same per-OS behaviour as the egui GUI.
#[tauri::command]
fn open_folder(path: String) -> Result<(), String> {
    let p = PathBuf::from(&path);
    let dir = if p.is_dir() {
        p
    } else {
        p.parent().map(|x| x.to_path_buf()).unwrap_or_default()
    };
    #[cfg(target_os = "windows")]
    let prog = "explorer";
    #[cfg(target_os = "macos")]
    let prog = "open";
    #[cfg(all(unix, not(target_os = "macos")))]
    let prog = "xdg-open";
    std::process::Command::new(prog)
        .arg(&dir)
        .spawn()
        .map_err(|e| e.to_string())?;
    Ok(())
}

#[derive(Serialize)]
struct AppStats {
    ram_mb: Option<f64>,
}

#[tauri::command]
fn app_stats() -> AppStats {
    AppStats { ram_mb: rss_mb() }
}

#[cfg(target_os = "linux")]
fn rss_mb() -> Option<f64> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest.trim().trim_end_matches(" kB").trim().parse().ok()?;
            return Some(kb / 1024.0);
        }
    }
    None
}

#[cfg(target_os = "windows")]
fn rss_mb() -> Option<f64> {
    // K32GetProcessMemoryInfo from kernel32 — no extra dependency,
    // mirroring diag.rs's extern-"system" style.
    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }
    extern "system" {
        fn GetCurrentProcess() -> *mut std::ffi::c_void;
        fn K32GetProcessMemoryInfo(
            process: *mut std::ffi::c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }
    let mut counters = ProcessMemoryCounters {
        cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
        page_fault_count: 0,
        peak_working_set_size: 0,
        working_set_size: 0,
        quota_peak_paged_pool_usage: 0,
        quota_paged_pool_usage: 0,
        quota_peak_non_paged_pool_usage: 0,
        quota_non_paged_pool_usage: 0,
        pagefile_usage: 0,
        peak_pagefile_usage: 0,
    };
    let ok = unsafe {
        K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, counters.cb)
    };
    if ok != 0 {
        Some(counters.working_set_size as f64 / 1_048_576.0)
    } else {
        None
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn rss_mb() -> Option<f64> {
    None
}

// ---------------------------------------------------------------------------

fn main() {
    rdm::diag::install_panic_hook();
    rdm::diag::log("startup: rdm-tauri (Tauri shell)");

    // The Manager drives downloads on its own tokio runtime; keep the
    // runtime alive for the whole app lifetime (main blocks in
    // `run()` until the window closes).
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let manager = Manager::new(rt.handle().clone());

    let settings_path = rdm::settings::config_path();
    let settings = Settings::load_from(&settings_path);
    settings.apply(&manager);
    rdm::diag::log(&format!(
        "settings loaded from {}",
        settings_path.display()
    ));

    // Item 15: restore the previous session's tasks, then persist on
    // every change (tasks.json sits next to settings.json).
    let tasks_path = settings_path
        .parent()
        .map(|p| p.join("tasks.json"))
        .unwrap_or_else(|| PathBuf::from("tasks.json"));
    manager.restore_from(&tasks_path);
    manager.enable_persistence(tasks_path);

    let state = AppState {
        manager,
        settings: Mutex::new(settings),
        settings_path,
    };

    let builder = tauri::Builder::default()
        // v2.4.3: single instance — a second launch focuses the
        // running window instead of starting a rival process whose
        // Manager would fight over tasks.json, sidecars and ports.
        .plugin(tauri_plugin_single_instance::init(|app, _args, _cwd| {
            use tauri::Manager as _;
            if let Some(w) = app.get_webview_window("main") {
                let _ = w.unminimize();
                let _ = w.set_focus();
            }
        }))
        .manage(state)
        .on_window_event(|window, event| {
            // Graceful shutdown (v2.4.3): when the window closes,
            // pause live work and flush the task list first, so the
            // next launch restores an honest state instead of
            // whatever the periodic saver last happened to write.
            if let tauri::WindowEvent::CloseRequested { .. } = event {
                use tauri::Manager as _;
                let state = window.state::<AppState>();
                let tasks: Vec<Arc<Task>> =
                    state.manager.tasks.lock().unwrap().clone();
                for t in &tasks {
                    if *t.state.status.lock().unwrap() == Status::Running {
                        state.manager.pause(t);
                    }
                }
                state.manager.save_now();
            }
        })
        .invoke_handler(tauri::generate_handler![
            add_task,
            pause_task,
            resume_task,
            remove_task,
            list_tasks,
            zip_list,
            zip_get,
            revive,
            start_revived,
            get_settings,
            save_settings,
            default_settings,
            open_folder,
            app_stats,
            pick_folder,
            clipboard_text,
            copy_text,
            export_settings,
            troubleshoot,
            change_task_url,
            hash_file,
        ]);
    if let Err(e) = builder.run(tauri::generate_context!()) {
        // v2.4.3: a bare expect() panic gave the user a silent death
        // (release builds have no console); show the error properly.
        rdm::diag::show_error_box(
            "RDM failed to start",
            &format!("RDM could not start:\n\n{}", e),
        );
    }
}
