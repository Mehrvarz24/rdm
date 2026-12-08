//! rdm-cli — terminal frontend for the RDM library.
//!
//! (The desktop GUI is the Tauri app in `src-tauri/`; the egui shell
//! that used to share this entry point was retired in v2.0 — see
//! BUILD_NOTES.md.)

use rdm::engine::{Engine, EngineConfig, Progress, Status};
use rdm::tasks::{classify, human_bytes, human_speed, Kind};
use rdm::{dedupe, diag, revive, torrent, ytdlp, zipview};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn peak_rss_mb() -> Option<f64> {
    // Linux: VmHWM in /proc/self/status is the peak resident set size.
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kb: f64 = rest.trim().trim_end_matches(" kB").trim().parse().ok()?;
            return Some(kb / 1024.0);
        }
    }
    None
}

/// Take the value of a `--option value` pair. A trailing option with
/// no value used to panic on an out-of-bounds index (exit 101 —
/// audit 2026-12-07, reproduced with `--mirror`); now it prints the
/// usage line and exits with code 2 like every other CLI misuse.
fn take_value(args: &[String], i: &mut usize, opt: &str) -> String {
    *i += 1;
    match args.get(*i) {
        Some(v) => v.clone(),
        None => {
            eprintln!("option {} needs a value", opt);
            eprintln!("usage: rdm download <url> [-d dir] [--kind http|video|torrent] [--quality best|1080|720|480|audio] [--ssd] [--mirror <url>]...");
            std::process::exit(2);
        }
    }
}

fn print_summary(kind: Kind, bytes: u64, secs: f64) {
    println!("\n—— Summary ——");
    println!("Type:        {}", kind.label());
    println!("Downloaded:  {}", human_bytes(bytes));
    println!("Time:        {:.1}s", secs);
    if secs > 0.0 {
        println!("Avg speed:   {}", human_speed(bytes as f64 / secs));
    }
    if let Some(mb) = peak_rss_mb() {
        println!("Peak RAM:    {:.1} MB (this process)", mb);
    }
}

struct DownloadOpts {
    ssd: bool,
    mirrors: Vec<String>,
}

async fn cli_download(
    url: &str,
    kind: Kind,
    dir: &PathBuf,
    quality: &str,
    opts: &DownloadOpts,
) {
    let started = std::time::Instant::now();
    match kind {
        Kind::Http => {
            let engine = Engine::new().expect("engine");
            // Duplicate check before spending any bandwidth: if this URL
            // (with this size) was downloaded before and the file is
            // still on disk, keep the existing copy.
            let mut index = dedupe::DedupeIndex::open_default();
            if let Ok((size, _, _)) = engine.probe(url).await {
                if let dedupe::Verdict::Duplicate { path, sha256 } =
                    index.check_url(Some(url), size)
                {
                    // Item 1: a file with a live resume sidecar is a
                    // partial download, never a duplicate — and the
                    // verdict only counts after hash verification.
                    if path.exists()
                        && !rdm::engine::has_resume_sidecar(&path)
                        && dedupe::hash_file(&path).map(|h| h == sha256).unwrap_or(false)
                    {
                        println!(
                            "Already downloaded (duplicate): {}",
                            path.display()
                        );
                        println!("Delete it or use another folder if you really want a second copy.");
                        return;
                    }
                }
            }
            let progress = Progress::new();
            let pause = Arc::new(AtomicBool::new(false));
            let p2 = progress.clone();
            let printer = tokio::spawn(async move {
                loop {
                    let s = *p2.status.lock().unwrap();
                    // -1 = indeterminate (server never told us the
                    // size); print "?" instead of a fake percentage.
                    let pct = p2.pct();
                    let pct_s = if pct < 0.0 {
                        "?".to_string()
                    } else {
                        format!("{:.1}%", pct)
                    };
                    eprint!(
                        "\r{}  {} / {}  {}  ({} conn)   ",
                        pct_s,
                        human_bytes(p2.downloaded.load(Ordering::Relaxed)),
                        human_bytes(p2.total()),
                        human_speed(p2.speed_bps()),
                        p2.workers.load(Ordering::Relaxed)
                    );
                    if matches!(s, Status::Done | Status::Error) {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
            });
            let cfg = EngineConfig {
                ssd_mode: opts.ssd,
                ..EngineConfig::default()
            };
            let mut urls = vec![url.to_string()];
            urls.extend(opts.mirrors.iter().cloned());
            match engine
                .download_mirrors(&urls, dir, pause, progress.clone(), cfg)
                .await
            {
                Ok(path) => {
                    let _ = printer.await;
                    println!("\nSaved: {}", path.display());
                    let kills = progress.lazy_kills.load(Ordering::Relaxed);
                    if kills > 0 {
                        println!("Lazy connections killed & respawned: {}", kills);
                    }
                    let mirrors = progress.mirrors.load(Ordering::Relaxed);
                    if mirrors > 1 {
                        println!("Mirrors used: {}", mirrors);
                    }
                    // Record in the dedupe index (and spot a duplicate of
                    // a file we already had under another name/URL).
                    if let Ok(hash) = dedupe::hash_file(&path) {
                        let size = progress.downloaded.load(Ordering::Relaxed);
                        if let dedupe::Verdict::Duplicate { path: old, .. } =
                            index.check_hash(size, &hash)
                        {
                            if old != path {
                                println!(
                                    "Note: identical file already existed at {}",
                                    old.display()
                                );
                            }
                        }
                        let _ = index.record(&hash, &path, size, Some(url));
                    }
                    print_summary(
                        kind,
                        progress.downloaded.load(Ordering::Relaxed),
                        started.elapsed().as_secs_f64(),
                    );
                }
                Err(e) => {
                    // Abort, don't await: the video/torrent printers
                    // only stop on success (100% / finished), so
                    // awaiting one on the error path hung the CLI
                    // forever and the error was never printed
                    // (audit 2026-12-07).
                    printer.abort();
                    eprintln!("\nError: {}", e);
                    std::process::exit(1);
                }
            }
        }
        Kind::Video => {
            let vp = Arc::new(ytdlp::VideoProgress::default());
            let v2 = vp.clone();
            let printer = tokio::spawn(async move {
                loop {
                    let pct = *v2.pct.lock().unwrap();
                    eprint!("\r{:.1}%  {}   ", pct, v2.speed.lock().unwrap());
                    if pct >= 100.0 {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                }
            });
            let vopts = ytdlp::VideoOptions {
                format: quality.to_string(),
                ..Default::default()
            };
            match ytdlp::download(
                url,
                dir,
                &vopts,
                Arc::new(AtomicBool::new(false)),
                vp,
                // Same proxy resolution the CLI's HTTP engine uses
                // (system/env mode; the CLI applies no settings).
                Engine::new()
                    .ok()
                    .and_then(|e| e.resolved_proxy_url()),
                Engine::new()
                    .map(|e| e.client())
                    .unwrap_or_else(|_| reqwest::Client::new()),
            )
            .await
            {
                Ok(path) => {
                    let _ = printer.await;
                    let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
                    println!("\nSaved: {}", path.display());
                    print_summary(kind, size, started.elapsed().as_secs_f64());
                }
                Err(e) => {
                    // Abort, don't await: the video/torrent printers
                    // only stop on success (100% / finished), so
                    // awaiting one on the error path hung the CLI
                    // forever and the error was never printed
                    // (audit 2026-12-07).
                    printer.abort();
                    eprintln!("\nError: {}", e);
                    std::process::exit(1);
                }
            }
        }
        Kind::Torrent => {
            let tp = Arc::new(torrent::TorrentProgress::default());
            let t2 = tp.clone();
            let printer = tokio::spawn(async move {
                loop {
                    let (t, d) = (
                        *t2.total.lock().unwrap(),
                        *t2.downloaded.lock().unwrap(),
                    );
                    let pct = if t > 0 { d as f64 * 100.0 / t as f64 } else { 0.0 };
                    eprint!(
                        "\r{:.1}%  {} / {}   ",
                        pct,
                        human_bytes(d),
                        human_bytes(t)
                    );
                    if *t2.finished.lock().unwrap() {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                }
            });
            let pause = Arc::new(AtomicBool::new(false));
            match torrent::download(url, dir, pause, tp.clone()).await {
                Ok(path) => {
                    let _ = printer.await;
                    println!("\nSaved: {}", path.display());
                    print_summary(
                        kind,
                        *tp.downloaded.lock().unwrap(),
                        started.elapsed().as_secs_f64(),
                    );
                }
                Err(e) => {
                    // Abort, don't await: the video/torrent printers
                    // only stop on success (100% / finished), so
                    // awaiting one on the error path hung the CLI
                    // forever and the error was never printed
                    // (audit 2026-12-07).
                    printer.abort();
                    eprintln!("\nError: {}", e);
                    std::process::exit(1);
                }
            }
        }
    }
}

fn main() {
    diag::install_panic_hook();
    let args: Vec<String> = std::env::args().collect();
    diag::log(&format!(
        "startup: {} arg(s), exe={}",
        args.len().saturating_sub(1),
        std::env::current_exe()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| "?".into())
    ));
    // No arguments: print help. (The GUI is the Tauri desktop app
    // now; the egui shell that used to open here was retired in v2.0.)
    let cmd_owned;
    let cmd = if args.len() < 2 {
        cmd_owned = "help".to_string();
        cmd_owned.as_str()
    } else {
        args[1].as_str()
    };
    diag::log(&format!("mode: CLI, cmd={}", cmd));
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    match cmd {
        "download" | "add" => {
            let mut url: Option<String> = None;
            let mut dir = PathBuf::from("downloads");
            let mut kind: Option<Kind> = None;
            let mut quality = "best".to_string();
            let mut opts = DownloadOpts {
                ssd: false,
                mirrors: Vec::new(),
            };
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "-d" | "--dir" => {
                        dir = PathBuf::from(take_value(&args, &mut i, "--dir"));
                    }
                    "--kind" => {
                        kind = Some(match take_value(&args, &mut i, "--kind").as_str() {
                            "video" => Kind::Video,
                            "torrent" => Kind::Torrent,
                            _ => Kind::Http,
                        });
                    }
                    "--quality" => {
                        quality = take_value(&args, &mut i, "--quality");
                    }
                    "--ssd" => {
                        opts.ssd = true;
                    }
                    "--mirror" => {
                        opts.mirrors.push(take_value(&args, &mut i, "--mirror"));
                    }
                    other => url = Some(other.to_string()),
                }
                i += 1;
            }
            let url = url.unwrap_or_else(|| {
                eprintln!("usage: rdm download <url> [-d dir] [--kind http|video|torrent] [--quality best|1080|720|480|audio] [--ssd] [--mirror <url>]...");
                std::process::exit(2);
            });
            let kind = kind.unwrap_or_else(|| classify(&url));
            rt.block_on(cli_download(&url, kind, &dir, &quality, &opts));
        }
        "zip-list" => {
            let url = args.get(2).cloned().unwrap_or_else(|| {
                eprintln!("usage: rdm zip-list <url-to-zip>");
                std::process::exit(2);
            });
            rt.block_on(async move {
                let engine = Engine::new().expect("engine");
                match zipview::list(&engine, &url).await {
                    Ok(entries) => {
                        for e in &entries {
                            println!(
                                "{:>12}  ->  {:>12}  [method {}]  {}",
                                human_bytes(e.compressed_size),
                                human_bytes(e.uncompressed_size),
                                e.method,
                                e.name
                            );
                        }
                        println!("{} entries", entries.len());
                    }
                    Err(e) => {
                        eprintln!("zip-list failed: {}", e);
                        std::process::exit(1);
                    }
                }
            });
        }
        "zip-get" => {
            let url = args.get(2).cloned().unwrap_or_else(|| {
                eprintln!("usage: rdm zip-get <url-to-zip> <entry-name> [-d dir]");
                std::process::exit(2);
            });
            let entry = args.get(3).cloned().unwrap_or_else(|| {
                eprintln!("usage: rdm zip-get <url-to-zip> <entry-name> [-d dir]");
                std::process::exit(2);
            });
            let mut dir = PathBuf::from("downloads");
            let mut i = 4;
            while i < args.len() {
                if args[i] == "-d" || args[i] == "--dir" {
                    // v2.4.3: take_value exits cleanly on a trailing
                    // flag — indexing args[i+1] directly panicked.
                    dir = PathBuf::from(take_value(&args, &mut i, "--dir"));
                }
                i += 1;
            }
            rt.block_on(async move {
                let engine = Engine::new().expect("engine");
                match zipview::extract_by_name(&engine, &url, &entry, &dir).await {
                    Ok(path) => println!("Extracted: {}", path.display()),
                    Err(e) => {
                        eprintln!("zip-get failed: {}", e);
                        std::process::exit(1);
                    }
                }
            });
        }
        "revive" => {
            let url = args.get(2).cloned().unwrap_or_else(|| {
                eprintln!("usage: rdm revive <dead-url> [--name <filename>] [--size <bytes>]");
                std::process::exit(2);
            });
            let mut name: Option<String> = None;
            let mut size: Option<u64> = None;
            let mut i = 3;
            while i < args.len() {
                match args[i].as_str() {
                    // v2.4.3: take_value exits cleanly when the value
                    // is missing — indexing args[i+1] directly here
                    // panicked on a trailing --name/--size.
                    "--name" => {
                        name = Some(take_value(&args, &mut i, "--name"));
                    }
                    "--size" => {
                        size = take_value(&args, &mut i, "--size").parse().ok();
                    }
                    _ => {}
                }
                i += 1;
            }
            rt.block_on(async move {
                let engine = Engine::new().expect("engine");
                let cands = revive::revive(&engine, &url, name.as_deref(), size, None).await;
                if cands.is_empty() {
                    println!("No revival candidates found.");
                }
                for c in &cands {
                    println!("[{}] {} — {}", c.source, c.url, c.note);
                }
            });
        }
        "dedupe" => {
            let file = args.get(2).cloned().unwrap_or_else(|| {
                eprintln!("usage: rdm dedupe <local-file>");
                std::process::exit(2);
            });
            let path = PathBuf::from(&file);
            let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            match dedupe::hash_file(&path) {
                Ok(hash) => {
                    let mut index = dedupe::DedupeIndex::open_default();
                    match index.check_hash(size, &hash) {
                        dedupe::Verdict::Duplicate { path: old, .. } => {
                            println!("Duplicate of: {}", old.display());
                        }
                        dedupe::Verdict::SizeMatch { path: old } => {
                            println!(
                                "New content (a different file with same size exists: {})",
                                old.display()
                            );
                            let _ = index.record(&hash, &path, size, None);
                        }
                        dedupe::Verdict::New => {
                            println!("New file. sha256: {}", hash);
                            let _ = index.record(&hash, &path, size, None);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("dedupe failed: {}", e);
                    std::process::exit(1);
                }
            }
        }
        "probe" => {
            let url = args.get(2).cloned().unwrap_or_else(|| {
                eprintln!("usage: rdm probe <url>");
                std::process::exit(2);
            });
            rt.block_on(async move {
                let engine = Engine::new().expect("engine");
                match engine.probe(&url).await {
                    Ok((total, ranges, name)) => {
                        println!("file:   {}", name);
                        println!(
                            "size:   {}",
                            total.map(human_bytes).unwrap_or_else(|| "?".into())
                        );
                        println!("ranges: {}", if ranges { "yes" } else { "no" });
                    }
                    Err(e) => {
                        eprintln!("probe failed: {}", e);
                        std::process::exit(1);
                    }
                }
            });
        }
        "-h" | "--help" | "help" => {
            println!(
                "rdm — fast, light download manager\n\nUsage:\n  rdm                                   show this help (the GUI is the RDM desktop app)\n  rdm download <url> [options]          download in terminal\n    -d, --dir <dir>                     target folder (default: downloads)\n    --kind http|video|torrent           force type (default: auto-detect)\n    --quality best|1080|720|480|audio   video quality (yt-dlp)\n    --ssd                               SSD-protection mode (big sequential writes)\n    --mirror <url>                      extra mirror for the same file (repeatable)\n  rdm probe <url>                       show size / range support\n  rdm zip-list <url>                    list entries inside a remote ZIP (range requests)\n  rdm zip-get <url> <entry> [-d dir]    extract one entry from a remote ZIP\n  rdm revive <url> [--name f] [--size n]  find mirrors for a dead link (Wayback Machine)\n  rdm dedupe <file>                     hash a local file and check the duplicate index"
            );
        }
        other => {
            eprintln!("unknown command: {} (try: rdm help)", other);
            std::process::exit(2);
        }
    }
}
