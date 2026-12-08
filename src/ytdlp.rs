//! yt-dlp integration: video/audio downloads from 1800+ sites.
//!
//! v2.1 (item 16): yt-dlp/ffmpeg are no longer assumed to be on PATH —
//! on first use they are fetched once into the app-data tools folder
//! (see `tools.rs`), with progress notes shown on the task. Extractor
//! errors are captured from stderr and surfaced on the task.

use anyhow::{anyhow, Context, Result};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

#[derive(Default)]
pub struct VideoProgress {
    pub pct: Mutex<f64>,
    pub speed: Mutex<String>,
    pub title: Mutex<String>,
    pub final_path: Mutex<Option<PathBuf>>,
    pub error: Mutex<Option<String>>,
    /// Status note (tool fetching, merging, …) shown on the task.
    pub note: Mutex<String>,
    /// Real byte counts when yt-dlp reports a total size.
    pub total_bytes: Mutex<u64>,
    pub downloaded_bytes: Mutex<u64>,
    pub speed_bps: Mutex<f64>,
    pub finished: Mutex<bool>,
}

/// Video options wired from Settings (format, subtitles).
#[derive(Clone)]
pub struct VideoOptions {
    /// "best" | "1080" | "720" | "480" | "audio"
    pub format: String,
    pub subtitles: bool,
    /// Subtitle language code, e.g. "fa" or "en".
    pub sub_lang: String,
    pub embed_subs: bool,
}

impl Default for VideoOptions {
    fn default() -> Self {
        Self {
            format: "best".to_string(),
            subtitles: false,
            sub_lang: "fa".to_string(),
            embed_subs: false,
        }
    }
}

fn parse_size(tok: &str) -> Option<u64> {
    let tok = tok.trim().trim_start_matches('~');
    let (num, mult) = if let Some(s) = tok.strip_suffix("GiB") {
        (s, 1024.0 * 1024.0 * 1024.0)
    } else if let Some(s) = tok.strip_suffix("MiB") {
        (s, 1024.0 * 1024.0)
    } else if let Some(s) = tok.strip_suffix("KiB") {
        (s, 1024.0)
    } else if let Some(s) = tok.strip_suffix('B') {
        (s, 1.0)
    } else {
        return None;
    };
    num.trim().parse::<f64>().ok().map(|v| (v * mult) as u64)
}

/// Parse one `[download] …` progress line into the progress struct.
fn parse_progress_line(line: &str, p: &VideoProgress) {
    let body = line.trim_start_matches("[download]").trim();
    if let Some(pct) = body
        .split('%')
        .next()
        .and_then(|s| s.trim().parse::<f64>().ok())
    {
        *p.pct.lock().unwrap() = pct;
        // "45.2% of ~ 35.50MiB at 2.10MiB/s ETA 00:09"
        let toks: Vec<&str> = body.split_whitespace().collect();
        if let Some(i) = toks.iter().position(|t| *t == "of") {
            // v2.4.3: the "~" of an estimated total is its OWN token
            // in yt-dlp's output ("of ~ 35.50MiB"); the parser used
            // to feed "~" itself to parse_size and silently never
            // learned the total size.
            let mut j = i + 1;
            if toks.get(j) == Some(&"~") {
                j += 1;
            }
            if let Some(sz) = toks.get(j).and_then(|t| parse_size(t)) {
                *p.total_bytes.lock().unwrap() = sz;
                let pct_now = *p.pct.lock().unwrap();
                *p.downloaded_bytes.lock().unwrap() = (sz as f64 * pct_now / 100.0) as u64;
            }
        }
        if let Some(i) = toks.iter().position(|t| *t == "at") {
            if let Some(sp) = toks.get(i + 1) {
                *p.speed.lock().unwrap() = sp.to_string();
                if let Some(b) = parse_size(sp.trim_end_matches("/s")) {
                    *p.speed_bps.lock().unwrap() = b as f64;
                }
            }
        }
    }
}

pub async fn download(
    url: &str,
    dir: &Path,
    opts: &VideoOptions,
    pause: Arc<AtomicBool>,
    progress: Arc<VideoProgress>,
    proxy: Option<String>,
    client: reqwest::Client,
) -> Result<PathBuf> {
    std::fs::create_dir_all(dir)?;

    // Item 16: fetch the tools on first use, progress on the task.
    // v2.4.3: the fetch goes through the engine's client (proxy +
    // rustls), not a raw one.
    let bin = {
        let prog = progress.clone();
        let mut note = move |s: &str| {
            *prog.note.lock().unwrap() = s.to_string();
        };
        crate::tools::ensure_ytdlp(&mut note, &client).await?
    };
    let ffmpeg_dir = {
        let prog = progress.clone();
        let mut note = move |s: &str| {
            *prog.note.lock().unwrap() = s.to_string();
        };
        crate::tools::ensure_ffmpeg(&mut note, &client)
            .await
            .and_then(|p| p.parent().map(|d| d.to_path_buf()))
    };
    *progress.note.lock().unwrap() = String::new();

    let fmt = match opts.format.as_str() {
        "1080" => "bv*[height<=1080]+ba/b[height<=1080]",
        "720" => "bv*[height<=720]+ba/b[height<=720]",
        "480" => "bv*[height<=480]+ba/b[height<=480]",
        "audio" => "ba/b",
        _ => "bv*+ba/b",
    };
    let mut args: Vec<String> = vec![
        "--newline".into(),
        "--no-warnings".into(),
        // v2.4.3: a playlist URL must download the one video the
        // user pasted, not the whole playlist.
        "--no-playlist".into(),
        "-f".into(),
        fmt.into(),
        "--merge-output-format".into(),
        "mp4".into(),
        "-o".into(),
        format!("{}/%(title).80s.%(ext)s", dir.display()),
        "--print".into(),
        "after_move:filepath".into(),
    ];
    if let Some(fd) = &ffmpeg_dir {
        args.push("--ffmpeg-location".into());
        args.push(fd.display().to_string());
    }
    // Item 7 (v2.2): route yt-dlp through the app's proxy (already
    // resolved by the caller the same way the HTTP engine resolves
    // it). No proxy configured -> no argument, yt-dlp goes direct.
    if let Some(p) = &proxy {
        args.push("--proxy".into());
        args.push(p.clone());
    }
    if opts.format == "audio" {
        args.push("-x".into());
        args.push("--audio-format".into());
        args.push("mp3".into());
    }
    if opts.subtitles {
        let lang = if opts.sub_lang.trim().is_empty() {
            "fa"
        } else {
            opts.sub_lang.trim()
        };
        args.push("--write-subs".into());
        args.push("--write-auto-subs".into());
        args.push("--sub-langs".into());
        args.push(if lang == "all" {
            ".*".to_string()
        } else {
            format!("{}.*", lang)
        });
        if opts.embed_subs {
            args.push("--embed-subs".into());
        }
    }
    // `--` ends option parsing: a URL starting with '-' must never be
    // interpreted as a yt-dlp option (audit 2026-12-07).
    args.push("--".into());
    args.push(url.to_string());

    let mut cmd = Command::new(&bin);
    cmd.args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // v2.4.3: no console window may flash over the app on Windows
    // every time a video task starts (CREATE_NO_WINDOW).
    #[cfg(windows)]
    {
        cmd.creation_flags(0x0800_0000);
    }
    let mut child = cmd.spawn().context("failed to start yt-dlp")?;
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let p1 = progress.clone();
    let t1 = tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let line = line.trim().to_string();
            if line.starts_with("[download]") && line.contains('%') {
                parse_progress_line(&line, &p1);
            } else if line.starts_with("[download] Destination:") || line.starts_with("[info]") {
                // v2.4.3: Windows paths use '\\' — rfind('/') alone
                // left the whole "Destination:" line as the title.
                if let Some(pos) = line.rfind(['/', '\\']) {
                    *p1.title.lock().unwrap() = line[pos + 1..].to_string();
                }
            } else if !line.is_empty()
                && !line.starts_with('[')
                && (line.ends_with(".mp4")
                    || line.ends_with(".webm")
                    || line.ends_with(".mkv")
                    || line.ends_with(".mp3")
                    || line.ends_with(".m4a")
                    || line.ends_with(".opus")
                    || line.ends_with(".ogg")
                    || line.ends_with(".wav")
                    || line.ends_with(".flac")
                    || line.ends_with(".aac")
                    || line.ends_with(".mov")
                    || line.ends_with(".ts"))
            {
                *p1.final_path.lock().unwrap() = Some(PathBuf::from(line));
            }
        }
    });
    let p2 = progress.clone();
    let t2 = tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        let mut last = String::new();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.contains("ERROR") {
                last = line;
            }
        }
        if !last.is_empty() {
            *p2.error.lock().unwrap() = Some(last);
        }
    });
    // Wait for exit, but honor pause promptly by killing the child.
    let status = loop {
        if pause.load(Ordering::Relaxed) {
            let _ = child.kill().await;
            break None;
        }
        match tokio::time::timeout(
            std::time::Duration::from_millis(300),
            child.wait(),
        )
        .await
        {
            Ok(res) => break Some(res.context("yt-dlp wait failed")?),
            Err(_) => continue,
        }
    };
    let _ = t1.await;
    let _ = t2.await;
    let status = match status {
        Some(s) => s,
        None => return Err(anyhow!("paused")),
    };
    if !status.success() {
        let e = progress
            .error
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| format!("yt-dlp exited with {}", status));
        return Err(anyhow!(e));
    }
    *progress.pct.lock().unwrap() = 100.0;
    *progress.finished.lock().unwrap() = true;
    progress
        .final_path
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| anyhow!("yt-dlp finished but no file path captured"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_line_with_tilde_total_parses_size() {
        // v2.4.3 regression: "of ~ 35.50MiB" — the "~" is its own
        // token and used to be fed to the size parser, so the total
        // was never learned.
        let p = VideoProgress::default();
        parse_progress_line(
            "[download]  45.2% of ~ 35.50MiB at 2.10MiB/s ETA 00:09",
            &p,
        );
        assert_eq!(*p.total_bytes.lock().unwrap(), (35.50 * 1024.0 * 1024.0) as u64);
        assert!(*p.downloaded_bytes.lock().unwrap() > 0);
        assert!((*p.pct.lock().unwrap() - 45.2).abs() < 0.01);
        assert!(*p.speed_bps.lock().unwrap() > 0.0);
    }

    #[test]
    fn progress_line_with_exact_total_still_parses() {
        let p = VideoProgress::default();
        parse_progress_line(
            "[download]  10.0% of 10.00MiB at 1.00MiB/s ETA 00:09",
            &p,
        );
        assert_eq!(*p.total_bytes.lock().unwrap(), 10 * 1024 * 1024);
    }
}
