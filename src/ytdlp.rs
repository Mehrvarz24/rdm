//! yt-dlp integration: video/audio downloads from 1800+ sites via the
//! yt-dlp binary (found in PATH). Parses --newline progress output.

use anyhow::{anyhow, Context, Result};
use std::path::{Path, PathBuf};
use std::process::Stdio;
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
}

pub fn find_ytdlp() -> Option<String> {
    for cand in ["yt-dlp", "yt-dlp.exe"] {
        if std::process::Command::new(cand)
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
        {
            return Some(cand.to_string());
        }
    }
    None
}

/// quality: "best" | "1080" | "720" | "480" | "audio"
pub async fn download(
    url: &str,
    dir: &Path,
    quality: &str,
    progress: Arc<VideoProgress>,
) -> Result<PathBuf> {
    let bin = find_ytdlp().ok_or_else(|| anyhow!("yt-dlp not found in PATH"))?;
    std::fs::create_dir_all(dir)?;
    let fmt = match quality {
        "1080" => "bv*[height<=1080]+ba/b[height<=1080]",
        "720" => "bv*[height<=720]+ba/b[height<=720]",
        "480" => "bv*[height<=480]+ba/b[height<=480]",
        "audio" => "ba/b",
        _ => "bv*+ba/b",
    };
    let mut args: Vec<String> = vec![
        "--newline".into(),
        "--no-warnings".into(),
        "-f".into(),
        fmt.into(),
        "--merge-output-format".into(),
        "mp4".into(),
        "-o".into(),
        format!("{}/%(title).80s.%(ext)s", dir.display()),
        "--print".into(),
        "after_move:filepath".into(),
    ];
    if quality == "audio" {
        args.push("-x".into());
        args.push("--audio-format".into());
        args.push("mp3".into());
    }
    args.push(url.to_string());

    let mut child = Command::new(&bin)
        .args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to start yt-dlp")?;
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let p1 = progress.clone();
    let t1 = tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let line = line.trim().to_string();
            if line.starts_with("[download]") && line.contains('%') {
                if let Some(p) = line
                    .trim_start_matches("[download]")
                    .trim()
                    .split('%')
                    .next()
                    .and_then(|s| s.trim().parse::<f64>().ok())
                {
                    *p1.pct.lock().unwrap() = p;
                }
                if let Some(pos) = line.find(" at ") {
                    let tail = &line[pos + 4..];
                    let sp: String = tail
                        .chars()
                        .take_while(|c| !c.is_whitespace() || *c == ' ')
                        .collect();
                    *p1.speed.lock().unwrap() = sp.trim().to_string();
                }
            } else if line.starts_with("[download] Destination:")
                || line.starts_with("[info]")
            {
                if let Some(pos) = line.rfind('/') {
                    *p1.title.lock().unwrap() = line[pos + 1..].to_string();
                }
            } else if !line.is_empty()
                && !line.starts_with('[')
                && (line.ends_with(".mp4")
                    || line.ends_with(".webm")
                    || line.ends_with(".mkv")
                    || line.ends_with(".mp3")
                    || line.ends_with(".m4a"))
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
    let status = child.wait().await?;
    let _ = t1.await;
    let _ = t2.await;
    if !status.success() {
        let e = progress
            .error
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "yt-dlp failed".to_string());
        return Err(anyhow!(e));
    }
    *progress.pct.lock().unwrap() = 100.0;
    progress
        .final_path
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| anyhow!("yt-dlp finished but no file path captured"))
}
