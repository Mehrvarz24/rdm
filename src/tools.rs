//! First-use tool fetching (item 16): yt-dlp and ffmpeg are external
//! programs. Instead of bundling them into the exe (which would grow it
//! from ~18 MB to 100+ MB), RDM downloads them ONCE on the first video
//! task into the app-data `tools/` folder and reuses them afterwards.

use anyhow::{anyhow, Result};
use std::io::Read;
use std::path::PathBuf;

pub fn tools_dir() -> PathBuf {
    crate::settings::config_dir().join("tools")
}

fn exe_name(base: &str) -> String {
    if cfg!(windows) {
        format!("{}.exe", base)
    } else {
        base.to_string()
    }
}

fn find_in_path(cmd: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        let p = dir.join(exe_name(cmd));
        if p.is_file() {
            return Some(p);
        }
    }
    None
}

fn find_tool(cmd: &str) -> Option<PathBuf> {
    let local = tools_dir().join(exe_name(cmd));
    if local.is_file() {
        return Some(local);
    }
    find_in_path(cmd)
}

async fn download_file(url: &str, dest: &std::path::Path, note: &mut (dyn FnMut(&str) + Send)) -> Result<()> {
    use futures_util::StreamExt;
    let client = reqwest::Client::builder()
        .user_agent(crate::engine::BROWSER_UA)
        .build()?;
    let resp = client.get(url).send().await?.error_for_status()?;
    let total = resp.content_length().unwrap_or(0);
    let tmp = dest.with_extension("part");
    let mut f = tokio::fs::File::create(&tmp).await?;
    let mut stream = resp.bytes_stream();
    let mut got: u64 = 0;
    let mut last_pct = 0u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        tokio::io::AsyncWriteExt::write_all(&mut f, &chunk).await?;
        got += chunk.len() as u64;
        if total > 0 {
            let pct = got * 100 / total;
            if pct >= last_pct + 10 {
                last_pct = pct;
                note(&format!("در حال دریافت ابزار ویدیو… {}٪", pct));
            }
        }
    }
    tokio::io::AsyncWriteExt::flush(&mut f).await?;
    drop(f);
    tokio::fs::rename(&tmp, dest).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dest, std::fs::Permissions::from_mode(0o755));
    }
    Ok(())
}

/// Path to yt-dlp, downloading it once into the tools dir if missing.
pub async fn ensure_ytdlp(note: &mut (dyn FnMut(&str) + Send)) -> Result<PathBuf> {
    if let Some(p) = find_tool("yt-dlp") {
        return Ok(p);
    }
    let dir = tools_dir();
    tokio::fs::create_dir_all(&dir).await?;
    let asset = if cfg!(windows) {
        "yt-dlp.exe"
    } else if cfg!(target_os = "macos") {
        "yt-dlp_macos"
    } else {
        "yt-dlp_linux"
    };
    let url = format!(
        "https://github.com/yt-dlp/yt-dlp/releases/latest/download/{}",
        asset
    );
    let dest = dir.join(exe_name("yt-dlp"));
    note("در حال دریافت yt-dlp (فقط بار اول)…");
    download_file(&url, &dest, note)
        .await
        .map_err(|e| anyhow!("yt-dlp download failed: {}", e))?;
    Ok(dest)
}

/// Path to ffmpeg if available; on Windows a light essentials build is
/// fetched once. Returns None when unavailable (yt-dlp still works for
/// single-file formats, just without merging).
pub async fn ensure_ffmpeg(note: &mut (dyn FnMut(&str) + Send)) -> Option<PathBuf> {
    if let Some(p) = find_tool("ffmpeg") {
        return Some(p);
    }
    if !cfg!(windows) {
        return None;
    }
    let dir = tools_dir();
    if tokio::fs::create_dir_all(&dir).await.is_err() {
        return None;
    }
    let zip_path = dir.join("ffmpeg-essentials.zip");
    note("در حال دریافت ffmpeg (فقط بار اول)…");
    if download_file(
        "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip",
        &zip_path,
        note,
    )
    .await
    .is_err()
    {
        return None;
    }
    let bytes = std::fs::read(&zip_path).ok()?;
    let _ = std::fs::remove_file(&zip_path);
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).ok()?;
    for want in ["ffmpeg.exe", "ffprobe.exe"] {
        // Entries live under ffmpeg-*/bin/<name> in the gyan.dev build.
        let mut found = None;
        for i in 0..archive.len() {
            if let Ok(entry) = archive.by_index(i) {
                if entry.name().ends_with(want) {
                    found = Some(i);
                    break;
                }
            }
        }
        if let Some(i) = found {
            let mut entry = archive.by_index(i).ok()?;
            let mut buf = Vec::new();
            entry.read_to_end(&mut buf).ok()?;
            std::fs::write(dir.join(want), buf).ok()?;
        }
    }
    let p = dir.join("ffmpeg.exe");
    if p.is_file() {
        Some(p)
    } else {
        None
    }
}
