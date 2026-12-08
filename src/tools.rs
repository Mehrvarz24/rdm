//! First-use tool fetching (item 16): yt-dlp and ffmpeg are external
//! programs. Instead of bundling them into the exe (which would grow it
//! from ~18 MB to 100+ MB), RDM downloads them ONCE on the first video
//! task into the app-data `tools/` folder and reuses them afterwards.

use anyhow::{anyhow, Result};
use std::io::Read;
use std::path::{Path, PathBuf};

/// Serializes tool downloads (audit 2026-12-07): two video tasks
/// starting together used to race `ensure_ytdlp`/`ensure_ffmpeg` on
/// the same shared `.part` temp file and could rename torn bytes into
/// place. One fetch at a time; the second caller finds the tool
/// already installed when it gets the lock.
static FETCH_LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();

fn fetch_lock() -> &'static tokio::sync::Mutex<()> {
    FETCH_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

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

async fn download_file(
    url: &str,
    dest: &std::path::Path,
    note: &mut (dyn FnMut(&str) + Send),
    client: &reqwest::Client,
) -> Result<()> {
    use futures_util::StreamExt;
    // v2.4.3: the caller's engine client is used — these fetches used
    // to build raw reqwest clients, silently bypassing the in-app
    // proxy (and the rustls pin) on exactly the filtered networks
    // where the proxy matters most.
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

async fn sha256_hex(path: &Path) -> Option<String> {
    use sha2::Digest;
    let bytes = tokio::fs::read(path).await.ok()?;
    let mut h = sha2::Sha256::new();
    h.update(&bytes);
    Some(format!("{:x}", h.finalize()))
}

/// Verify a freshly downloaded yt-dlp binary against the release's
/// official SHA2-256SUMS (audit 2026-12-07: the binary used to be
/// installed with no integrity check at all). A MISMATCH is fatal —
/// the file is deleted and the caller errors. If the checksum file
/// itself cannot be fetched, we proceed but say so in the note and
/// the log: HTTPS to github.com still authenticates the source, and
/// refusing to install on a flaky network would break first use.
async fn verify_ytdlp_checksum(
    dest: &Path,
    asset: &str,
    note: &mut (dyn FnMut(&str) + Send),
    client: &reqwest::Client,
) -> Result<()> {
    let sums_url = "https://github.com/yt-dlp/yt-dlp/releases/latest/download/SHA2-256SUMS";
    let text = async {
        client
            .get(sums_url)
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?
            .text()
            .await
            .ok()
    }
    .await;
    let expected = text.as_ref().and_then(|t| {
        t.lines().find_map(|l| {
            let mut it = l.split_whitespace();
            let hash = it.next()?;
            let name = it.next()?;
            (name.trim_start_matches('*') == asset)
                .then(|| hash.to_ascii_lowercase())
        })
    });
    let Some(expected) = expected else {
        note("چک‌سام رسمی yt-dlp در دسترس نبود؛ بدون بررسی هش نصب شد");
        crate::diag::log("yt-dlp installed without checksum verification (sums unreachable)");
        return Ok(());
    };
    let actual = sha256_hex(dest).await.unwrap_or_default();
    if actual != expected {
        let _ = tokio::fs::remove_file(dest).await;
        return Err(anyhow!(
            "yt-dlp checksum mismatch (expected {}, got {}) — download discarded",
            expected,
            actual
        ));
    }
    Ok(())
}

/// Path to yt-dlp, downloading it once into the tools dir if missing.
pub async fn ensure_ytdlp(
    note: &mut (dyn FnMut(&str) + Send),
    client: &reqwest::Client,
) -> Result<PathBuf> {
    let _guard = fetch_lock().lock().await;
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
    download_file(&url, &dest, note, client)
        .await
        .map_err(|e| anyhow!("yt-dlp download failed: {}", e))?;
    verify_ytdlp_checksum(&dest, asset, note, client).await?;
    Ok(dest)
}

/// Path to ffmpeg if available; on Windows a light essentials build is
/// fetched once. Returns None when unavailable (yt-dlp still works for
/// single-file formats, just without merging).
pub async fn ensure_ffmpeg(
    note: &mut (dyn FnMut(&str) + Send),
    client: &reqwest::Client,
) -> Option<PathBuf> {
    let _guard = fetch_lock().lock().await;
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
        client,
    )
    .await
    .is_err()
    {
        return None;
    }
    // Integrity (audit 2026-12-07, same rule as yt-dlp): verify the
    // archive against gyan.dev's published .sha256 sidecar when it
    // can be fetched; a mismatch discards the download. Unreachable
    // checksum → proceed, but say so.
    {
        let sidecar = async {
            client
                .get("https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip.sha256")
                .send()
                .await
                .ok()?
                .error_for_status()
                .ok()?
                .text()
                .await
                .ok()
        }
        .await;
        match sidecar
            .as_ref()
            .and_then(|t| t.split_whitespace().next())
            .map(|h| h.to_ascii_lowercase())
        {
            Some(expected) => {
                let actual = sha256_hex(&zip_path).await.unwrap_or_default();
                if actual != expected {
                    crate::diag::log("ffmpeg checksum mismatch — download discarded");
                    let _ = std::fs::remove_file(&zip_path);
                    return None;
                }
            }
            None => {
                note("چک‌سام رسمی ffmpeg در دسترس نبود؛ بدون بررسی هش نصب شد");
                crate::diag::log("ffmpeg installed without checksum verification (sidecar unreachable)");
            }
        }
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
