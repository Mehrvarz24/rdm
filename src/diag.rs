//! Startup diagnostics: a tiny append-only log (`rdm.log`) plus a panic
//! hook, so a GUI that fails to appear on the user's machine still
//! leaves an actionable trace. The release Windows build uses the GUI
//! subsystem (no console), so without this file a silent death would
//! show nothing at all.

use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;

static LOG_PATH: OnceLock<PathBuf> = OnceLock::new();

/// Where the log lives: next to the executable (the user can find it
/// right beside RDM.exe); if that is not writable / determinable, the
/// OS temp dir.
pub fn log_path() -> &'static PathBuf {
    LOG_PATH.get_or_init(|| {
        if let Ok(exe) = std::env::current_exe() {
            if let Some(dir) = exe.parent() {
                let candidate = dir.join("rdm.log");
                // Audit fix (2026-12-07): actually TEST that the
                // exe-side file can be opened — an unwritable install
                // dir used to silently swallow every log line, and
                // the temp fallback never got a chance.
                if std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&candidate)
                    .is_ok()
                {
                    return candidate;
                }
            }
        }
        std::env::temp_dir().join("rdm.log")
    })
}

fn timestamp() -> String {
    // No chrono dependency: seconds since the Unix epoch is enough to
    // correlate lines within one run.
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("t={}", secs)
}

/// Append one line to `rdm.log`. Never panics, never blocks startup:
/// any I/O failure is silently ignored.
pub fn log(msg: &str) {
    let path = log_path();
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(f, "[{}] {}", timestamp(), msg);
    }
}

/// Route panics into the log (with location), then chain to the
/// previous hook so stderr behaviour on console builds is unchanged.
pub fn install_panic_hook() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "<non-string panic payload>".to_string()
        };
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "<unknown location>".to_string());
        log(&format!("PANIC: {} at {}", payload, location));
        previous(info);
    }));
}

/// Show a small native error box (Windows only; no-op elsewhere).
/// Used when the GUI fails to start, so the user sees *something*
/// instead of a double-click that appears to do nothing.
#[cfg(windows)]
pub fn show_error_box(title: &str, text: &str) {
    use std::os::windows::ffi::OsStrExt;
    fn wide(s: &str) -> Vec<u16> {
        std::ffi::OsStr::new(s)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect()
    }
    extern "system" {
        fn MessageBoxW(
            hwnd: *mut std::ffi::c_void,
            text: *const u16,
            caption: *const u16,
            utype: u32,
        ) -> i32;
    }
    const MB_OK: u32 = 0x0;
    const MB_ICONERROR: u32 = 0x10;
    let t = wide(text);
    let c = wide(title);
    unsafe {
        MessageBoxW(
            std::ptr::null_mut(),
            t.as_ptr(),
            c.as_ptr(),
            MB_OK | MB_ICONERROR,
        );
    }
}

#[cfg(not(windows))]
pub fn show_error_box(_title: &str, _text: &str) {}
