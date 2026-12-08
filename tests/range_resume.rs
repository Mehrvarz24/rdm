//! Regression tests for fix round v2.2 (items 1, 2, 3, 4, 6):
//! - a 206 whose Content-Range does not match the requested span is
//!   rejected, never written (item 1);
//! - resume discards the sidecar when the file behind the URL
//!   changed (ETag), instead of splicing old + new bytes (item 2);
//! - a hostile Content-Disposition filename is sanitized and lands
//!   inside the download dir (item 3);
//! - a mirror whose validators disagree with the origin's is not
//!   admitted (item 4);
//! - 403 fails fast with the user-facing message instead of burning
//!   the whole retry budget (item 6);
//! - 503 + Retry-After is honoured and the download completes
//!   (item 6).
//!
//! Harness: one Python ThreadingHTTPServer whose behaviour is chosen
//! by URL path (same pattern as tests/stall_recovery.rs).

use rdm::engine::{Engine, EngineConfig, Progress};
use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SIZE: usize = 4 * 1024 * 1024;

fn pattern() -> Vec<u8> {
    (0..SIZE).map(|i| ((i * 31 + 7) % 251) as u8).collect()
}

fn pattern_v2() -> Vec<u8> {
    (0..SIZE).map(|i| ((i * 17 + 3) % 251) as u8).collect()
}

const SERVER_PY: &str = r#"
import http.server, socketserver, threading, os, time
SIZE = 4*1024*1024
data = bytes(((i*31+7) % 251) for i in range(SIZE))
data2 = bytes(((i*17+3) % 251) for i in range(SIZE))
LM = 'Wed, 21 Oct 2015 07:28:00 GMT'
lock = threading.Lock()
throttle_count = [0]
def mutable_v2():
    try:
        with open(os.environ['MUTABLE_STATE']) as f:
            return f.read().strip() == '2'
    except Exception:
        return False
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send_body(self, body, slow):
        try:
            if slow:
                off = 0
                while off < len(body):
                    n = min(8192, len(body)-off)
                    self.wfile.write(body[off:off+n])
                    self.wfile.flush()
                    off += n
                    if off < len(body):
                        time.sleep(0.05)
            else:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass
    def do_GET(self):
        path = self.path
        if path.startswith('/forbidden-chunks'):
            # Probe (Range bytes=0-0) slips through; real chunk
            # requests are refused — the anti-bot pattern.
            rng0 = self.headers.get('Range')
            is_probe = False
            if rng0:
                p = rng0.replace('bytes=','').split('-')
                if p[0] == '0' and p[1] == '0':
                    is_probe = True
            if not is_probe:
                self.send_response(403)
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
        elif path.startswith('/forbidden'):
            self.send_response(403)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        rng = self.headers.get('Range')
        if path.startswith('/throttle') and rng:
            parts = rng.replace('bytes=','').split('-')
            end = int(parts[1]) if parts[1] else 0
            if end > 0:
                with lock:
                    throttle_count[0] += 1
                    n = throttle_count[0]
                if n <= 3:
                    self.send_response(503)
                    self.send_header('Retry-After', '1')
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
        if path.startswith('/mutable'):
            if mutable_v2():
                body_all, etag = data2, '"v2"'
            else:
                body_all, etag = data, '"v1"'
            slow = True
        elif path.startswith('/mirror-bad'):
            body_all, etag = data2, '"other"'
            slow = False
        elif path.startswith('/mirror-good'):
            body_all, etag = data, '"v1"'
            slow = False
        else:
            body_all, etag = data, '"v1"'
            slow = False
        cd = None
        if path.startswith('/hostile'):
            cd = 'attachment; filename="../../evil.exe"'
        if rng:
            parts = rng.replace('bytes=','').split('-')
            start = int(parts[0])
            end = int(parts[1]) if parts[1] else len(body_all)-1
            if path.startswith('/wrong'):
                s2, e2 = start+4096, end+4096
                body = body_all[s2:e2+1]
                self.send_response(206)
                self.send_header('Content-Range', 'bytes %d-%d/%d' % (s2, e2, len(body_all)))
                self.send_header('Content-Length', str(len(body)))
                self.send_header('Accept-Ranges', 'bytes')
                self.send_header('ETag', etag)
                self.end_headers()
                self.send_body(body, False)
                return
            body = body_all[start:end+1]
            self.send_response(206)
            self.send_header('Content-Range', 'bytes %d-%d/%d' % (start, end, len(body_all)))
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Accept-Ranges', 'bytes')
            self.send_header('ETag', etag)
            self.send_header('Last-Modified', LM)
            if cd: self.send_header('Content-Disposition', cd)
            self.end_headers()
            self.send_body(body, slow)
        else:
            self.send_response(200)
            self.send_header('Content-Length', str(len(body_all)))
            self.send_header('Accept-Ranges', 'bytes')
            self.send_header('ETag', etag)
            self.send_header('Last-Modified', LM)
            if cd: self.send_header('Content-Disposition', cd)
            self.end_headers()
            self.send_body(body_all, slow)
class S(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True
srv = S(('127.0.0.1', 0), H)
print(srv.server_address[1], flush=True)
srv.serve_forever()
"#;

struct Harness {
    child: std::process::Child,
    base: String,
    dir: std::path::PathBuf,
}


/// Spawn the harness interpreter portably: on Windows the binary
/// is `python` (setup-python) — a bare `python3` there resolves to
/// the Microsoft Store stub, which exits without running anything
/// (this is what the first windows-latest CI test run caught).
fn python3_command() -> std::process::Command {
    for cand in ["python3", "python"] {
        let ok = std::process::Command::new(cand)
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if ok {
            return std::process::Command::new(cand);
        }
    }
    python3_command()
}

fn start_server(tag: &str) -> Harness {
    for v in ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "all_proxy"] {
        std::env::remove_var(v);
    }
    let dir = std::env::temp_dir().join(format!("rdm-v22-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let state = dir.join("mutable-state.txt");
    std::fs::write(&state, "1").unwrap();
    let mut child = python3_command()
        .arg("-c")
        .arg(SERVER_PY)
        .env("MUTABLE_STATE", &state)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("python3 harness");
    let port: u16 = {
        let out = child.stdout.take().unwrap();
        let mut reader = BufReader::new(out);
        let mut line = String::new();
        reader.read_line(&mut line).expect("server port line");
        line.trim().parse().expect("port number")
    };
    Harness {
        child,
        base: format!("http://127.0.0.1:{}", port),
        dir,
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn test_cfg() -> EngineConfig {
    let mut cfg = EngineConfig::default();
    cfg.max_workers = 4;
    cfg
}

// — Item 1 ————————————————————————————————————————————————

#[tokio::test]
async fn wrong_range_206_is_rejected_never_written() {
    let h = start_server("wrong");
    let url = format!("{}/wrong.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let mut cfg = test_cfg();
    cfg.max_chunk_retries = 2;
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            Progress::new(),
            cfg,
        ),
    )
    .await
    .expect("download timed out");
    assert!(
        result.is_err(),
        "a wrong-range 206 must fail the download, got Ok"
    );
    // Nothing of the pattern may have been written: the output file
    // is preallocated zeros, never the shifted bytes.
    let file = dl.join("wrong.bin");
    let got = std::fs::read(&file).expect("preallocated file exists");
    assert!(got != pattern(), "wrong-range bytes were written to disk");
    assert!(
        got.iter().all(|&b| b == 0),
        "wrong-range bytes were written to disk"
    );
}

// — Item 2 ————————————————————————————————————————————————

#[tokio::test]
async fn resume_discards_sidecar_when_etag_changes() {
    let h = start_server("etag");
    let url = format!("{}/mutable.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let cfg = test_cfg();

    // Phase 1: download partway against content v1, then pause.
    let pause = Arc::new(AtomicBool::new(false));
    let progress = Progress::new();
    let dl2 = dl.clone();
    let url2 = url.clone();
    let pause2 = pause.clone();
    let progress2 = progress.clone();
    let engine2 = Engine::new().expect("engine");
    let cfg2 = cfg.clone();
    let run = tokio::spawn(async move {
        engine2
            .download_mirrors(&[url2], &dl2, pause2, progress2, cfg2)
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if progress.downloaded.load(Ordering::Relaxed) > 200_000 {
            break;
        }
        assert!(Instant::now() < deadline, "phase 1 made no progress");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pause.store(true, Ordering::Relaxed);
    let out = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("pause wind-down timed out")
        .expect("join")
        .expect("paused download returns Ok");
    let sidecar = {
        let mut s = out.as_os_str().to_owned();
        s.push(".rdm.json");
        std::path::PathBuf::from(s)
    };
    assert!(sidecar.exists(), "pause must leave a resume sidecar");
    let sidecar_text = std::fs::read_to_string(&sidecar).unwrap();
    assert!(
        sidecar_text.contains("\\\"v1\\\""),
        "sidecar must record the v1 ETag: {}",
        sidecar_text
    );

    // The file behind the URL is replaced: same size, new content,
    // new ETag.
    std::fs::write(h.dir.join("mutable-state.txt"), "2").unwrap();

    // Phase 2: resume. The sidecar must be discarded and the final
    // file must be the NEW content end to end — not a splice.
    let result = tokio::time::timeout(
        Duration::from_secs(120),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            Progress::new(),
            cfg,
        ),
    )
    .await
    .expect("resume timed out")
    .expect("resume failed");
    let got = std::fs::read(&result).unwrap();
    assert_eq!(got.len(), SIZE);
    assert!(
        got == pattern_v2(),
        "resumed file is not the new content (old+new splice?)"
    );
    assert!(!sidecar.exists(), "sidecar must be gone after completion");
}

// — Item 3 ————————————————————————————————————————————————

#[tokio::test]
async fn hostile_content_disposition_is_sanitized() {
    let h = start_server("cd");
    let url = format!("{}/hostile.bin", h.base);
    let engine = Engine::new().expect("engine");

    let info = engine.probe_full(&url).await.expect("probe");
    assert_eq!(info.name, "evil.exe", "CD filename was not sanitized");

    let dl = h.dir.join("dl");
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            Progress::new(),
            test_cfg(),
        ),
    )
    .await
    .expect("download timed out")
    .expect("download failed");
    assert_eq!(
        result.parent(),
        Some(dl.as_path()),
        "download escaped the target dir: {}",
        result.display()
    );
    assert_eq!(result.file_name().unwrap(), "evil.exe");
    assert!(std::fs::read(&result).unwrap() == pattern());
    // And specifically NOT at the traversal target.
    assert!(!h.dir.join("evil.exe").exists());
}

// — Item 4 ————————————————————————————————————————————————

#[tokio::test]
async fn mirror_with_mismatched_validators_is_rejected() {
    let h = start_server("mirror");
    let engine = Engine::new().expect("engine");
    let origin = format!("{}/file.bin", h.base);

    // Bad mirror: same size, different content, different ETag.
    let bad = format!("{}/mirror-bad.bin", h.base);
    let dl = h.dir.join("dl-bad");
    let progress = Progress::new();
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        engine.download_mirrors(
            &[origin.clone(), bad],
            &dl,
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            test_cfg(),
        ),
    )
    .await
    .expect("download timed out")
    .expect("download failed");
    assert_eq!(
        progress.mirrors.load(Ordering::Relaxed),
        1,
        "mismatched mirror must not be admitted"
    );
    assert!(std::fs::read(&result).unwrap() == pattern());

    // Good mirror: same content, same ETag -> admitted.
    let good = format!("{}/mirror-good.bin", h.base);
    let dl2 = h.dir.join("dl-good");
    let progress2 = Progress::new();
    let result2 = tokio::time::timeout(
        Duration::from_secs(60),
        engine.download_mirrors(
            &[origin, good],
            &dl2,
            Arc::new(AtomicBool::new(false)),
            progress2.clone(),
            test_cfg(),
        ),
    )
    .await
    .expect("download timed out")
    .expect("download failed");
    assert_eq!(
        progress2.mirrors.load(Ordering::Relaxed),
        2,
        "matching mirror must be admitted"
    );
    assert!(std::fs::read(&result2).unwrap() == pattern());
}

// — Item 6 ————————————————————————————————————————————————

#[tokio::test]
async fn forbidden_fails_fast_with_clear_message() {
    let h = start_server("forbidden");
    let url = format!("{}/forbidden.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            Progress::new(),
            test_cfg(), // default retry budget is 10 — 403 must NOT burn it
        ),
    )
    .await
    .expect("download timed out");
    let elapsed = started.elapsed();
    let err = result.expect_err("403 must fail the download");
    let msg = format!("{}", err);
    assert!(
        msg.contains("403"),
        "error must name the status: {}",
        msg
    );
    assert!(
        msg.contains("سرور دسترسی را رد کرد"),
        "error must be the user-facing message, got: {}",
        msg
    );
    // Burning the full transient budget (10 retries, exponential
    // backoff to 8 s) would take well over a minute of sleeps alone.
    assert!(
        elapsed < Duration::from_secs(25),
        "403 burned the retry budget: {:?}",
        elapsed
    );
}

#[tokio::test]
async fn forbidden_chunks_fail_fast_with_clear_message() {
    // Segmented path: the probe succeeds, every chunk request is
    // refused with 403. On the pre-v2.2 code each chunk burned the
    // full transient budget (10 retries, backoff to 8 s — over a
    // minute of sleeps); now the small 403 budget trips quickly.
    let h = start_server("forbidden-chunks");
    let url = format!("{}/forbidden-chunks.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            Progress::new(),
            test_cfg(), // default retry budget is 10 — 403 must NOT burn it
        ),
    )
    .await
    .expect("download timed out");
    let elapsed = started.elapsed();
    let err = result.expect_err("403 chunks must fail the download");
    let msg = format!("{}", err);
    assert!(msg.contains("403"), "error must name the status: {}", msg);
    assert!(
        msg.contains("سرور دسترسی را رد کرد"),
        "error must be the user-facing message, got: {}",
        msg
    );
    assert!(
        elapsed < Duration::from_secs(25),
        "403 burned the retry budget: {:?}",
        elapsed
    );
}

#[tokio::test]
async fn retry_after_503_then_success() {
    let h = start_server("retryafter");
    let url = format!("{}/throttle.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let result = tokio::time::timeout(
        Duration::from_secs(90),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            Progress::new(),
            test_cfg(),
        ),
    )
    .await
    .expect("download timed out")
    .expect("download must survive 503 + Retry-After");
    assert!(std::fs::read(&result).unwrap() == pattern());
}
