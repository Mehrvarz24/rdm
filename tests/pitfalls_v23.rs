//! Regression tests for fix round v2.3:
//! - #2 tail splitting: a download with one deliberately slow
//!   connection finishes materially faster with splitting on than
//!   with it off (both measured against the same server);
//! - #21 speed cap: the measured average rate stays within
//!   cap + tolerance (previously verified by code-read only);
//! - #16 SSD buffer budget: the shared buffered-bytes counter never
//!   exceeds budget + one 64 KiB sub-slice per connection;
//! - #17 stepped preallocation completes and is content-exact;
//! - #14 single-stream downloads resume via Range when the server
//!   turns out to allow it, and surface an explicit must-start-over
//!   note when it does not;
//! - #20 error explanations are human-readable Persian;
//! - #5 completion cross-check: the same URL producing a different
//!   file at the same size is flagged on the task (Manager level).
//!
//! Harness: one Python ThreadingHTTPServer per test, behaviour
//! chosen by URL path (same pattern as tests/range_resume.rs).

use rdm::engine::{Engine, EngineConfig, Progress, Status};
use rdm::tasks::{Kind, Manager};
use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;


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
    std::process::Command::new("python3")
}

fn pattern(size: usize) -> Vec<u8> {
    (0..size).map(|i| ((i * 31 + 7) % 251) as u8).collect()
}

fn pattern_b(size: usize) -> Vec<u8> {
    (0..size).map(|i| ((i * 17 + 3) % 251) as u8).collect()
}

const SERVER_PY: &str = r#"
import http.server, socketserver, threading, os, time
def pat(size, a, b):
    tile = bytes(((i*a+b) % 251) for i in range(251))
    return (tile * (size//251 + 1))[:size]
DATA = {
    '/file.bin': pat(8*1024*1024, 31, 7),
    '/tail.bin': pat(6*1024*1024, 31, 7),
    '/cap.bin': pat(4*1024*1024, 31, 7),
    '/ss.bin': pat(2*1024*1024, 31, 7),
    '/ssn.bin': pat(2*1024*1024, 31, 7),
    '/mut.bin': pat(1*1024*1024, 31, 7),
}
DATA_B = pat(1*1024*1024, 17, 3)
LM = 'Wed, 21 Oct 2015 07:28:00 GMT'
lock = threading.Lock()
slowed = set()
def mutable_v2():
    try:
        with open(os.environ['MUTABLE_STATE']) as f:
            return f.read().strip() == '2'
    except Exception:
        return False
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send_body(self, body, delay):
        try:
            off = 0
            while off < len(body):
                n = min(8192, len(body)-off)
                self.wfile.write(body[off:off+n])
                self.wfile.flush()
                off += n
                if delay and off < len(body):
                    time.sleep(delay)
        except (BrokenPipeError, ConnectionResetError):
            pass
    def do_GET(self):
        raw = self.path
        path = raw.split('?')[0]
        data = DATA[path]
        etag = '"v1"'
        if path == '/mut.bin' and mutable_v2():
            data, etag = DATA_B, '"v2"'
        rng = self.headers.get('Range')
        if path in ('/ss.bin', '/ssn.bin'):
            # Single-stream family: the bytes=0-0 probe is answered
            # 200 (so the engine classifies the server as no-range),
            # the body is throttled. /ss.bin honours real Range
            # requests after all; /ssn.bin never does.
            if rng and rng != 'bytes=0-0':
                with open(os.environ['RANGE_LOG'], 'a') as f:
                    f.write(rng + '\n')
                if path == '/ss.bin':
                    parts = rng.replace('bytes=','').split('-')
                    start = int(parts[0])
                    end = int(parts[1]) if parts[1] else len(data)-1
                    body = data[start:end+1]
                    self.send_response(206)
                    self.send_header('Content-Range', 'bytes %d-%d/%d' % (start, end, len(data)))
                    self.send_header('Content-Length', str(len(body)))
                    self.send_header('ETag', etag)
                    self.end_headers()
                    self.send_body(body, 0.02)
                    return
            self.send_response(200)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('ETag', etag)
            self.end_headers()
            self.send_body(data, 0.02)
            return
        if rng:
            parts = rng.replace('bytes=','').split('-')
            start = int(parts[0])
            end = int(parts[1]) if parts[1] else len(data)-1
            body = data[start:end+1]
            slow = False
            if path == '/tail.bin' and (end-start+1) >= 1024*1024:
                with lock:
                    if raw not in slowed:
                        slowed.add(raw)
                        slow = True
            self.send_response(206)
            self.send_header('Content-Range', 'bytes %d-%d/%d' % (start, end, len(data)))
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Accept-Ranges', 'bytes')
            self.send_header('ETag', etag)
            self.send_header('Last-Modified', LM)
            self.end_headers()
            self.send_body(body, 0.025 if slow else 0)
            return
        self.send_response(200)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('ETag', etag)
        self.end_headers()
        self.send_body(data, 0)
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

fn start_server(tag: &str) -> Harness {
    for v in ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "all_proxy"] {
        std::env::remove_var(v);
    }
    let dir = std::env::temp_dir().join(format!("rdm-v23-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let state = dir.join("mutable-state.txt");
    std::fs::write(&state, "1").unwrap();
    let range_log = dir.join("ranges.log");
    let mut child = python3_command()
        .arg("-c")
        .arg(SERVER_PY)
        .env("MUTABLE_STATE", &state)
        .env("RANGE_LOG", &range_log)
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

// — #2 tail splitting ————————————————————————————————————————

async fn tail_run(
    engine: &Engine,
    url: String,
    dl: std::path::PathBuf,
    split: bool,
) -> (Duration, std::path::PathBuf, Arc<Progress>) {
    let mut cfg = EngineConfig::default();
    cfg.max_workers = 2;
    cfg.chunk_bytes = 3 * 1024 * 1024;
    cfg.lazy_kill = false;
    cfg.tail_split = split;
    let progress = Progress::new();
    let t0 = Instant::now();
    let out = tokio::time::timeout(
        Duration::from_secs(180),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            cfg,
        ),
    )
    .await
    .expect("download timed out")
    .expect("download failed");
    (t0.elapsed(), out, progress)
}

#[tokio::test]
async fn tail_split_beats_unsplit_baseline() {
    let h = start_server("tail");
    let engine = Engine::new().expect("engine");
    let (unsplit_t, out1, _) = tail_run(
        &engine,
        format!("{}/tail.bin?run=a", h.base),
        h.dir.join("dl-a"),
        false,
    )
    .await;
    assert_eq!(std::fs::read(&out1).unwrap(), pattern(6 * 1024 * 1024));
    let (split_t, out2, progress) = tail_run(
        &engine,
        format!("{}/tail.bin?run=b", h.base),
        h.dir.join("dl-b"),
        true,
    )
    .await;
    assert_eq!(std::fs::read(&out2).unwrap(), pattern(6 * 1024 * 1024));
    assert!(
        progress.splits.load(Ordering::Relaxed) >= 1,
        "expected at least one tail split"
    );
    assert!(
        split_t < unsplit_t.mul_f64(0.72),
        "split run {:?} not materially faster than unsplit {:?}",
        split_t,
        unsplit_t
    );
}

// — #21 speed cap ————————————————————————————————————————————

#[tokio::test]
async fn speed_cap_bounds_measured_rate() {
    let h = start_server("cap");
    let url = format!("{}/cap.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let mut cfg = EngineConfig::default();
    cfg.max_workers = 4;
    cfg.chunk_bytes = 1024 * 1024;
    cfg.speed_limit_bps = 1024 * 1024; // 1 MiB/s
    let size = 4 * 1024 * 1024u64;
    let t0 = Instant::now();
    let out = tokio::time::timeout(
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
    .expect("download timed out")
    .expect("download failed");
    let elapsed = t0.elapsed().as_secs_f64();
    assert_eq!(std::fs::read(&out).unwrap(), pattern(size as usize));
    let avg = size as f64 / elapsed;
    assert!(
        elapsed >= 3.0,
        "cap not enforced: {} bytes in {:.2}s",
        size,
        elapsed
    );
    assert!(
        avg <= 1024.0 * 1024.0 * 1.45,
        "measured average {:.0} B/s exceeds cap + tolerance",
        avg
    );
}

// — #16 SSD total buffer budget ——————————————————————————————

#[tokio::test]
async fn ssd_buffer_budget_is_total_not_per_connection() {
    let h = start_server("ssd");
    let url = format!("{}/file.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let mut cfg = EngineConfig::default();
    cfg.ssd_mode = true;
    cfg.ssd_flush_bytes = 1024 * 1024; // 1 MiB TOTAL
    cfg.max_workers = 8;
    cfg.chunk_bytes = 1024 * 1024;
    let progress = Progress::new();
    let peak = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let poller = {
        let progress = progress.clone();
        let peak = peak.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                peak.fetch_max(progress.buffered_bytes(), Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
    };
    let out = tokio::time::timeout(
        Duration::from_secs(120),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            cfg,
        ),
    )
    .await
    .expect("download timed out")
    .expect("download failed");
    stop.store(true, Ordering::Relaxed);
    let _ = poller.await;
    assert_eq!(std::fs::read(&out).unwrap(), pattern(8 * 1024 * 1024));
    let peak = peak.load(Ordering::Relaxed);
    assert!(peak > 0, "buffer accounting never moved");
    // Bound: budget + one 64 KiB sub-slice per connection + slack.
    let bound = 1024 * 1024 + 8 * 64 * 1024 + 64 * 1024;
    assert!(
        peak <= bound,
        "buffered peak {} exceeds the total-budget bound {}",
        peak,
        bound
    );
}

// — #17 stepped preallocation ————————————————————————————————

#[tokio::test]
async fn stepped_preallocation_completes() {
    let h = start_server("alloc");
    assert!(
        !rdm::engine::fs_fills_gaps(&h.dir),
        "sandbox fs unexpectedly reported as gap-filling"
    );
    let url = format!("{}/file.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let mut cfg = EngineConfig::default();
    cfg.force_step_alloc = true;
    cfg.max_workers = 4;
    let out = tokio::time::timeout(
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
    .expect("download timed out")
    .expect("download failed");
    assert_eq!(std::fs::read(&out).unwrap(), pattern(8 * 1024 * 1024));
}

// — #14 single-stream resume / must-start-over ———————————————

async fn single_partial(h: &Harness, name: &str) -> (std::path::PathBuf, Arc<Progress>) {
    let url = format!("{}/{}.bin", h.base, name);
    let dl = h.dir.join(format!("dl-{}", name));
    let engine = Engine::new().expect("engine");
    let pause = Arc::new(AtomicBool::new(false));
    let progress = Progress::new();
    let run = {
        let url = url.clone();
        let dl = dl.clone();
        let pause = pause.clone();
        let progress = progress.clone();
        tokio::spawn(async move {
            engine
                .download_with_config(
                    &url,
                    &dl,
                    pause,
                    progress,
                    EngineConfig::default(),
                )
                .await
        })
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if progress.downloaded.load(Ordering::Relaxed) > 150_000 {
            break;
        }
        assert!(Instant::now() < deadline, "single-stream made no progress");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pause.store(true, Ordering::Relaxed);
    let out = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("pause wind-down timed out")
        .expect("join")
        .expect("paused download returns Ok");
    assert_eq!(*progress.status.lock().unwrap(), Status::Paused);
    let mut sp = out.as_os_str().to_owned();
    sp.push(".rdm-single.json");
    let sp = std::path::PathBuf::from(sp);
    assert!(sp.exists(), "pause must leave a single-stream sidecar");
    (dl, progress)
}

#[tokio::test]
async fn single_stream_resumes_via_range_when_server_allows() {
    let h = start_server("ss");
    let (dl, _) = single_partial(&h, "ss").await;
    let url = format!("{}/ss.bin", h.base);
    let engine = Engine::new().expect("engine");
    let progress = Progress::new();
    let out = tokio::time::timeout(
        Duration::from_secs(120),
        engine.download_with_config(
            &url,
            &dl,
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            EngineConfig::default(),
        ),
    )
    .await
    .expect("resume timed out")
    .expect("resume failed");
    assert_eq!(std::fs::read(&out).unwrap(), pattern(2 * 1024 * 1024));
    // The server log proves a real Range resume happened (offset > 0).
    let log = std::fs::read_to_string(h.dir.join("ranges.log")).unwrap_or_default();
    let resumed = log.lines().any(|l| {
        l.strip_prefix("bytes=")
            .and_then(|r| r.split('-').next())
            .and_then(|n| n.parse::<u64>().ok())
            .map(|n| n > 0)
            .unwrap_or(false)
    });
    assert!(resumed, "no Range resume request seen; log: {}", log);
    assert!(
        progress.note.lock().unwrap().is_none(),
        "clean resume must not carry a start-over note"
    );
}

#[tokio::test]
async fn single_stream_start_over_is_explicit() {
    let h = start_server("ssn");
    let (dl, _) = single_partial(&h, "ssn").await;
    let url = format!("{}/ssn.bin", h.base);
    let engine = Engine::new().expect("engine");
    let progress = Progress::new();
    let out = tokio::time::timeout(
        Duration::from_secs(180),
        engine.download_with_config(
            &url,
            &dl,
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            EngineConfig::default(),
        ),
    )
    .await
    .expect("restart timed out")
    .expect("restart failed");
    assert_eq!(std::fs::read(&out).unwrap(), pattern(2 * 1024 * 1024));
    let note = progress.note.lock().unwrap().clone();
    assert!(
        note.as_ref().map(|n| n.contains("از اول")).unwrap_or(false),
        "must-start-over must be explicit on the task, got: {:?}",
        note
    );
}

// — #20 human-readable errors ————————————————————————————————

#[test]
fn error_explanations_are_human_readable() {
    use rdm::tasks::explain_error;
    assert!(explain_error("range request returned 404 Not Found").contains("404"));
    assert!(explain_error("disk write failed").contains("دیسک"));
    assert!(explain_error("connection stalled (no bytes for 20s)").contains("گیر کرد"));
    assert!(explain_error("request failed: dns error").contains("برقرار نشد"));
    // The engine's own 403 text passes through untouched.
    let m = "سرور دسترسی را رد کرد (403) — ممکن است لینک منقضی شده باشد";
    assert_eq!(explain_error(m), m);
    // Unknown errors fall back to a pointer at the detail view.
    assert!(explain_error("weird internal thing").contains("جزئیات"));
}

// — #5 completion cross-check (Manager level) ————————————————

#[tokio::test]
async fn changed_file_same_size_is_flagged() {
    let h = start_server("mut");
    // Isolate the dedupe index under the harness dir.
    std::env::set_var("HOME", &h.dir);
    let mgr = Manager::new(Handle::current());
    let url = format!("{}/mut.bin", h.base);
    let dl = h.dir.join("dl");
    let t1 = mgr.add(&url, Kind::Http, dl.clone(), "");
    wait_status(&t1, Status::Done, 60).await;
    // Wait until the completion hash actually reached the index.
    let idx_file = h.dir.join(".rdm-index.json");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if idx_file.exists()
            && std::fs::read_to_string(&idx_file)
                .map(|t| t.contains("mut.bin"))
                .unwrap_or(false)
        {
            break;
        }
        assert!(Instant::now() < deadline, "dedupe index never recorded");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let file = dl.join("mut.bin");
    assert_eq!(std::fs::read(&file).unwrap(), pattern(1024 * 1024));
    // Server swaps the file (same size, new content + ETag); the
    // local copy disappears, so the next add really downloads.
    std::fs::write(h.dir.join("mutable-state.txt"), "2").unwrap();
    std::fs::remove_file(&file).unwrap();
    let t2 = mgr.add(&url, Kind::Http, dl.clone(), "");
    wait_status(&t2, Status::Error, 60).await;
    let err = t2.state.error.lock().unwrap().clone();
    assert!(
        err.as_ref().map(|e| e.contains("فرق دارد")).unwrap_or(false),
        "expected the integrity explanation, got: {:?}",
        err
    );
    assert!(t2.state.error_raw.lock().unwrap().is_some());
    // And the bytes on disk are the NEW file — flagged, not hidden.
    assert_eq!(std::fs::read(&file).unwrap(), pattern_b(1024 * 1024));
}

async fn wait_status(task: &Arc<rdm::tasks::Task>, want: Status, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        task.sync_live();
        if *task.state.status.lock().unwrap() == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "task never reached {:?}; status={:?} error={:?}",
            want,
            task.state.status.lock().unwrap(),
            task.state.error.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
