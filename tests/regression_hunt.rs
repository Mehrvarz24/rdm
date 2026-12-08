//! DIAGNOSTIC (not for commit): regression hunt for the v2.3
//! "nothing downloads at all" report. Mimics the Tauri app path
//! exactly: Manager::new -> Settings::default().apply() (the
//! first-run startup calls) -> Manager::add -> poll snapshots the
//! way src-tauri's snapshot() does (task.sync_live() + state read).

use rdm::engine::Status;
use rdm::settings::Settings;
use rdm::tasks::{Kind, Manager};
use std::io::{BufRead, BufReader};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

const SIZE: u64 = 4 * 1024 * 1024;

const SERVER_PY: &str = r#"
import http.server, socketserver
data = bytes(((i*31+7) % 251) for i in range(4*1024*1024))
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        rng = self.headers.get('Range')
        self.send_response(206 if rng else 200)
        if rng:
            parts = rng.replace('bytes=','').split('-')
            start = int(parts[0]); end = int(parts[1]) if parts[1] else len(data)-1
            body = data[start:end+1]
            self.send_header('Content-Range', 'bytes %d-%d/%d' % (start, end, len(data)))
        else:
            body = data
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Accept-Ranges', 'bytes')
        self.send_header('ETag', '"v1"')
        self.send_header('Last-Modified', 'Wed, 01 Jan 2025 00:00:00 GMT')
        self.end_headers()
        try: self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError): pass
class S(socketserver.ThreadingTCPServer):
    daemon_threads = True; allow_reuse_address = True
srv = S(('127.0.0.1', 0), H)
print(srv.server_address[1], flush=True)
srv.serve_forever()
"#;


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

fn start_server() -> (std::process::Child, u16) {
    let mut cmd = python3_command();
    cmd.arg("-c").arg(SERVER_PY);
    cmd.stdout(std::process::Stdio::piped());
    let mut child = cmd.spawn().expect("spawn python server");
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).expect("server port line");
    let port: u16 = line.trim().parse().expect("port");
    (child, port)
}

fn clean_env() {
    for v in ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "all_proxy"] {
        std::env::remove_var(v);
    }
}

fn expected() -> Vec<u8> {
    (0..SIZE).map(|i| ((i * 31 + 7) % 251) as u8).collect()
}

/// Poll the task exactly like the GUI snapshot path does; returns
/// the final status and whether progress was ever observed > 0.
fn poll_until_terminal(task: &Arc<rdm::tasks::Task>, timeout: Duration) -> (Status, bool) {
    let start = Instant::now();
    let mut saw_progress = false;
    loop {
        task.sync_live();
        let st = *task.state.status.lock().unwrap();
        if task.state.downloaded.load(Ordering::Relaxed) > 0 {
            saw_progress = true;
        }
        match st {
            Status::Done | Status::Error => return (st, saw_progress),
            _ => {
                if start.elapsed() > timeout {
                    return (st, saw_progress);
                }
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

fn app_manager(rt: &tokio::runtime::Runtime) -> Arc<Manager> {
    let mgr = Manager::new(rt.handle().clone());
    // The exact first-run startup sequence from src-tauri main():
    // no settings file on disk -> defaults -> apply.
    Settings::default().apply(&mgr);
    mgr
}

#[test]
fn fresh_add_downloads_to_completion() {
    clean_env();
    let (mut srv, port) = start_server();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mgr = app_manager(&rt);
    let dir = std::env::temp_dir().join(format!("rdm-hunt1-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("http://127.0.0.1:{}/movie.mp4", port);
    let task = mgr.add(&url, Kind::Http, dir.clone(), "");
    let (st, progressed) = poll_until_terminal(&task, Duration::from_secs(60));
    let err = task.state.error.lock().unwrap().clone();
    assert_eq!(st, Status::Done, "final status not Done; error: {:?}", err);
    assert!(progressed, "downloaded never rose above 0 before Done");
    let got = std::fs::read(dir.join("movie.mp4")).unwrap();
    assert_eq!(got, expected(), "file content mismatch");
    let _ = srv.kill();
}

#[test]
fn four_tasks_all_complete_through_queue() {
    clean_env();
    let (mut srv, port) = start_server();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mgr = app_manager(&rt);
    let dir = std::env::temp_dir().join(format!("rdm-hunt2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut tasks = Vec::new();
    for i in 0..4 {
        let url = format!("http://127.0.0.1:{}/f{}.mp4", port, i);
        tasks.push(mgr.add(&url, Kind::Http, dir.clone(), ""));
    }
    for (i, t) in tasks.iter().enumerate() {
        let (st, _) = poll_until_terminal(t, Duration::from_secs(90));
        let err = t.state.error.lock().unwrap().clone();
        assert_eq!(st, Status::Done, "task {} not Done; error: {:?}", i, err);
        let got = std::fs::read(dir.join(format!("f{}.mp4", i))).unwrap();
        assert_eq!(got, expected(), "task {} content mismatch", i);
    }
    let _ = srv.kill();
}

#[test]
fn stale_invalid_sidecar_still_completes() {
    clean_env();
    let (mut srv, port) = start_server();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mgr = app_manager(&rt);
    let dir = std::env::temp_dir().join(format!("rdm-hunt3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("http://127.0.0.1:{}/movie.mp4", port);
    // Pre-existing partial: full-size zero file + a sidecar whose
    // chunk map does NOT tile the file and whose ETag is stale —
    // the v2.2/v2.3 validation must discard it and still finish.
    std::fs::write(dir.join("movie.mp4"), vec![0u8; SIZE as usize]).unwrap();
    let sidecar = serde_json::json!({
        "url": url,
        "total": SIZE,
        "etag": "\"OLD\"",
        "last_modified": null,
        "chunks": [
            {"start": 0, "end": 1023, "got": 1024, "claimed": false, "fails": 0, "claim_to": 1023}
        ]
    });
    std::fs::write(dir.join("movie.mp4.rdm.json"), sidecar.to_string()).unwrap();
    let task = mgr.add(&url, Kind::Http, dir.clone(), "");
    let (st, _) = poll_until_terminal(&task, Duration::from_secs(60));
    let err = task.state.error.lock().unwrap().clone();
    assert_eq!(st, Status::Done, "final status not Done; error: {:?}", err);
    let got = std::fs::read(dir.join("movie.mp4")).unwrap();
    assert_eq!(got, expected(), "file content mismatch (stale bytes spliced?)");
    let _ = srv.kill();
}

// — Regression (fixed in v2.4): a server that answers 206 but with a
// Content-Range span WIDER than requested (from -> EOF), a real
// behaviour of some file hosts/CDNs. v2.1.2 accepted these bytes;
// the v2.2 exact-match validation rejected every response, which is
// why v2.3 downloaded nothing on such hosts. v2.4 accepts the span
// (the stream's overshoot guard truncates writes to the claim).
const SERVER_PY_WIDE: &str = r#"
import http.server, socketserver
data = bytes(((i*31+7) % 251) for i in range(4*1024*1024))
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        rng = self.headers.get('Range')
        if rng:
            start = int(rng.replace('bytes=','').split('-')[0])
            body = data[start:]
            self.send_response(206)
            self.send_header('Content-Range', 'bytes %d-%d/%d' % (start, len(data)-1, len(data)))
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
        else:
            body = data
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
        try: self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError): pass
class S(socketserver.ThreadingTCPServer):
    daemon_threads = True; allow_reuse_address = True
srv = S(('127.0.0.1', 0), H)
print(srv.server_address[1], flush=True)
srv.serve_forever()
"#;

#[test]
fn wide_content_range_server_completes() {
    clean_env();
    let mut cmd = python3_command();
    cmd.arg("-c").arg(SERVER_PY_WIDE);
    cmd.stdout(std::process::Stdio::piped());
    let mut child = cmd.spawn().expect("spawn wide-range server");
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let port: u16 = line.trim().parse().unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mgr = app_manager(&rt);
    let dir = std::env::temp_dir().join(format!("rdm-hunt4-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("http://127.0.0.1:{}/movie.mp4", port);
    let task = mgr.add(&url, Kind::Http, dir.clone(), "");
    let (st, progressed) = poll_until_terminal(&task, Duration::from_secs(150));
    let err = task.state.error_raw.lock().unwrap().clone()
        .or_else(|| task.state.error.lock().unwrap().clone());
    println!("wide-range result: status={:?} progressed={} error={:?}", st, progressed, err);
    assert_eq!(st, Status::Done, "wide-range server must complete (v2.4)");
    assert!(progressed, "bytes must be credited");
    let got = std::fs::read(dir.join("movie.mp4")).expect("downloaded file");
    assert_eq!(got, expected(), "content must be byte-exact despite wide spans");
    let _ = child.kill();
}
