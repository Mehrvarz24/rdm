//! Regression test for item 13 (v2.1): a server that hangs mid-body on
//! the first N real range requests must not stall the download — the
//! per-connection stall watchdog drops and respawns those connections
//! and the download completes with correct content.
//!
//! Harness: a Python ThreadingHTTPServer (same pattern the project
//! used for live engine tests) serving an 8 MiB patterned file.

use rdm::engine::{Engine, EngineConfig, Progress};
use std::io::{BufRead, BufReader};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

const SIZE: usize = 8 * 1024 * 1024;

fn pattern() -> Vec<u8> {
    (0..SIZE).map(|i| ((i * 31 + 7) % 251) as u8).collect()
}

const SERVER_PY: &str = r#"
import http.server, socketserver, threading, time
data = bytes(((i*31+7) % 251) for i in range(8*1024*1024))
count = 0
lock = threading.Lock()
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_HEAD(self):
        self.send_response(200)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Accept-Ranges', 'bytes')
        self.end_headers()
    def do_GET(self):
        global count
        rng = self.headers.get('Range')
        if rng:
            parts = rng.replace('bytes=','').split('-')
            start = int(parts[0])
            end = int(parts[1]) if parts[1] else len(data)-1
            body = data[start:end+1]
            hang = False
            if len(body) > 100000:
                with lock:
                    count += 1
                    hang = count <= 12
            self.send_response(206)
            self.send_header('Content-Range', 'bytes %d-%d/%d' % (start, end, len(data)))
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Accept-Ranges', 'bytes')
            self.end_headers()
            if hang:
                self.wfile.write(body[:len(body)//2])
                self.wfile.flush()
                time.sleep(3600)
            else:
                self.wfile.write(body)
        else:
            self.send_response(200)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Accept-Ranges', 'bytes')
            self.end_headers()
            self.wfile.write(data)
class S(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True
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
    python3_command()
}

#[tokio::test]
async fn download_survives_mid_body_stalls() {
    // The sandbox proxy env vars would route localhost through a proxy
    // that cannot serve it; the engine must talk to 127.0.0.1 directly.
    for v in ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "all_proxy"] {
        std::env::remove_var(v);
    }
    let mut child = python3_command()
        .arg("-c")
        .arg(SERVER_PY)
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
    let url = format!("http://127.0.0.1:{}/file.bin", port);

    let dir = std::env::temp_dir().join(format!("rdm-stall-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let engine = Engine::new().expect("engine");
    let mut cfg = EngineConfig::default();
    cfg.stall_timeout = Duration::from_secs(2);
    cfg.max_workers = 8;
    let progress = Progress::new();
    let result = tokio::time::timeout(
        Duration::from_secs(120),
        engine.download_mirrors(
            &[url],
            &dir,
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            cfg,
        ),
    )
    .await;
    let _ = child.kill();

    let path = result
        .expect("download timed out — stall watchdog did not rescue it")
        .expect("download returned an error");
    let got = std::fs::read(&path).expect("read downloaded file");
    assert_eq!(got.len(), SIZE, "downloaded size mismatch");
    assert!(got == pattern(), "downloaded content does not match the pattern");
    let kills = progress
        .lazy_kills
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        kills > 0,
        "expected the stall watchdog to drop at least one hung connection"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
