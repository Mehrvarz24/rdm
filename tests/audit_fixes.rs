//! Regression tests for the 2026-12-07 external audit fix round
//! (v2.4.2):
//! - a single-stream (no-ranges) download whose body ends EARLY
//!   must NOT be reported as Done: the server declares the full
//!   size, then delivers only half the bytes (the probe response
//!   drops mid-body; retries get a properly terminated chunked body
//!   with half the bytes). Before the fix, the engine hit EOF,
//!   deleted its resume sidecar and blessed the truncated file as
//!   complete.
//!
//! Harness: one Python HTTPServer (same pattern as
//! tests/range_resume.rs).

use rdm::engine::{Engine, EngineConfig, Progress};
use std::io::{BufRead, BufReader};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

const SIZE: usize = 1024 * 1024;

const SERVER_PY: &str = r#"
import http.server, socketserver

SIZE = 1024 * 1024
data = bytes(((i * 31 + 7) % 251) for i in range(SIZE))

class H(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def log_message(self, *a): pass
    def do_GET(self):
        rng = self.headers.get('Range')
        if rng == 'bytes=0-0':
            # Probe: declare the full size, offer no ranges — then
            # deliver only HALF the declared body and drop the
            # connection. Since v2.4.3 the engine consumes the
            # probe's 200 response as the download body (no second
            # GET), so the truncation must happen HERE to exercise
            # the early-EOF guard; retries then hit the chunked
            # branch below, which truncates the same way.
            self.send_response(200)
            self.send_header('Content-Length', str(SIZE))
            self.send_header('Content-Type', 'application/octet-stream')
            self.end_headers()
            try:
                self.wfile.write(data[:SIZE // 2])
                self.wfile.flush()
            except Exception:
                pass
            self.close_connection = True
            return
        # Download (fresh GET or a resume attempt we answer with a
        # fresh 200): a chunked body that terminates CLEANLY after
        # only half the bytes — the early-EOF case.
        self.send_response(200)
        self.send_header('Transfer-Encoding', 'chunked')
        self.send_header('Content-Type', 'application/octet-stream')
        self.end_headers()
        try:
            body = data[:SIZE // 2]
            off = 0
            while off < len(body):
                n = min(65536, len(body) - off)
                self.wfile.write(b'%x\r\n' % n)
                self.wfile.write(body[off:off + n])
                self.wfile.write(b'\r\n')
                off += n
            self.wfile.write(b'0\r\n\r\n')
            self.wfile.flush()
        except Exception:
            pass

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

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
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
    std::process::Command::new("python3")
}

fn start_server(tag: &str) -> Harness {
    for v in [
        "http_proxy",
        "https_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "all_proxy",
    ] {
        std::env::remove_var(v);
    }
    let dir = std::env::temp_dir().join(format!("rdm-audit-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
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
    Harness {
        child,
        base: format!("http://127.0.0.1:{}", port),
        dir,
    }
}

#[tokio::test]
async fn truncated_single_stream_is_not_reported_done() {
    let h = start_server("trunc");
    let url = format!("{}/trunc.bin", h.base);
    let dl = h.dir.join("dl");
    let engine = Engine::new().expect("engine");
    let mut cfg = EngineConfig::default();
    cfg.max_chunk_retries = 2; // bound the retry loop for the test
    let progress = Progress::new();
    let result = tokio::time::timeout(
        Duration::from_secs(90),
        engine.download_mirrors(
            &[url],
            &dl,
            Arc::new(AtomicBool::new(false)),
            progress.clone(),
            cfg,
        ),
    )
    .await
    .expect("download timed out");
    assert!(
        result.is_err(),
        "a cleanly-truncated single-stream body must fail, not complete"
    );
    // The partial file holds only the delivered half…
    let file = dl.join("trunc.bin");
    let meta = std::fs::metadata(&file).expect("partial file exists");
    assert_eq!(
        meta.len(),
        (SIZE / 2) as u64,
        "only the delivered bytes may be on disk"
    );
    // …and the resume sidecar survives, so a later attempt can pick
    // up where this one stopped (the old code deleted it on "Done").
    let sidecar = dl.join("trunc.bin.rdm-single.json");
    assert!(
        sidecar.exists(),
        "resume sidecar must survive a truncated download"
    );
}
