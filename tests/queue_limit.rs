//! Regression test for v2.2 item 5: the Manager caps how many
//! tasks run at once (across kinds). Extra tasks park as
//! `Status::Queued`, are visible as such in snapshots, and
//! auto-start FIFO as slots free — before this, every added task
//! started immediately at full worker count.
//!
//! Harness: the same throttled Python server pattern as
//! tests/live_progress.rs, slow enough that downloads stay in
//! flight for several seconds.

use rdm::engine::Status;
use rdm::tasks::{Kind, Manager, Task};
use std::io::{BufRead, BufReader};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

const SIZE: u64 = 8 * 1024 * 1024;

const SERVER_PY: &str = r#"
import http.server, socketserver, time
data = bytes(((i*31+7) % 251) for i in range(8*1024*1024))
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        rng = self.headers.get('Range')
        if rng:
            parts = rng.replace('bytes=','').split('-')
            start = int(parts[0])
            end = int(parts[1]) if parts[1] else len(data)-1
            body = data[start:end+1]
            self.send_response(206)
            self.send_header('Content-Range', 'bytes %d-%d/%d' % (start, end, len(data)))
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Accept-Ranges', 'bytes')
            self.end_headers()
        else:
            body = data
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Accept-Ranges', 'bytes')
            self.end_headers()
        off = 0
        try:
            while off < len(body):
                n = min(8192, len(body)-off)
                self.wfile.write(body[off:off+n])
                self.wfile.flush()
                off += n
                if off < len(body):
                    time.sleep(0.12)
        except (BrokenPipeError, ConnectionResetError):
            pass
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
    std::process::Command::new("python3")
}

fn status_of(task: &Arc<Task>) -> Status {
    task.sync_live();
    *task.state.status.lock().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrency_cap_queues_excess_tasks() {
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

    let base = std::env::temp_dir().join(format!("rdm-queue-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    let mgr = Manager::new(Handle::current());
    mgr.set_max_active(2);
    // The dedupe short-circuit would let later tasks "complete"
    // from the first task's recorded copy instead of downloading;
    // this test is about the queue, so turn dedupe off.
    mgr.dedupe.store(false, Ordering::Relaxed);

    let mut tasks = Vec::new();
    for i in 0..4 {
        let dir = base.join(format!("t{}", i));
        tasks.push(mgr.add(&url, Kind::Http, dir, ""));
    }

    // Immediately after the adds, the cap must already be visible:
    // exactly the first two tasks run, the rest are parked Queued.
    let initial: Vec<Status> = tasks.iter().map(|t| status_of(t)).collect();
    assert_eq!(
        initial.iter().filter(|s| **s == Status::Running).count(),
        2,
        "expected exactly 2 running after adds: {:?}",
        initial
    );
    assert_eq!(
        initial.iter().filter(|s| **s == Status::Queued).count(),
        2,
        "expected exactly 2 queued after adds: {:?}",
        initial
    );

    // Poll to completion: the running count must never exceed the
    // cap, queued tasks must auto-start, and everything finishes.
    let mut max_running = 0usize;
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let statuses: Vec<Status> = tasks.iter().map(|t| status_of(t)).collect();
        let running = statuses.iter().filter(|s| **s == Status::Running).count();
        max_running = max_running.max(running);
        if statuses.iter().all(|s| *s == Status::Done) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "tasks never all finished: {:?}",
            statuses
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let _ = child.kill();
    assert!(
        max_running <= 2,
        "concurrency cap violated: {} tasks ran at once",
        max_running
    );
    assert_eq!(max_running, 2, "the two slots were never both used");
    for t in &tasks {
        assert_eq!(
            t.state.downloaded.load(Ordering::Relaxed),
            SIZE,
            "task finished with a partial download"
        );
    }
    let _ = std::fs::remove_dir_all(&base);
}
