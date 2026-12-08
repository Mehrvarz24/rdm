//! Regression tests for v2.1.2: HTTP downloads through the Manager
//! must publish LIVE progress, and a pause -> resume race must not
//! lose the download.
//!
//! The bug (from Amir's live test of v2.1): bytes landed on disk
//! (107 MB) while the GUI showed speed 0.0, a frozen downloaded
//! count and "0 complete" chunks; the numbers only jumped after
//! pause -> resume re-read the resume sidecar, and a resume pressed
//! during the wind-down was swallowed entirely ("press resume and
//! it stays at zero"). Root causes fixed in v2.1.2:
//! - the only bridge between the engine's `Progress` and the task
//!   state the snapshots read was a detached poll task in
//!   `run_http`; now the job publishes its `Progress` on the task
//!   and every snapshot syncs from it synchronously
//!   (`Task::sync_live`, called by the Tauri `list_tasks` path);
//! - `run_http` conflated "engine stopped for pause" with
//!   "finished", and `resume()` could not restart a run that was
//!   still winding down — the completion handler now restarts the
//!   run when a resume raced in.
//!
//! Harness: a Python ThreadingHTTPServer (same pattern as
//! tests/stall_recovery.rs) serving an 8 MiB patterned file slowly
//! enough that many snapshot polls land mid-download. Polls here
//! call `task.sync_live()` before reading the state — exactly what
//! the GUI's snapshot path does on every `list_tasks` call.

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
SLICE = 8192
DELAY = 0.04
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
        # Throttled body: ~200 KiB/s per connection, so the segmented
        # download stays in flight for several seconds.
        off = 0
        try:
            while off < len(body):
                n = min(SLICE, len(body)-off)
                self.wfile.write(body[off:off+n])
                self.wfile.flush()
                off += n
                if off < len(body):
                    time.sleep(DELAY)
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
    python3_command()
}

fn start_server() -> (std::process::Child, String) {
    // The sandbox proxy env vars would route localhost through a
    // proxy that cannot serve it; the engine must talk directly.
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
    (child, format!("http://127.0.0.1:{}/file.bin", port))
}

fn test_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("rdm-live-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// One snapshot read, performed exactly like the GUI's `list_tasks`:
/// sync the live engine progress into the state, then read it.
fn snapshot(task: &Arc<Task>) -> (u64, Status, usize) {
    task.sync_live();
    let st = &task.state;
    let complete = st
        .segments
        .lock()
        .unwrap()
        .iter()
        .filter(|s| **s >= 1.0)
        .count();
    (
        st.downloaded.load(Ordering::Relaxed),
        *st.status.lock().unwrap(),
        complete,
    )
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    downloaded: u64,
    complete_segments: usize,
    status: Status,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manager_http_task_publishes_live_progress() {
    let (mut child, url) = start_server();
    let dir = test_dir("progress");
    let mgr = Manager::new(Handle::current());
    let task = mgr.add(&url, Kind::Http, dir.clone(), "");

    // Poll snapshots repeatedly WITHOUT any pause/resume.
    let mut samples: Vec<Sample> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let (downloaded, status, complete_segments) = snapshot(&task);
        samples.push(Sample {
            downloaded,
            complete_segments,
            status,
        });
        if status == Status::Done || Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let _ = child.kill();

    let last = *samples.last().unwrap();
    assert_eq!(
        last.status,
        Status::Done,
        "download never finished; samples: {:?}",
        samples
    );
    assert_eq!(last.downloaded, SIZE, "final downloaded mismatch");

    // While the task was Running, the published state must MOVE —
    // downloaded bytes strictly increase between polls and the
    // completed-chunk count grows — with no pause/resume in between.
    let running: Vec<&Sample> = samples
        .iter()
        .filter(|s| s.status == Status::Running)
        .collect();
    assert!(
        running.len() >= 3,
        "expected several mid-flight polls, got {} running samples: {:?}",
        running.len(),
        samples
    );
    let mid: Vec<&&Sample> = running
        .iter()
        .filter(|s| s.downloaded > 0 && s.downloaded < SIZE)
        .collect();
    assert!(
        !mid.is_empty(),
        "no mid-flight sample ever showed partial progress: {:?}",
        samples
    );
    let bytes_grew = running
        .windows(2)
        .any(|w| w[1].downloaded > w[0].downloaded && w[0].downloaded > 0);
    assert!(
        bytes_grew,
        "downloaded bytes never increased between live polls: {:?}",
        samples
    );
    let chunks_grew = running
        .windows(2)
        .any(|w| w[1].complete_segments > w[0].complete_segments);
    assert!(
        chunks_grew,
        "completed-chunk count never grew between live polls: {:?}",
        samples
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_resume_race_does_not_lose_the_download() {
    let (mut child, url) = start_server();
    let dir = test_dir("race");
    let mgr = Manager::new(Handle::current());
    let task = mgr.add(&url, Kind::Http, dir.clone(), "");

    // Wait until the download is genuinely in flight.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (downloaded, _, _) = snapshot(&task);
        if downloaded > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "download never got going");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Pause and IMMEDIATELY resume: the resume lands while the old
    // run is still winding down (workers need at least one engine
    // supervisor cycle to notice the flag and exit), so `resume`
    // finds the run still marked active. On the broken code that
    // resume was swallowed: the old run parked the task half-done
    // and nothing ever restarted it.
    mgr.pause(&task);
    mgr.resume(&task);

    // The task must now run to completion entirely on its own.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (downloaded, status, _) = snapshot(&task);
        if status == Status::Done {
            assert_eq!(
                downloaded, SIZE,
                "task claims Done with a partial download"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "task never completed after the pause/resume race: \
             status {:?}, downloaded {}",
            status,
            downloaded
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let _ = child.kill();
    let _ = std::fs::remove_dir_all(&dir);
}
