# RDM — Flagship Features Build Notes

Date: 2026-12-05 · Status: `cargo build --release` **succeeds** (binary:
`target/release/rdm`). GUI (`gui.rs`) untouched except it still compiles
against the unchanged `Engine::download` signature.

## Implemented

### 1. Lazy-connection killer (`src/engine.rs`)
- Every worker connection registers a `ConnInfo` (cumulative bytes,
  start time, throughput samples, abort flag) in a shared registry.
- A monitor task samples each connection once per second and computes its
  rate over a sliding 3 s window. A connection is judged lazy when its
  rate is below `max(kill_floor_bps = 8 KiB/s, kill_ratio = 0.10 × mean
  rate of the other connections)` for `kill_strikes = 3` consecutive
  checks, after a 6 s grace period. The only connection is never killed.
- On a kill, the worker flushes the bytes it already wrote (chunk `got`
  only ever counts flushed bytes), un-claims the chunk, and drops the
  connection; the supervisor/worker loop reclaims the remaining range
  with a fresh connection — possibly on another mirror.
- `Progress.lazy_kills` counts kills; the CLI prints it after a download.

### 2. Multi-source / mirror downloads (`Engine::download_mirrors`)
- New API: `download_mirrors(&[urls], dir, pause, progress, cfg)`;
  `download` / `download_with_config` wrap it with one URL.
- `urls[0]` is the primary (file name + resume-state owner). Each extra
  mirror is probed and used only if it supports ranges and reports the
  exact same size; mismatched or unreachable mirrors are skipped.
- Workers round-robin across validated sources per chunk claim.
- CLI: `rdm download <url> --mirror <url> [--mirror <url>...]`;
  prints "Mirrors used: N" when > 1.

### 3. Hash-based duplicate detection (`src/dedupe.rs`)
- JSON index at `~/.rdm-index.json`: entries `{sha256, path, size, url?}`.
- `check_url(url, size)` → `Duplicate` when the URL was seen with the
  same size (stored hash trusted); `SizeMatch` when only the size
  matches. `check_hash(size, sha256)` does full hash comparison.
- CLI integration: before an HTTP download, a URL duplicate with the
  file still on disk short-circuits the download; after a download, the
  file is hashed, an identical earlier copy is reported, and the result
  is recorded. New subcommand: `rdm dedupe <file>` (hash + check +
  record).

### 4. SSD-protection mode (`EngineConfig::ssd_mode`)
- Writes are accumulated in memory and flushed in ≥ 4 MiB sequential
  positional writes (`flush_buffer`); chunk size grows to
  `clamp(total/32, 1 MiB, 16 MiB)`.
- The lazy killer is disabled in SSD mode (no re-claim churn).
- CLI: `rdm download <url> --ssd`. Config also carries the killer
  tunables (`lazy_kill`, `kill_floor_bps`, `kill_ratio`, grace, strikes).

### 5. ZIP selective download (`src/zipview.rs`)
- `list()`: two range requests (archive tail → EOCD, then the central
  directory) list entries with method + compressed/uncompressed sizes.
- `extract()` / `extract_by_name()`: fetches only the chosen entry's
  local header + compressed byte range; supports stored (0) and deflate
  (8, via `flate2`). Entry names are sanitized against path traversal.
- CLI: `rdm zip-list <url>`, `rdm zip-get <url> <entry> [-d dir]`.
- **Verified live** against a local range-capable server: listing plus
  extraction of one deflated and one stored entry both correct.

### 6. Dead-link revival (`src/revive.rs`)
- `revive(engine, url, filename, size, sha256)` → ranked `Candidate`s:
  the original URL if it answers again (score 100), Wayback Machine CDX
  captures of the exact URL (80↓), then CDX captures of the same file
  name on any host (50↓), newest first, max 20.
- Fully best-effort/offline-safe: any network failure yields an empty
  (or shorter) list, never an error.
- CLI: `rdm revive <url> [--name <filename>] [--size <bytes>]`.

## Limitations / notes
- ZIP64 archives are rejected with a clear error (0xFFFFFFFF size/offset
  placeholders are not resolved).
- Revive's `size`/`sha256` parameters are accepted but not used for
  filtering: the CDX API carries no sizes, and Wayback digests are
  SHA-1-based, so a SHA-256 cannot be compared against them. Candidates
  should be probed/downloaded and then passed through the dedupe hash
  check for certainty.
- The lazy killer and mirror paths compile and follow the existing
  claim/resume model; they were live-tested afterwards — see
  "Live tests" below.
- Dedupe is wired into the CLI HTTP path; the GUI/Manager does not
  consult the index yet (planned with the GUI step).
- One environment quirk found while testing: the engine honours
  `HTTPS_PROXY`-style env vars, so `localhost` test servers need
  `NO_PROXY` set (reqwest does not apply `no_proxy` to a manually-set
  proxy). Not changed — normal browser-like behaviour for real URLs.
- 7 compiler warnings remain (unused imports/fields, e.g. the
  pre-existing `futures_util::StreamExt` import in engine.rs); none are
  errors.

## Live tests (2026-12-05, follow-up session)

Harness: a throwaway Python-stdlib `ThreadingHTTPServer` with Range
support and per-TCP-connection throttling (connections selected by
accept index are slowed; JSON-lines log of every request and
per-connection byte counts). Test files were `/dev/urandom` data,
removed after the runs; the test entries were also purged from
`~/.rdm-index.json`.

**Environment finding (not an engine change):** with this VM's proxy
env vars set, `NO_PROXY=127.0.0.1,localhost` did **not** make the
engine bypass the proxy for localhost — `Engine::new`'s manually built
`reqwest::Proxy::all` never consults `no_proxy`, as noted in the
limitations above. A first run hung > 2 min with zero requests reaching
the local server. The tests below were therefore run with the proxy
env vars unset for the `rdm` process (and `NO_PROXY` set anyway). If
localhost bypass is ever wanted, the fix is an explicit
`.no_proxy(...)` on that proxy; it does not affect the killer/mirror
verdicts. No engine code was changed in this session.

### Test A — lazy-connection killer: PASS
- 96 MiB file, source sha256
  `29b80249bebe24455cb6b4abfcb06ae21238596fa87b774a41e12b4ccd0a846c`.
  One server: connections #2 and #5 throttled to 16 KiB/s, all others
  384 KiB/s (threshold for a slow connection ≈ max(8 KiB/s, 10% ×
  ~384 KiB/s) ≈ 38 KiB/s, so 16 KiB/s is fairly judged lazy).
- Run 1 (server-log evidence): both slow connections were aborted
  client-side after exactly 192,512 bytes each (~11.7 s at 16 KiB/s —
  consistent with 6 s grace + 3 strikes + the 3 s rate window); the
  chunk remainders were re-fetched over fast connections. Download
  completed in 19.6 s, sha256 of the result matched the source.
- Run 2 (fresh server, new URL, full CLI output captured): CLI printed
  **"Lazy connections killed & respawned: 2"**; 96.0 MB in 19.0 s
  (avg 5.0 MB/s); sha256 matched again. Bonus: dedupe correctly
  reported run 1's identical file.
- `lazy_kills = 2 > 0`, hash match: yes.

### Test B — multi-source / mirrors: PASS
- 24 MiB file, source sha256
  `a32bc7a041f591cd578182d80bfa2ce106b2885201093a1c3e91d6a0d32e843f`.
  Two servers (ports 18721 / 18722), 1 MiB/s per connection each;
  `rdm download <primary> --mirror <second>`.
- CLI printed **"Mirrors used: 2"**; 24.0 MB in 3.4 s (avg 7.1 MB/s);
  sha256 of the result matched the source.
- Server logs: primary served 32 payload range requests /
  12,582,914 bytes; mirror served 32 payload range requests /
  12,582,913 bytes — an even 50/50 split (plus 1-byte probes).
  Both servers genuinely served payload: yes.

### Bugs
- None found in the killer or mirror paths; no engine fix was needed
  and no engine code was modified. The only issue encountered was the
  pre-existing, documented `NO_PROXY` behaviour described above.

## GUI (2026-12-05, second step)

`src/gui.rs` fully rewritten (egui/eframe 0.29, ~1,670 lines) implementing
the approved HTML-mock design. `cargo build --release` **succeeds**
(binary 24,206,472 bytes). The GUI was compile-verified only — this VM is
headless, so no visual smoke test was possible.

### Fully wired
- **Downloads view**: add bar (auto-classify: magnet→torrent, video
  hosts→yt-dlp, `.zip`→selective offer, else HTTP; quality combo),
  speed card (big live total, session volume / session peak / RAM from
  `/proc/self/status`, painter-drawn line chart over 120 samples,
  segment-block bar of the first active download), and download cards
  (type chip, accent progress bar, stats row with ETA, pause/resume,
  delete, open-folder when done) — all driven by the real `Manager`;
  adding starts a real download on the tokio runtime, pause sets the
  engine pause flag, resume re-runs with sidecar resume.
- **Detail view** (click a card): per-task speed chart + segment bar,
  chips (total / downloaded / connections / sources / ETA), copy link
  (`ctx.copy_text`), open folder (explorer/open/xdg-open per OS),
  pause/resume, delete, and **check health / revive** — runs
  `revive::revive` live and each candidate can start a mirrored
  download via `Manager::add_with_mirrors`.
- **ZIP selective**: adding a `.zip` URL lists entries via `zipview`
  in a window; «فقط این» extracts just that entry and registers it as
  a completed task (`Manager::note_task`); fallback button downloads
  the whole archive.
- **Settings** (دانلود، سرعت و اتصال، قابلیت‌ها، زمان‌بندی، ویدیو و
  تورنت، سیستم) persist to JSON at `~/.config/rdm/settings.json`
  (Windows: `%APPDATA%\RDM\settings.json`). Wired into the engine via
  `Manager`: lazy killer on/off + kill threshold → `EngineConfig`,
  SSD mode → `EngineConfig`, dedupe toggle → Manager gate (pre-check
  `check_url` short-circuit + post-download hash/record, verdicts
  surface as a note on the card), multi-source toggle → mirror gate,
  categorize toggle → existing Manager flag.
- **Chrome**: header with 6 accent swatches (#CC3333, #006994,
  #1F6F8B, #8A9A5B, #9CAF88, #4F7942) applied to bars/buttons/chart,
  light/dark toggle (egui visuals), FA/EN toggle (full string
  dictionary; header/rows flip layout direction — egui has no true
  RTL mirroring, so this is direction-flag level), bottom pill nav
  with exactly دانلودها / تنظیمات.
- **Font**: Vazirmatn Regular+Bold downloaded from the jsdelivr CDN
  into `assets/` and embedded with `include_bytes!` (registered in
  `FontDefinitions`, bold family used for headings/numbers).

### Stored-but-partial (honest list)
- HTTP/3 toggle: stored only — this reqwest build has no HTTP/3.
- Download speed limit, bandwidth autopilot + cap %, scheduling
  window, torrent upload limit: stored in settings, not enforced by
  the engine yet.
- SSD buffer MB field: display/stored value; the engine's SSD flush
  chunk is fixed at ≥ 4 MiB.
- «احیای خودکار» toggle: stored; revival currently runs manually
  from the detail page.

### Additive changes outside gui.rs
- `engine.rs`: `Progress.segments` (per-chunk fractions) published at
  chunk-map build and refreshed by the existing 2 s flush task —
  feeds the GUI segment bars. No behaviour change.
- `tasks.rs`: `Manager.config` (`EngineConfig`), `dedupe` /
  `multi_source` gates, `Task.mirrors` + `add_with_mirrors`,
  `TaskState.segments/mirrors_used/lazy_kills/note`, `note_task`,
  and the dedupe wiring described above.

## Windows build + benchmark (2026-12-05)

### Windows cross-compile — SUCCESS
- Toolchain: `rustup target add x86_64-pc-windows-gnu` (rustc 1.100.1)
  + `apt-get install -y gcc-mingw-w64-x86-64` (mingw-w64 GCC 13.2.0,
  `/usr/bin/x86_64-w64-mingw32-gcc` as linker).
- `cargo build --release --target x86_64-pc-windows-gnu` succeeded in
  6m 44s with warnings only (16, same class as the Linux build).
- **No source changes were needed.** The code was already portable:
  positional writes were cfg-gated (`#[cfg(unix)] FileExt` /
  `#[cfg(windows)]` seek-write in `engine.rs`), the folder opener is
  per-OS in `gui.rs`, and the two `/proc/self/status` VmHWM reads
  (`main.rs`, `gui.rs`) compile on Windows and fail soft to `None` at
  runtime (the file simply does not exist there), so peak-RSS display
  is a no-op on Windows. The Linux build was re-verified green after
  the cross-build.
- Artifact: `target/x86_64-pc-windows-gnu/release/rdm.exe` =
  21,458,954 bytes; after `x86_64-w64-mingw32-strip` (−32%) =
  **14,620,672 bytes**, copied to `~/workspace/your_files/rdm/RDM.exe`
  (verified PE32+ x86-64 console executable). The exe could not be
  run here (no Windows/wine on this VM), so it is build-verified only,
  not smoke-tested.

### Benchmark — 20 s time-boxed, same URL, same proxy (Linux binary)
- Target: `https://mirrors.edge.kernel.org/ubuntu-releases/24.04/ubuntu-24.04.3-live-server-amd64.iso`
  (3,303,444,480 bytes, range-capable). Both methods ran for exactly
  20 s wall-clock through this VM's shared egress proxy (env
  `HTTPS_PROXY`, honoured by both the engine and curl), back to back
  on an otherwise idle machine. Test files were deleted afterwards.
- **Method A — RDM segmented** (`rdm download <url>`): bytes written
  per the resume sidecar (Σ `chunks[].got`) = **46,405,000 bytes**
  (≈ 2.32 MB/s average); the CLI live-progress counter read ≈ 47.1 MB
  at kill time (difference = bytes received but not yet flushed to
  the sidecar). Connections ramped 8 → 24 during the window; the
  window includes probe + ramp-up. **Peak RSS (VmHWM, polled from
  /proc during the run) = 20,128 KiB ≈ 19.7 MiB.**
- **Method B — single-connection curl** (`curl --max-time 20`):
  **46,595,686 bytes** (≈ 2.33 MB/s).
- **Verdict, no cherry-picking: a tie.** Curl's single connection
  matched RDM's segmented total within ~0.4% (curl marginally ahead
  of the sidecar figure, marginally behind the progress-counter
  figure). Both sat at ≈ 2.3 MB/s the whole time, which points to
  the shared egress proxy — not either downloader — being the
  bottleneck on this link: with per-connection throughput not
  constrained by the server, extra connections have nothing to gain.
  This run therefore does **not** demonstrate a speed advantage for
  segmentation; that claim would need a link where a single
  connection is throttled below the link's capacity (as in the
  earlier local-server live tests). RDM's measured peak memory,
  ~20 MB RSS for the CLI engine run, is the solid number from this
  benchmark.

## v1.1 launch fix (2026-12-05) — "CMD windows open, no program appears"

Field report: on the user's Windows laptop (HP Elite X2, older Intel
iGPU), double-clicking the shipped `RDM.exe` opened several console
(CMD) windows and the GUI never appeared. Root causes addressed:

1. **Console subsystem.** The exe was a PE console executable
   (subsystem 3), so every launch came with a console window and the
   app looked like a command-line tool. Fix: `src/main.rs` now carries
   `#![cfg_attr(all(windows, not(debug_assertions)),
   windows_subsystem = "windows")]`. Verified in the shipped binary:
   `objdump` reports **Subsystem 00000002 (Windows GUI)** (was CUI).
   CLI use is preserved: when arguments are present, `main` calls
   `AttachConsole(ATTACH_PARENT_PROCESS)` (tiny `extern "system"`
   declaration, no new dependency) before any output, so running
   `RDM.exe help` / `download …` from cmd/PowerShell still prints
   normally (std resolves its std handles lazily, after the attach).
2. **Renderer compatibility.** `eframe::NativeOptions` now forces
   `renderer: eframe::Renderer::Glow` (OpenGL) explicitly, and the
   viewport got a title + a 640×420 minimum size. The crate only ever
   compiled the Glow backend (`wgpu` was never enabled), so if the
   window still failed to appear it was most plausibly GL context
   creation on the old Intel driver — Glow is the most compatible
   path eframe offers there.
3. **Diagnostics (`src/diag.rs`, new).** A panic hook plus startup
   logging now write to **`rdm.log` next to the exe** (temp-dir
   fallback). Every launch logs the arg count, exe path, chosen mode
   (GUI/CLI + command), GUI success ("GUI exited normally") or failure
   ("GUI FAILED to start: <error>"), and any panic with its message
   and source location. If `run_native` returns an error, the user
   additionally gets a native `MessageBoxW` error dialog naming the
   error and the log path — a failed launch can no longer be silent.
   **If v1.1 still fails on the laptop, `rdm.log` will contain the
   exact eframe/GL error or panic** — that file is the next report to
   ask for. Smoke-tested on Linux: `rdm help` writes the two startup
   lines beside the binary as designed.
4. **Arg parsing re-verified:** with zero arguments the process takes
   the GUI branch before any CLI matching, and `std::env::args` works
   unchanged under the GUI subsystem.

Builds: Linux `cargo build --release` green; Windows GNU cross-build
green (warnings only, same class as before). New stripped artifact:
**14,628,352 bytes** (was 14,620,672), replaced at
`~/workspace/your_files/rdm/RDM.exe`. Still build-verified only — no
Windows/wine on this VM — but now a failed launch is self-reporting
via `rdm.log` + the error dialog.

## v1.2 font fix (2026-12-05)

**Symptom (from the user's rdm.log):** the v1.1 exe panicked instantly on
launch, before any window:
`PANIC: FontFamily::Name("vazir-bold") is not bound to any fonts` at
epaint-0.29.1 `src/text/fonts.rs:631`.

**Root cause:** the font *registration* was correct all along — both
Vazirmatn TTFs were in `font_data`, "vazir" headed the Proportional and
Monospace lists, and `FontFamily::Name("vazir-bold")` was bound to
`["vazir-bold", "vazir"]`. The bug was *timing*: `install_fonts` was
called lazily at the top of the first `App::update()` (behind a
`fonts_done` flag). `ctx.set_fonts` only takes effect from the next
frame's pass — the first frame still lays out against the default font
definitions, so the header's `bold(30.0)` text (which uses
`FontFamily::Name("vazir-bold")`) hit epaint's unbound-family panic
during first-frame layout.

**Fix:**
- `src/gui.rs`: split registration into `font_definitions()` +
  `pub(crate) install_fonts()`; added an explicit
  `FontFamily::Name("vazir")` family entry alongside `"vazir-bold"` so
  every named family used in the code is bound. Removed the `fonts_done`
  field and the lazy in-`update()` install. Audit: no other
  `FontFamily::Name` / `TextStyle::Name` usages exist in `src/`.
- `src/main.rs`: the eframe creation closure now calls
  `gui::install_fonts(&cc.egui_ctx)` **before** `App::new`, i.e. before
  the first frame is laid out.

**Verification (headless, real):** added
`gui::font_binding_tests::vazir_families_are_bound_and_layout_works` —
builds `epaint::Fonts` from the app's own `font_definitions()` and lays
out `bold(30.0)` + `Name("vazir")` text, then runs a full egui pass with
fonts installed pre-frame exactly as main.rs now does. The test was
proven to guard the regression: temporarily reverting it to the old
install-inside-`update()` flow reproduced the user's exact panic (same
message, same fonts.rs:631:40); with the fix it passes.

**Builds:** Linux `cargo build --release` green; Windows GNU
cross-build green; stripped exe replaced at
`~/workspace/your_files/rdm/RDM.exe` — **14,631,936 bytes**
(objdump: Subsystem 00000002, Windows GUI). Still build-verified only
(no Windows/wine on this VM); if it fails again, `rdm.log` next to the
exe will carry the new panic.

## v2.0 Tauri migration (2026-12-05) — egui retired

**Why:** v1.2 finally opened a window on the user's laptop, but egui
cannot shape Arabic/Persian text (no bidi/reshaping — the UI rendered
unshaped and reversed) and the main content below the header never
laid out. The user approved the pivot: the shell becomes **Tauri v2**
with the already-approved HTML design as the frontend (real browser
text shaping/RTL) and the Rust engine completely unchanged.

**Architecture:**
- Root crate is now a **library** (`src/lib.rs`): `engine`, `dedupe`,
  `zipview`, `revive`, `torrent`, `ytdlp`, `tasks`, `diag`, and
  `settings` (the egui settings model moved verbatim out of gui.rs —
  same JSON shape, same file: `%APPDATA%\RDM\settings.json` /
  `~/.config/rdm/settings.json`; `Settings::apply(&Manager)` is the
  old `sync_manager`, unchanged mapping). The CLI is
  `src/bin/rdm-cli.rs` (old main.rs minus the GUI branch).
  `src/gui.rs` and the eframe/egui dependencies are **deleted**.
  Root `Cargo.toml` declares `[workspace] exclude = ["src-tauri"]` so
  the shell can never break the library/CLI build.
- `src-tauri/` is its own crate (binary **`rdm-tauri`**) with a path
  dependency on the library. `tauri.conf.json`: productName RDM,
  identifier `art.miors.rdm`, one 1100×760 window (min 640×480),
  `frontendDist = ../ui`, `withGlobalTauri = true`, bundle inactive
  (CI builds `--no-bundle`). `capabilities/default.json` grants only
  `core:default` — the app uses no shell/fs/dialog plugins, only its
  own commands. Release Windows builds use the GUI subsystem
  (`windows_subsystem = "windows"` in non-debug), and `diag` logging
  (rdm.log next to the exe + panic hook) is wired into the Tauri main
  exactly as before.
- **Command surface** (`src-tauri/src/main.rs`, all over the existing
  `Manager`): `add_task(url, opts{quality, mirrors, dir})` (classifies
  via `tasks::classify`, same as the CLI), `pause_task` (sets the
  task's pause flag — the Manager has no pause method; same mechanism
  the egui GUI used), `resume_task`, `remove_task`, `list_tasks`
  (full snapshot: id, name, kind, url, dir, path, state, error, total,
  downloaded, pct, speed_bps, eta_secs, connections, per-chunk segment
  fractions, mirrors_used, lazy_kills, note), `zip_list`, `zip_get`
  (extract + `note_task`), `revive`, `start_revived` (re-adds the
  original URL with the candidate as mirror), `get_settings`,
  `save_settings` (apply → persist), `default_settings`,
  `open_folder`, `app_stats` (process RSS: Linux /proc, Windows
  K32GetProcessMemoryInfo).
- **Frontend** (`ui/index.html` = the approved design file, visuals
  untouched): the mock data array and timers are gone. The page polls
  `list_tasks` every 500 ms and re-renders (in-place updates when the
  task set is unchanged), drives the speed card/chart/segment blocks
  from live aggregates + the first running task's real segment
  fractions, and the detail view from the per-task snapshot (its chart
  is that task's own speed history). ZIP add → `zip_list` populates
  the Features-section list with the archive's real entries («فقط
  این» → `zip_get`; a whole-file row → `add_task`). Detail-view
  «verify» on an errored task → `revive` candidates rendered inline
  with per-candidate start buttons (`start_revived`). Copy uses
  `navigator.clipboard` frontend-side. Settings controls bound to the
  backend settings via `data-set` attributes (toggles: dedupe,
  categorize, multi_source, http3, lazy_kill, revive_auto, autopilot,
  schedule_enabled, ssd_mode — duplicates across sections stay in
  sync) and by id (folder, speed cap, kill threshold, game cap, SSD
  buffer, quality, torrent upload cap, schedule window); accent,
  dark/light and FA/EN persist into the same settings file. If the
  page is opened outside Tauri (plain browser), invokes fall back to
  no-ops/defaults so the design still renders.

**Verified locally (this VM):**
- Root `cargo build --release` green; `rdm-cli help` and a live
  `rdm-cli probe` against kernel.org both work.
- System libs installed (webkit2gtk-4.1 2.52.6, gtk 3.24.41, soup
  3.4.4). One environment workaround: the VM's local `libzstd1
  (+hatch2)` build blocked `libzstd-dev`; a shim deb with the real
  dev files and a version string matching the installed lib was
  installed via dpkg — contained and reversible (`dpkg -r
  libzstd-dev`).
- `src-tauri`: `cargo check` green and a **full `cargo build`
  links** a real Linux ELF binary. Headless smoke run: startup log
  written, settings loaded from `~/.config/rdm/settings.json`,
  Manager initialized; it then stops at GTK init because this VM has
  no display — an environment limit, not a code failure.
- Frontend JS passes `node --check`; all 16 settings toggles carry
  `data-set` bindings (grep-verified).

**CI-only / not verified here:** the Windows exe itself. The
rewritten `.github/workflows/build.yml` (windows-latest: Rust +
Node 20 + `@tauri-apps/cli@^2`, `npx tauri build --no-bundle` in
src-tauri) produces `src-tauri/target/release/rdm-tauri.exe`, staged
and uploaded as artifact **RDM-windows → RDM.exe**. Like every
previous build, it is build-verified only until the user runs it on
his laptop (no Windows/wine on this VM). Note the Tauri exe needs the
WebView2 runtime on Windows (preinstalled on Windows 11 / current
Windows 10).

**Partial wiring (honest list, same status as the egui build):** the
settings fields HTTP/3, speed cap, autopilot + cap, scheduling window,
torrent upload cap, SSD buffer MB and auto-revive are persisted and
(in the wired cases) applied to the Manager, but the engine still
does not enforce them — reqwest here has no HTTP/3, and the
scheduler/autopilot/limiters were never implemented in the engine.
Frontend-only controls with no backend field at all (connections per
file, chunk size, retry count, proxy select, output format, subtitle
options, torrent port/DHT/seeding, schedule day chips, and the
unbound notification/startup/clipboard toggles) keep the mock's
UI-only behaviour. Engine limitations from the sections above
(resume races, hash index trust, ZIP64 rejection, revive ranking)
are unchanged.
