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

## User-reported issues — first Tauri run on Amir's laptop (2026-12-05 23:29, PARKED by Amir: "keep these, we'll fix later")
1. **CRITICAL — cancelled download marked complete, file corrupt.** Amir cancelled a download halfway; the app showed it as fully downloaded ("already downloaded: C:\Users\amir\Downloads\RDM\Video\Momentum.2015...mkv", 1.4 GB, 100%) and the file would not open. Suspected root cause: the engine preallocates the target file at full size, so the dedupe pre-check (URL + on-disk size match) cannot distinguish a partial preallocated file from a complete one; a leftover `.rdm.json` resume sidecar existing should mean INCOMPLETE. Fix direction: dedupe verdict must require hash verification or absence of a resume sidecar; cancel must leave task state paused/cancelled, never complete.
2. **Header area messy/disorganized** (his screenshot, dark mode): the top section (title, swatch row, add bar, the از کلیپ‌بورد / زمان‌بندی / تنظیمات pill row) looks unordered to him — needs a layout tidy-up pass.
3. **No folder picker.** Choosing a download folder does not open a folder dialog; the user must type the path/name manually. Fix: wire a real folder-picker (Tauri dialog plugin or rfd) to the folder buttons.
4. General "یکم ایراد داره" — minor glitches, unspecified; ask for specifics when the fix round starts.
5. **Feature request (Amir, 2026-12-05 23:31): automatic clipboard watch.** When the user copies a download link or magnet, RDM should detect it and offer a prompt ("this link/magnet — download it?") instead of requiring manual paste. Same fix round as items 1–4.
6. **Slow start / slow stop (Amir, 2026-12-05 23:32).** Downloads ramp up slowly at the start (not slow overall — slow to REACH speed) and pause/stop also takes effect slowly. Suspects: adaptive worker ramp 8→24 is gradual, startup probing/resume checks add latency; pause waits on in-flight connections with long read timeouts before honoring the flag. Fix direction: faster initial connection burst, shorter/cancellable in-flight reads on pause.
7. **Torrent speed readout stuck at 0.0 (Amir, 2026-12-05 23:33).** On the Big Buck Bunny magnet the detail view showed 0.0 MB/s the whole time while bytes were in fact arriving (18.5 MB landed) — the torrent speed telemetry is not being computed/polled into the UI. Torrent throughput itself was also slow on that swarm; investigate both in the fix round (speed sampling for torrent tasks; peer/DHT/tracker defaults).
8. **Torrent pause/stop does not work (Amir, 2026-12-05 23:33).** The torrent task ignored pause/stop; Amir had to DELETE the task to halt it. Suspected cause: the pause flag is wired to the HTTP engine path only; torrent tasks need the librqbit handle's pause called through the Manager. Priority fix in the fix round.
   - Addendum (23:35): after deleting the torrent task, Amir found the file COMPLETE in the folder — i.e. remove_task also does not stop the librqbit session (it kept downloading in the background), and the broken telemetry (item 7) had hidden how far it really was. Same fix: Manager must own the torrent handle lifecycle (pause/resume/delete all call through to librqbit).
9. **Bottom nav should float (Amir, 2026-12-05 23:36).** The دانلودها/تنظیمات pill bar is in-flow at the very end of the page, so with a long list he must scroll all the way down to reach it. Fix: position:fixed floating pill nav (with enough bottom padding on the content so it never covers the last card's buttons).
10. **Plus icon on the دانلود button is nearly invisible (Amir, 2026-12-05 23:37).** The + is light grey/lavender on the sage-green accent pill — no contrast. Fix: render it in the on-accent foreground (same dark tone as the «دانلود» label) and check the same class of icon contrast across accent themes.
11. **ZIP add must offer BOTH paths clearly (Amir, 2026-12-05 23:39).** When a .zip link is added, Amir may want the whole archive as a normal download, not the file-by-file selective flow. The choice (دانلود کامل زیپ / انتخاب فایل‌ها) must be obvious at add time; never force selective.
12. **Group ZIP-extracted files into a collapsible parent card (Amir, 2026-12-05 23:41).** Each selectively-extracted entry currently becomes its own full task card, making the list very long. Fix: child tasks from one archive nest under the parent ZIP card with an expand/collapse arrow. Related visible defect: the same entry (class.akismet-rest-api.php) appears as 3 separate tasks — repeated «فقط این» on one entry must not spawn duplicate tasks (focus/dedupe the existing one).
13. **HIGH — HTTP download stalls mid-way and never recovers (confirmed by Amir, 2026-12-05 23:41).** The WordPress ZIP stopped at 17.8/35.5 MB: speed 0.0, segments "17 complete · 0 in progress · 16 queued" — all workers gone while chunks remain queued, no error shown, task sits forever. Suspects: worker error paths (403/429/throttle from the CDN) that exit without re-queue/retry, or a claim deadlock. The engine must detect "queued chunks + zero active workers" and respawn/retry with backoff, and surface an error if the server is refusing.
   - Correction from Amir (23:42): the collapse request is GENERAL, not ZIP-specific — the whole downloads list gets long with many downloads. Scope: list-level organization for ALL tasks (e.g. collapsible status groups — در حال دانلود / کامل‌شده — and/or compact collapsed cards for completed items), with the ZIP-children grouping as one instance of it.
   - Second reproduction (23:46, archive.org, NightOfTheLivingDeadRemasteredHD.mp4): 100.4/570.6 MB in, then total death — 24 connections shown, pieces "0 done · 24 downloading · 12 queued", speed flat 0.0 for 60s+ (chart empty). Amir: «یهو میمیره» (it suddenly dies). Signature: ALL connections hang simultaneously and nothing revives them — the lazy killer does not rescue a uniformly-stalled pool (suspect: connections stuck pre-first-byte / in response-wait where no byte samples register, or the abort path never fires). This is the #1 fix-round priority: per-connection stall timeout + respawn regardless of pool mean, plus a watchdog that restarts dead workers.
14. **ZIP browser panel can't be dismissed (Amir, 2026-12-05 23:47).** After using the selective-ZIP listing (Settings → Features), the loaded archive's entry list stays there with no way to clear it. Fix: a ✕/حذف control on the ZIP panel that unloads the archive and clears the list.
15. **HIGH — Task list does not survive an app restart (Amir's test, 2026-12-05 23:50).** He closed and reopened RDM: the list is completely empty («اینجا چیزی نیست») — in-progress and completed tasks all gone. The Manager holds tasks in memory only; nothing persists them. Fix: persist the task list (JSON in %APPDATA%\RDM) on every change, restore on launch, and let restored in-progress tasks resume from their `.rdm.json` sidecars.
16. **Video downloads fail on Windows — yt-dlp not bundled (reported 2026-12-05 23:53).** The ytdlp module shells out to a system `yt-dlp` executable; Amir's laptop has none, so the video feature fails outright there (his test link did not download). Fix round: bundle yt-dlp (and ffmpeg) with the app or download them on first use, and surface a clear error when the extractor itself refuses a site.
   - Confirmed 23:54: a YouTube link fails the same way — video path is fully dead on Windows until yt-dlp/ffmpeg are bundled.
   - Decision (Amir, 2026-12-05 23:54): do NOT bundle yt-dlp/ffmpeg into the exe. On first video download, the app fetches them once into its AppData tools folder and reuses them afterwards — exe stays ~18 MB.
17. **Proxy setting does nothing (Amir, 2026-12-06 00:01).** The proxy fields in Settings are stored but never reach the engine — downloads ignore the in-app proxy entirely. Fix: pass the settings proxy into the engine's client builder (http/https/socks as supported by reqwest), honor a no-proxy list, and apply on save without restart.
18. **STANDING RULE (Amir, 2026-12-06 00:02): «هیچی ظاهری نباشه» — nothing in the app may be decorative.** Every control in the UI must either work for real or be removed. Applies to the known stored-but-partial set (HTTP/3 toggle, speed cap, bandwidth autopilot, scheduling, torrent upload cap, SSD buffer value, auto-revive) and the frontend-only set (connections/chunk/retry/format/subtitles/torrent port/day chips/notifications): wire each into the engine, or delete the control from the UI. The fix-round report must state, per control, wired or removed.

## Fix round v2.1 (2026-12-06) — per-item results

1. **Dedupe false-complete — FIXED.** A dedupe "duplicate" verdict now
   completes a task only when the existing file (a) has NO live
   `.rdm.json` resume sidecar and (b) hash-verifies (SHA-256) against
   the index entry. Size-only matches never complete anything. Applied
   in both the Manager (GUI) and the CLI. `engine::has_resume_sidecar`
   + `engine::sidecar_progress` helpers added.
2. **Header tidy — DONE.** Title size clamped (46–64px), header row
   vertically centered, accent swatches pushed to the end of the sub
   row, add bar spacing tightened — one ordered column at 2560px.
3. **Folder picker — FIXED.** New `pick_folder` Tauri command (rfd
   native dialog); the «انتخاب پوشه…» button opens it and saves the
   chosen path into settings.
4. **Minor glitches — PARTIAL.** No specifics were ever provided;
   this round's UI pass (contrast, floating nav, grouping) covers the
   visible classes of glitches. Needs Amir's specifics for more.
5. **Clipboard watch — FIXED.** New `clipboard_text` command
   (arboard); when the (now wired) clipboard-monitor setting is on,
   the UI polls every 1.5 s and shows «این لینک رو دانلود کنیم؟» with
   دانلود / رد کردن. It never auto-starts a download.
6. **Slow start / slow stop — FIXED.** Downloads now start at the
   full configured worker count immediately (the gradual ramp task
   was removed); all engine I/O is sliced at 500 ms so pause/stop is
   honored within ~500 ms instead of waiting out a chunk.
7. **Torrent telemetry — FIXED.** The Manager polls the live librqbit
   handle: speed (librqbit estimator with byte-delta fallback),
   downloaded/total bytes, live peer count, and a ≤256-bucket piece
   map (prefix-fill approximation — librqbit's public stats expose
   the checked-piece count, not a per-piece bitfield).
8. **Torrent lifecycle — FIXED.** The Manager owns a `TorrentJob`
   (session + handle). Pause calls `Session::pause`, resume calls
   `Session::unpause`, remove calls `Session::delete` (files kept).
   No more background downloads after delete.
9. **Floating bottom nav — FIXED (+ addendum).** `position:fixed`
   pill, page bottom padding 120px, toast raised above it. Addendum:
   «دانلودها» acts as home from anywhere (closes detail/settings),
   «تنظیمات» opens settings — the existing showView wiring does
   exactly this and was verified.
10. **Plus icon contrast — FIXED.** New `--accent-fg` variable: dark
    foreground on the light sage/moss accents, white on the dark
    ones, applied to the add button, active tabs, settings nav,
    ZIP «فقط این» buttons and primary action buttons.
11. **ZIP add choice — FIXED.** Adding a .zip link now shows a choice
    card: «دانلود کامل زیپ» (normal task) or «انتخاب فایل‌ها»
    (selective flow). Selective is never forced.
12. **List organization — FIXED.** The downloads list renders
    collapsible status groups (در حال دانلود / کامل‌شده) for ALL
    tasks; selective-ZIP children nest under their parent archive
    card (indented). Repeated «فقط این» is deduped three ways:
    frontend got-set, backend (parent, entry) lookup, and
    (archive URL, entry) lookup when no parent task exists.
13. **HTTP stall — FIXED + regression-tested.** Per-connection hard
    stall timeout (default 10 s, no bytes → drop + reclaim the range
    regardless of pool state), sliced 500 ms I/O, per-chunk retry
    budget (default 10) with exponential backoff, fatal-vs-retry
    outcome split (404/410/416 fatal; 429/5xx/stall/early-close
    retry), worker supervision that only spawns while claimable work
    exists, and the error surfaces on the task when the budget is
    exhausted. `tests/stall_recovery.rs`: a Python harness hangs
    mid-body on the first 12 large range requests of an 8 MiB file —
    the download completes, content matches byte-for-byte, and the
    watchdog's kill counter is > 0 (8.5 s).
14. **ZIP panel dismiss — FIXED.** The loaded-archive header row now
    has a «پاک کردن» (✕) control that unloads the archive and
    restores the panel's original content.
15. **Task persistence — FIXED.** Tasks serialize to `tasks.json`
    next to settings.json on every change plus a 2 s periodic saver
    (atomic tmp+rename). On launch: running tasks auto-resume (HTTP
    from sidecars; gated by the auto-resume setting), paused stay
    paused (progress restored from the sidecar), done/error restore
    as-is. Unit-tested roundtrip.
16. **Video tools — FIXED (Amir's no-bundle decision).** First video
    task fetches yt-dlp (GitHub release asset per OS) and, on
    Windows, a light ffmpeg essentials build into the app-data
    `tools/` folder, with progress notes on the task; later runs
    reuse them (tools dir first, then PATH). Extractor stderr is
    surfaced on the task. Format + subtitles options are wired into
    the yt-dlp arguments (`--ffmpeg-location` included).
17. **Proxy — FIXED.** `Engine` now holds the reqwest client behind
    an RwLock; `Settings::apply` calls `engine.apply_proxy(mode,
    addr, bypass)` on every save — no restart. Modes: system (env
    vars, previous behaviour), none (direct), http, socks5 (manual
    address + no-proxy list honored via `reqwest::NoProxy`).

### «هیچی ظاهری نباشه» audit (item 18) — every control, wired or removed

WIRED (genuinely affects the engine):
- Speed cap → `EngineConfig.speed_limit_bps` + a throttle in the
  chunk writer keyed on total downloaded bytes.
- Connections per file → `EngineConfig.max_workers`.
- Chunk size → `EngineConfig.chunk_bytes` (0 = adaptive, clamped).
- Retry count → `EngineConfig.max_chunk_retries`.
- Proxy mode/address/bypass → item 17 above.
- Video quality → yt-dlp `-f` selector (as before, now via
  `VideoOptions`); subtitles toggle/language/embed → real yt-dlp
  flags (`--write-subs`, `--write-auto-subs`, `--sub-langs`,
  `--embed-subs`).
- Torrent upload cap → librqbit `SessionOptions.ratelimits`.
- Torrent port → `SessionOptions.listen_port_range`; DHT toggle →
  `disable_dht`; seed-after → finished sessions stay alive.
- SSD buffer size → `EngineConfig.ssd_flush_bytes` (the value is
  also shown truthfully in the SSD rows).
- Auto-revive → on HTTP error the Manager searches revive
  candidates once and starts the best as a new task.
- Auto-resume (startup) → gates restore auto-resume (item 15).
- Auto-rename → `EngineConfig.auto_rename` ("name (1).ext", and a
  candidate with a live sidecar is resumed instead).
- Clipboard monitor → gates the item 5 watcher.
- Notifications → completion toast + Web Notification attempt;
  completion sound → WebAudio beep. Both fire on real
  running→done transitions observed in polling.
- Settings search pill → real text filter over the setting rows.
- Detail «بررسی سلامت فایل» → real backend SHA-256 (`hash_file`
  command), shown in the detail view; errored tasks keep the
  revive flow.
- Lazy killer / multi-source / dedupe / categorize / kill
  threshold: already wired before this round, unchanged.

REMOVED (engine cannot honestly support them yet):
- HTTP/3 (QUIC) toggles — this reqwest build has no HTTP/3.
- Bandwidth autopilot + game/online-class cap — no honest
  game/activity detection exists.
- The whole scheduling section (enable toggle, time window, day
  chips, shutdown-after, pause-outside) + its settings-nav entry +
  the header «زمان‌بندی» pill — no scheduling engine exists.
- Battery-saver toggle, run-at-startup toggle — no OS hooks.
- Verify-after-download toggle — no reference hash exists to
  verify against (manual verify in the detail view is real).
- Video output-format select (MP4/MKV/WebM) — yt-dlp merging is
  fixed to MP4 in the engine; the select promised otherwise.

TEXT FIXES: fabricated counters in feature rows ("17 connections
replaced today", "3 links revived this week", "2 duplicates ·
1.1 GB saved", "8.4 GB written today") were stripped; rows now
carry truthful descriptions. Speed-card stats relabeled from
"today" to "this session" (they are session counters).

### Verification (this round)
- Root `cargo build --release`: green; `cargo test --release`:
  persistence unit test ok, stall-recovery integration test ok;
  `rdm-cli help` smoke ok.
- Frontend inline script: `node --check` ok.
- src-tauri: NOT compiled on this VM — the GTK dev libraries
  (gdk-3.0) are absent from this VM image and its apt is broken
  (held packages), so `cargo check` stops in the gdk-sys build
  script before reaching our code (pre-existing environment
  limitation, identical on the pristine tree). The Windows GitHub
  Actions build is the compile check for the shell.

## Hotfix v2.1.1 (2026-12-06)
Amir's first v2.1 launch showed BOTH prompt cards on screen although he had
added no file and copied no link that session. Two causes, both fixed in
`ui/index.html` only:

1. **Root cause for both cards:** `.prompt-card` sets `display:flex`, an
   author rule that overrides the UA stylesheet's `[hidden]{display:none}` —
   so the `hidden` attribute on `#clipPrompt` and `#zipChoice` did nothing
   and both cards were permanently visible from first paint. Fix: a global
   `[hidden]{display:none!important}` guard (also protects `#dHashRow` and
   any future hidden element with a display rule).
2. **Clipboard logic (real bug behind the same symptom):** the watcher's
   `clipSeen` started empty, so the first poll treated whatever link was
   already in the clipboard from before launch as brand new and offered it.
   Fix: the watcher now tracks `clipLast`; the first successful read after
   launch (or after the monitor is switched back on) only seeds the
   baseline, and a prompt is offered only when the clipboard actually
   changes afterwards. A dismissed value is still never re-prompted
   (`clipDismissed`, unchanged).
3. **ZIP choice card:** with (1) fixed it is session-only again — it is
   unhidden only inside `submitUrl` in direct response to adding a .zip,
   `zipPendingUrl` is in-memory only, and init now explicitly resets both
   prompt cards (hidden, no pending state) so restored tasks/settings can
   never resurrect them. ✕ already dismissed the card and cleared the
   pending URL for that add.

Verified: root `cargo build --release` green; frontend script extracted
and `node --check` OK.

## Fix v2.1.2 (2026-12-06)
Amir's live test of v2.1: HTTP downloads DID download (107.4 MB on disk)
but the GUI showed speed 0.0, a frozen downloaded count and "0 complete ·
32 downloading · 1 queued" chunks; the numbers only jumped after
pause -> resume re-read the resume sidecar, and a resume pressed while
the old run was winding down could be swallowed ("press resume and it
stays at zero"). Torrent telemetry (polled from the job) was live;
HTTP state was not.

Root cause: for HTTP tasks, the ONLY bridge between the engine's
`Progress` and the `TaskState` the snapshots read was a detached
`tokio::spawn` poll task inside `run_http` — fire-and-forget, with no
way for the snapshot path to notice if it stalled or died. On top of
that, `run_http` conflated "engine stopped for pause" with "finished"
(it returned plain `Ok(path)` for both), and `Manager::resume` could
not restart a run whose `running` flag was still set while it wound
down.

Fix (Manager level, `src/tasks.rs` + one line in the Tauri shell):
- `Task::live`: the running HTTP job now publishes its engine
  `Arc<Progress>` on the task for the duration of `run_http`.
- `Task::sync_live()`: synchronously copies total / downloaded /
  speed / workers / mirrors / lazy-kills / segments / status from
  the live `Progress` into the task state (terminal engine states
  always win; a still-Running engine never un-pauses a parked task).
  The Tauri `snapshot()` calls it before reading state, and
  `Manager::save_now` calls it before persisting — the same
  poll-the-job model as torrent telemetry, except the read happens
  at snapshot time and cannot be lost with a background task. The
  detached poll task in `run_http` is gone.
- `run_http` returns `(path, completed)`; the `Manager::run`
  completion handler parks a paused task only when it really
  stopped incomplete, marks Done only on real completion, and —
  when a resume raced the wind-down (pause flag already cleared) —
  restarts the run instead of swallowing the resume.

Regression tests (`tests/live_progress.rs`, throttled local server,
snapshots polled exactly like `list_tasks` — sync + read, no
pause/resume):
- `manager_http_task_publishes_live_progress`: downloaded bytes
  strictly increase between polls and the completed-chunk count
  grows mid-flight.
- `pause_resume_race_does_not_lose_the_download`: pause +
  immediate resume mid-flight; the task must still run to full
  completion on its own.

Verified: `cargo build --release` green; `cargo test --release`
all green (lib unit tests, live_progress x2, stall_recovery).

## Fix round v2.2 (2026-12-07) — the 7 exposed pitfalls from rdm-research/CODE_AND_ISSUES.md

All 7 items from the code+issues audit (checklist #6, #7, #15, #5/#8,
#11, #13, #12) are fixed. Per item:

1. **Content-Range validation (checklist #6) — FIXED.** `run_claim`
   now parses the 206 response's `Content-Range` and requires it to
   match the requested span EXACTLY (start and end); a mismatch (or a
   missing/malformed header) is a transient Retry and not one byte is
   written. An overshoot guard also truncates any bytes a server
   streams past the validated range end, so the next chunk's span can
   never be overwritten. Test: `wrong_range_206_is_rejected_never_written`
   (local server answers every range request shifted by +4096; the
   download fails and the output file stays preallocated zeros).
2. **Resume integrity (checklist #7) — FIXED.** `ResumeState` now
   stores `etag` + `last_modified` captured by the new
   `Engine::probe_full` (serde defaults keep pre-v2.2 sidecars
   readable). On resume the origin is re-probed; when a validator is
   present on both sides and changed, the sidecar is deleted, a diag
   log line records why, and the download restarts fresh — no more
   old+new splices. Test: `resume_discards_sidecar_when_etag_changes`
   (server swaps content + ETag at the same size mid-pause; the
   final file equals the NEW content byte for byte).
3. **Content-Disposition sanitization (checklist #15) — FIXED.**
   One filter for every suggested filename: `sanitize_filename`
   keeps only the last path component (`/` and `\`), maps unsafe
   characters to `_`, and falls back to `download.bin`. `probe_full`
   applies it to CD names (previously joined RAW — a hostile server
   could escape the download folder) and now also understands the
   RFC 5987 `filename*=` form with percent-decoding. Tests: unit
   tests for traversal inputs + `hostile_content_disposition_is_sanitized`
   (`filename="../../evil.exe"` lands at `<dir>/evil.exe`).
4. **Mirror admission + completion trust (checklist #8 + #5) —
   FIXED / VERIFIED.** Mirrors must now match the origin's ETag /
   Last-Modified for every validator the origin publishes (a mirror
   presenting none, or a different value, is rejected — size-only
   admission remains only when the origin publishes nothing). Test:
   `mirror_with_mismatched_validators_is_rejected` (bad mirror:
   mirrors_used stays 1 and content is the origin's; good mirror:
   admitted, 2). Completion trust was audited: EVERY
   `DedupeIndex::record` call site (tasks.rs completion handler,
   rdm-cli download + dedupe commands) already sits inside
   `if let Ok(hash) = hash_file(...)` — no path records a file
   without its computed SHA-256; no change needed there.
5. **Concurrency limit / queue (checklist #13) — FIXED.** The
   Manager caps simultaneously running tasks at `max_active`
   (default 3) across ALL kinds (HTTP, video, torrent — the gate is
   in the shared `Manager::run`). Excess tasks park as the new
   `Status::Queued`, shown in the GUI with a «تو صف دانلود / Queued»
   badge and a Queued detail status (snapshot state string
   `"queued"`), and auto-start FIFO via `pump_queue` when a run
   ends, a cap is raised, or a task is resumed. Wired end to end:
   new Settings field `max_concurrent` (0 = default 3) + a settings
   select («تعداد دانلود هم‌زمان») bound like the other fields —
   no decorative control. Pausing a queued task parks it as Paused;
   the pump skips paused/removed tasks. Test:
   `concurrency_cap_queues_excess_tasks` (cap 2, 4 tasks: exactly 2
   Running + 2 Queued after the adds, cap never exceeded, all
   complete with full bytes).
6. **403 handling (checklist #11) — FIXED.** 403 is its own claim
   outcome (`ClaimOutcome::Forbidden`): at most 2 attempts per chunk
   (not the full transient budget of 10), then the task fails with
   the user-facing message «سرور دسترسی را رد کرد (403) — ممکن است
   لینک منقضی شده باشد یا سرور دانلود مستقیم را مسدود کرده باشد»
   instead of a raw status dump. `Retry-After` on 429/503 is parsed
   (delta-seconds form, capped at 120 s) and honoured as a floor on
   the retry backoff. Adjacent hole closed in the same item:
   `download_single` never checked the response status, so a
   403/404 on a non-range server was saved as a successful empty
   download — it now bails (403 → the same user-facing message).
   Tests: `forbidden_fails_fast_with_clear_message` (blanket 403),
   `forbidden_chunks_fail_fast_with_clear_message` (probe passes,
   chunks 403; both assert the message and < 25 s against a
   > 1-minute full-budget burn), `retry_after_503_then_success`,
   plus a parser unit test. (The HTTP-date form of Retry-After is
   deliberately not parsed; exponential backoff covers it.)
7. **yt-dlp proxy (checklist #12) — FIXED.** New
   `Engine::resolved_proxy_url()` resolves the effective proxy
   exactly the way `build_client` does (manual mode → configured
   address with scheme; system → first non-empty proxy env var;
   none/empty → None). `Manager::run_video` passes it to
   `ytdlp::download`, which appends `--proxy <addr>` when present
   (the CLI passes its own engine's resolution). Unit test:
   `resolved_proxy_mirrors_engine_modes`. Torrents still bypass the
   proxy by nature (noted in the audit; unchanged).

Also: `Settings::apply` now takes `&Arc<Manager>` (both Tauri call
sites already held one) so applying settings can pump the queue.

Verified: `cargo build --release` green; frontend script extracted
and `node --check` OK; `cargo test --release` ALL green — 9 lib
unit tests (6 new: sanitize x2, Content-Range, Retry-After,
validators x2, proxy), live_progress x2, queue_limit x1,
range_resume x7 (all new), stall_recovery x1. The src-tauri shell
change is one added match arm (`Status::Queued => "queued"`); its
compile check is the Windows CI build, as in previous rounds (the
local `cargo check` was still walking the dependency tree when
stopped).

## Fix round v2.3 (2026-12-07) — all-22 pitfalls pass

Amir's order: every one of the 22 checklist items from
`rdm-research/CODE_AND_ISSUES.md`, including re-auditing the ones
marked GUARDED ("some of those still bite"). Built on the v2.2
round above (items #5/#6/#7/#8/#11/#12/#13/#15 in checklist
numbering were already landed in the working tree; audited, kept,
and completed where partial). New tests live in
`tests/pitfalls_v23.rs` (8 tests). Full suite after this round:
**28 tests, all green** (9 lib + 2 live_progress + 8 pitfalls_v23 +
1 queue_limit + 7 range_resume + 1 stall_recovery); root
`cargo build --release` green; src-tauri `cargo check` green;
frontend `node --check` OK.

**Re-audit downgrade (the headline): #21 speed cap was GUARDED on
code-read only — it had never been measured.** It is now covered
by a runtime test (below) and holds. No other GUARDED item was
downgraded; two were strengthened (#4, #19).

Per item (checklist numbering):

1. **Uniform stall — GUARDED, re-verified.** Stall watchdog +
   sliced I/O unchanged; `tests/stall_recovery.rs` still green.
2. **Slow tail — FIXED (flagship).** Tail splitting à la XDM
   `splitChuck`/TailRacer + ABDM safe-zone: `ChunkState.claim_to`
   bounds the running claim; the supervisor (`maybe_split_tail`)
   halves the largest claimed remainder (each side ≥ 1 MiB) when a
   worker slot is free and nothing is unclaimed; `run_claim`
   re-reads `claim_to` per network slice and truncates at it, and
   `flush_buffer` never writes past it — two connections can never
   write the same span. Disabled in SSD mode. Test
   `tail_split_beats_unsplit_baseline`: same throttled server, split
   run finishes in < 72% of the unsplit time, ≥ 1 split recorded,
   content exact in both runs.
3. **Progress display — video leg FIXED.** `run_video`'s detached
   poll task is deleted; the job publishes `Arc<VideoProgress>` on
   the task (`Task::live_video`) and `Task::sync_live` copies it
   synchronously at snapshot time — the same model as HTTP since
   v2.1.2. HTTP leg re-verified (live_progress tests green).
   Code-verified; no yt-dlp runtime test in the sandbox.
4. **Wrongly-complete files — GUARDED, strengthened.** Added
   XDM's `piecesMakeUpFile` check: a resume sidecar whose chunk
   map does not exactly tile `[0, total)` (gaps/overlaps/impossible
   `got`) is now discarded instead of resumed (`chunks_tile`).
   Dedupe sidecar rule (partial ≠ duplicate) re-verified.
5. **No end-to-end integrity — hardened as far as HTTP allows.**
   Two additions: (a) completion cross-check — when a finished
   download's URL already has a dedupe-index entry with the SAME
   size but a DIFFERENT hash, the task is flagged Error with the
   explanation «فایل دانلودشده با نسخه‌ی قبلی همین لینک فرق دارد»
   and the raw hashes in `error_raw` (test
   `changed_file_same_size_is_flagged`, Manager level); (b) the
   engine sets an honesty note on mirror/resumed completions:
   no server checksum exists, integrity unverifiable. Plain HTTP
   offers no stronger primitive — stated plainly, this item is
   mitigated, not solved.
6. **Content-Range validation — v2.2, re-verified** (range_resume
   tests green, incl. wrong-range rejection).
7. **Resume splices changed file — v2.2 + v2.3.** Validators
   (ETag/Last-Modified) from v2.2; v2.3 adds the tiling check (#4)
   and surfaces the restart on the task as a note («فایل روی سرور
   عوض شده بود؛ دانلود از اول شروع شد») instead of log-only.
8. **Mirror admission — v2.2, re-verified** (validator match
   required when the origin publishes validators; test green).
9. **Atomic persistence — FIXED everywhere.** New `src/fsutil.rs`
   `atomic_write` (tmp + rename, Windows remove+rename fallback,
   torn-tmp unit test). Routed through it: engine `.rdm.json`
   sidecar (periodic flush AND pause path), `Settings::save_to`,
   `DedupeIndex::save`. tasks.json was already atomic. A valid
   prior state can no longer be replaced by a torn one.
10. **Lost download list — GUARDED + wart FIXED.** Restore already
    worked; the Content-Disposition wart is fixed: paused-restore
    now falls back to `sidecar_progress_for_url` (scans the
    directory's sidecars, which record the URL) and adopts the
    real file path, instead of only trying the URL-derived name.
11. **403 / anti-bot — v2.2 mostly; still PARTIAL.** 403 fast-fail
    with the Persian message + Retry-After honoured (v2.2, tests
    green). Still open: no cookie/referer import and the UA is
    still `RDM/0.1` — a cookie-walled server will still refuse;
    stated plainly rather than papered over.
12. **Proxy for yt-dlp — v2.2, re-verified** (`resolved_proxy_url`
    + unit test). Torrents bypass proxy by nature (unchanged).
13. **Concurrency limit — v2.2, re-verified.** Manager cap
    (default 3, Settings-wired, `Status::Queued`, FIFO pump;
    queue_limit test green).
14. **Single-stream downloads — FIXED.** New sidecar
    `<file>.rdm-single.json` (url/got/total/validators, atomic
    writes, saved on pause/stall/error and every 1 MiB). On start,
    a Range resume is attempted and accepted only with a matching
    Content-Range start AND unchanged validators; otherwise the
    restart is explicit — the task carries the note «سرور ادامه‌ی
    دانلود را قبول نکرد؛ دانلود از اول شروع شد» (XDM mustStartOver
    pattern). Transient failures retry with backoff up to the
    configured budget; 4xx stays fatal. Tests:
    `single_stream_resumes_via_range_when_server_allows` (server
    range log proves a real resume) and
    `single_stream_start_over_is_explicit`.
15. **Content-Disposition traversal — v2.2 + v2.3 hardening.**
    Sanitizer from v2.2 (traversal + RFC 5987, tests green); v2.3
    adds Windows device names (CON/NUL/COM1… get a `_` prefix) and
    a 200-char cap preserving the extension.
16. **SSD buffer budget — FIXED.** `ssd_flush_bytes` is now a
    TOTAL budget shared by all connections: `Progress.buffered`
    accounts every buffered byte; connections feed ≤ 64 KiB
    sub-slices and flush their own buffer when the SHARED total
    reaches the budget. Provable peak = budget + 64 KiB ×
    connections (was budget × workers). Test
    `ssd_buffer_budget_is_total_not_per_connection` samples
    `buffered_bytes()` through an 8-worker SSD download and
    asserts the bound.
17. **Preallocation freeze — FIXED, partially tested.**
    `Engine::preallocate`: when the target filesystem fills sparse
    gaps (FAT/exFAT), grow in 512 KiB steps with yields between
    steps instead of one blocking `set_len`. Detection:
    `fs_fills_gaps` — Windows queries the volume's filesystem name
    (GetVolumePathNameW/GetVolumeInformationW); non-Windows reads
    /proc/self/mounts. `EngineConfig::force_step_alloc` drives the
    stepped path in tests (`stepped_preallocation_completes`,
    content-exact). The Windows/FAT branch is code-guarded, NOT
    runtime-tested (no FAT volume in the sandbox) — stated plainly.
18. **Stuck-at-99% accounting — GUARDED, re-verified by code
    read.** Completion requires every chunk's `got` to cover its
    span; the split work (#2) preserves this because `claim_to`
    clamping keeps `got ≤ len` per chunk and splits push exact
    remainders (tiling invariant also enforced on resume, #4).
    No separate runtime test; the tail-split and resume tests
    exercise the accounting end to end.
19. **Disk-full discovered late — GUARDED, one gap closed.**
    `categorize_file` cross-volume moves now fall back to
    copy+delete instead of silently leaving the file behind.
    Early ENOSPC pre-flight is still not done, and a runtime
    disk-full test was NOT feasible in this sandbox (no tiny tmpfs
    available; RLIMIT_FSIZE raises SIGXFSZ instead of returning
    ENOSPC) — code-verified only, stated plainly.
20. **Raw unexplained errors — FIXED.** `tasks::explain_error`
    maps raw errors to short Persian explanations (403/404/410/
    416/401/429/5xx, disk-full, stall, timeout, connect/DNS,
    early-close, integrity) with a generic fallback pointing at
    the detail view. The task shows the friendly text; the raw
    string is kept in `TaskState.error_raw`, persisted in
    tasks.json, exposed in the Tauri snapshot, and shown in the
    detail view («خطای فنی» row, only when present). Unit test
    `error_explanations_are_human_readable`.
21. **Speed cap — was code-read only; NOW RUNTIME-VERIFIED.**
    Test `speed_cap_bounds_measured_rate`: 4 MiB at a 1 MiB/s cap
    takes ≥ 3.0 s and the measured average stays ≤ cap × 1.45.
    The cap holds; no code change needed.
22. **Wrapper/daemon reconciliation — GUARDED, re-verified.**
    Single-process architecture (Tauri shell + in-process Manager)
    means there is no second state owner to reconcile with;
    persistence is one atomic tasks.json. Nothing to change.

Note on landing: the v2.2 and v2.3 rounds were built back-to-back
in the same working tree (v2.2 landed uncommitted while v2.3 was
in flight), so the git history carries them in one combined
commit; the per-round sections above keep the attribution exact.

## v2.4 start-up fixes (2026-12-07, Tide review, compile-verified in the v2.4 merge)
- Windows system proxy honoured again (reqwest `system-proxy` feature +
  no `.no_proxy()` in "system" mode). Before: VPN/v2rayN users went direct.
- Browser User-Agent (`BROWSER_UA`) instead of `RDM/0.1` (403 on many CDNs).
- 206 responses shorter than requested are accepted (was: rejected forever).
- Range-response wait = 2 x stall_timeout (20 s default) for slow TLS/VPN.
- Default connections 24 -> 8 (per-IP limits on file hosts caused 403/503).
- Dedupe pre-probe only when the URL is already in the index (saves a
  full round-trip on every new download).
- Merge addition (Muse): a 206 whose span starts exactly at `from` but
  runs WIDER than requested is also accepted — the existing overshoot
  guard truncates the stream at the chunk's current claim_to, so the
  extra bytes are never written (regression: tests/regression_hunt.rs
  wide-range case, found by the v2.3 regression hunt).
