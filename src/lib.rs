//! RDM library: the download engine and everything around it.
//!
//! Frontends are thin shells over this crate:
//! - `rdm-cli` (`src/bin/rdm-cli.rs`) — terminal interface.
//! - `rdm-tauri` (`src-tauri/`) — the Tauri v2 desktop app whose
//!   frontend is the approved HTML design in `ui/`.
//!
//! The egui GUI that used to live here was retired in v2.0 (see
//! BUILD_NOTES.md): egui cannot shape Persian text, which made the
//! approved design impossible to reproduce faithfully.

pub mod dedupe;
pub mod diag;
pub mod fsutil;
pub mod engine;
pub mod revive;
pub mod settings;
pub mod tasks;
pub mod tools;
pub mod torrent;
pub mod ytdlp;
pub mod zipview;
