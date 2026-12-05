//! Native GUI (egui/eframe — no browser engine, tiny RAM) implementing
//! the approved RDM design: downloads list + live speed card, an
//! IDM-style detail page per download, full settings (features included),
//! 6 calm accent themes, light/dark, and a FA/EN language toggle.

use crate::engine::Status;
use crate::tasks::{classify, human_bytes, human_speed, Kind, Manager, Task};
use eframe::egui;
use egui::{Color32, Pos2, Rect, RichText, Sense, Stroke};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const QUALITIES: &[&str] = &["best", "1080", "720", "480", "audio"];

/// The 6 approved accents: (Persian name, English name, color).
pub const ACCENTS: &[(&str, &str, Color32)] = &[
    ("قرمز ایرانی", "Persian Red", Color32::from_rgb(0xCC, 0x33, 0x33)),
    ("آبی دریا", "Sea Blue", Color32::from_rgb(0x00, 0x69, 0x94)),
    ("آبی بندر", "Harbor Blue", Color32::from_rgb(0x1F, 0x6F, 0x8B)),
    ("سبز لجنی", "Moss Green", Color32::from_rgb(0x8A, 0x9A, 0x5B)),
    ("سبز مریم‌گلی", "Sage", Color32::from_rgb(0x9C, 0xAF, 0x88)),
    ("سبز برگ", "Leaf Green", Color32::from_rgb(0x4F, 0x79, 0x42)),
];

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub download_dir: String,
    pub quality: String,
    pub categorize: bool,
    // — features (wired to the engine via Manager) —
    pub lazy_kill: bool,
    pub kill_threshold_pct: f64,
    pub multi_source: bool,
    pub ssd_mode: bool,
    pub dedupe: bool,
    // — stored settings (engine hook partial; see BUILD_NOTES) —
    pub http3: bool,
    pub ssd_buffer_mb: u32,
    pub revive_auto: bool,
    pub autopilot: bool,
    pub autopilot_cap_pct: u32,
    pub schedule_enabled: bool,
    pub schedule_from: String,
    pub schedule_to: String,
    pub speed_limit_kbps: u64,
    pub torrent_upload_kbps: u64,
    // — appearance —
    pub accent: usize,
    pub dark: bool,
    pub lang_en: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            download_dir: String::new(),
            quality: "best".to_string(),
            categorize: false,
            lazy_kill: true,
            kill_threshold_pct: 10.0,
            multi_source: true,
            ssd_mode: false,
            dedupe: true,
            http3: false,
            ssd_buffer_mb: 64,
            revive_auto: false,
            autopilot: false,
            autopilot_cap_pct: 20,
            schedule_enabled: false,
            schedule_from: "22:00".to_string(),
            schedule_to: "06:00".to_string(),
            speed_limit_kbps: 0,
            torrent_upload_kbps: 0,
            accent: 0,
            dark: false,
            lang_en: false,
        }
    }
}

fn config_path() -> PathBuf {
    #[cfg(target_os = "windows")]
    {
        if let Ok(app) = std::env::var("APPDATA") {
            return PathBuf::from(app).join("RDM").join("settings.json");
        }
    }
    if let Ok(x) = std::env::var("XDG_CONFIG_HOME") {
        if !x.is_empty() {
            return PathBuf::from(x).join("rdm").join("settings.json");
        }
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home)
        .join(".config")
        .join("rdm")
        .join("settings.json")
}

fn default_download_dir() -> PathBuf {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join("Downloads").join("RDM")
}

fn rss_mb() -> Option<f64> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest.trim().trim_end_matches(" kB").trim().parse().ok()?;
            return Some(kb / 1024.0);
        }
    }
    None
}

fn open_folder(path: &Path) {
    let dir = if path.is_dir() {
        path.to_path_buf()
    } else {
        path.parent().map(|p| p.to_path_buf()).unwrap_or_default()
    };
    #[cfg(target_os = "windows")]
    let prog = "explorer";
    #[cfg(target_os = "macos")]
    let prog = "open";
    #[cfg(all(unix, not(target_os = "macos")))]
    let prog = "xdg-open";
    let _ = std::process::Command::new(prog).arg(dir).spawn();
}

fn font_definitions() -> egui::FontDefinitions {
    let mut fonts = egui::FontDefinitions::default();
    fonts.font_data.insert(
        "vazir".to_owned(),
        egui::FontData::from_static(include_bytes!("../assets/Vazirmatn-Regular.ttf")),
    );
    fonts.font_data.insert(
        "vazir-bold".to_owned(),
        egui::FontData::from_static(include_bytes!("../assets/Vazirmatn-Bold.ttf")),
    );
    for fam in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
        if let Some(list) = fonts.families.get_mut(&fam) {
            list.insert(0, "vazir".to_owned());
        }
    }
    // Every FontFamily::Name used anywhere in the UI must be bound here,
    // or epaint panics at layout time ("is not bound to any fonts").
    fonts.families.insert(
        egui::FontFamily::Name("vazir".into()),
        vec!["vazir".to_owned()],
    );
    fonts.families.insert(
        egui::FontFamily::Name("vazir-bold".into()),
        vec!["vazir-bold".to_owned(), "vazir".to_owned()],
    );
    fonts
}

/// Install the Vazirmatn fonts on the context.
///
/// MUST be called before the first frame is laid out (from the eframe
/// creation closure in main.rs). Calling `ctx.set_fonts` from inside
/// `App::update` is too late: the first frame still lays out against the
/// default font definitions, and any `FontFamily::Name("vazir-bold")`
/// text panics in epaint (v1.1 crash, see BUILD_NOTES.md).
pub(crate) fn install_fonts(ctx: &egui::Context) {
    ctx.set_fonts(font_definitions());
}

fn bold(size: f32) -> egui::FontId {
    egui::FontId::new(size, egui::FontFamily::Name("vazir-bold".into()))
}

/// iOS-style switch drawn with the painter (egui has no built-in switch).
fn switch(ui: &mut egui::Ui, on: &mut bool, accent: Color32) -> bool {
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(46.0, 26.0), Sense::click());
    let painter = ui.painter_at(rect);
    let bg = if *on {
        accent
    } else {
        Color32::from_gray(170)
    };
    painter.rect_filled(rect, 13.0, bg);
    let cx = if *on {
        rect.right() - 13.0
    } else {
        rect.left() + 13.0
    };
    painter.circle_filled(Pos2::new(cx, rect.center().y), 10.0, Color32::WHITE);
    if resp.clicked() {
        *on = !*on;
        return true;
    }
    false
}

fn swatch(ui: &mut egui::Ui, color: Color32, selected: bool) -> bool {
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(22.0, 22.0), Sense::click());
    let painter = ui.painter_at(rect);
    painter.circle_filled(rect.center(), 9.0, color);
    if selected {
        painter.circle_stroke(
            rect.center(),
            10.5,
            Stroke::new(2.0, ui.visuals().strong_text_color()),
        );
    }
    resp.clicked()
}

/// Live speed line chart over a fixed 120-sample window, right-aligned.
fn speed_chart(ui: &mut egui::Ui, hist: &VecDeque<f64>, accent: Color32, height: f32) {
    let width = ui.available_width();
    let (rect, _) = ui.allocate_exact_size(egui::vec2(width, height), Sense::hover());
    let painter = ui.painter_at(rect);
    let grid = Stroke::new(0.5, Color32::from_gray(150).linear_multiply(0.35));
    for i in 1..3 {
        let y = rect.top() + rect.height() * i as f32 / 3.0;
        painter.line_segment([Pos2::new(rect.left(), y), Pos2::new(rect.right(), y)], grid);
    }
    if hist.len() >= 2 {
        let max = hist.iter().cloned().fold(1.0f64, f64::max) * 1.15;
        let step = rect.width() / 119.0;
        let pts: Vec<Pos2> = hist
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let x = rect.right() - (hist.len() - 1 - i) as f32 * step;
                let y = rect.bottom() - (*v / max) as f32 * (rect.height() - 6.0);
                Pos2::new(x, y.max(rect.top()))
            })
            .collect();
        painter.add(egui::Shape::line(pts, Stroke::new(1.8, accent)));
    }
}

/// Rectangular segment blocks: filled fraction in accent over a track.
fn segment_bar(ui: &mut egui::Ui, segments: &[f32], accent: Color32) {
    let width = ui.available_width().min(620.0);
    let (rect, _) = ui.allocate_exact_size(egui::vec2(width, 14.0), Sense::hover());
    let painter = ui.painter_at(rect);
    let n = segments.len().max(1);
    let gap = 2.0f32;
    let bw = ((rect.width() - gap * (n - 1) as f32) / n as f32).max(1.0);
    let track = Color32::from_gray(160).linear_multiply(0.45);
    for (i, f) in segments.iter().enumerate() {
        let x = rect.left() + i as f32 * (bw + gap);
        let block = Rect::from_min_size(Pos2::new(x, rect.top()), egui::vec2(bw, 14.0));
        painter.rect_filled(block, 3.0, track);
        let frac = f.clamp(0.0, 1.0);
        if frac > 0.0 {
            let mut filled = block;
            filled.set_width(bw * frac);
            painter.rect_filled(filled, 3.0, accent);
        }
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!("{}…", s.chars().take(n).collect::<String>())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum View {
    Downloads,
    Detail,
    Settings,
}

#[derive(Clone)]
struct ZipOffer {
    url: String,
}

struct ReviveUi {
    for_id: u64,
    running: bool,
    slot: Arc<Mutex<Option<Vec<crate::revive::Candidate>>>>,
    candidates: Vec<crate::revive::Candidate>,
}

pub struct App {
    manager: Arc<Manager>,
    settings: Settings,
    settings_path: PathBuf,
    view: View,
    url_input: String,
    theme_key: (bool, usize),
    // ZIP selective-download offer
    zip_offer: Option<ZipOffer>,
    zip_result: Arc<Mutex<Option<Result<Vec<crate::zipview::ZipEntry>, String>>>>,
    zip_extract_result: Arc<Mutex<Option<Result<PathBuf, String>>>>,
    zip_extracting: Option<String>,
    // detail view
    detail_id: Option<u64>,
    revive_ui: Option<ReviveUi>,
    // live stats
    speed_hist: VecDeque<f64>,
    task_hist: HashMap<u64, VecDeque<f64>>,
    last_sample: Instant,
    last_sum_downloaded: u64,
    first_sample: bool,
    session_volume: u64,
    session_peak: f64,
}

impl App {
    pub fn new(manager: Arc<Manager>) -> Self {
        let settings_path = config_path();
        let mut settings: Settings = std::fs::read_to_string(&settings_path)
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok())
            .unwrap_or_default();
        if settings.download_dir.is_empty() {
            settings.download_dir = default_download_dir().display().to_string();
        }
        let app = Self {
            manager,
            settings,
            settings_path,
            view: View::Downloads,
            url_input: String::new(),
            theme_key: (false, usize::MAX),
            zip_offer: None,
            zip_result: Arc::new(Mutex::new(None)),
            zip_extract_result: Arc::new(Mutex::new(None)),
            zip_extracting: None,
            detail_id: None,
            revive_ui: None,
            speed_hist: VecDeque::new(),
            task_hist: HashMap::new(),
            last_sample: Instant::now(),
            last_sum_downloaded: 0,
            first_sample: true,
            session_volume: 0,
            session_peak: 0.0,
        };
        app.sync_manager();
        app
    }

    fn en(&self) -> bool {
        self.settings.lang_en
    }

    fn t(&self, fa: &'static str, en: &'static str) -> &'static str {
        if self.en() {
            en
        } else {
            fa
        }
    }

    fn accent(&self) -> Color32 {
        ACCENTS[self.settings.accent.min(ACCENTS.len() - 1)].2
    }

    fn dir_layout(&self) -> egui::Layout {
        if self.en() {
            egui::Layout::left_to_right(egui::Align::Center)
        } else {
            egui::Layout::right_to_left(egui::Align::Center)
        }
    }

    fn save_settings(&self) {
        if let Some(parent) = self.settings_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(text) = serde_json::to_string_pretty(&self.settings) {
            let _ = std::fs::write(&self.settings_path, text);
        }
    }

    /// Push settings into the Manager so new downloads use them.
    fn sync_manager(&self) {
        {
            let mut cfg = self.manager.config.lock().unwrap();
            cfg.lazy_kill = self.settings.lazy_kill;
            cfg.ssd_mode = self.settings.ssd_mode;
            cfg.kill_ratio = (self.settings.kill_threshold_pct / 100.0).clamp(0.01, 0.9);
        }
        self.manager
            .dedupe
            .store(self.settings.dedupe, Ordering::Relaxed);
        self.manager
            .multi_source
            .store(self.settings.multi_source, Ordering::Relaxed);
        self.manager
            .categorize
            .store(self.settings.categorize, Ordering::Relaxed);
    }

    fn settings_changed(&mut self) {
        self.sync_manager();
        self.save_settings();
    }

    fn apply_theme(&mut self, ctx: &egui::Context) {
        let key = (self.settings.dark, self.settings.accent);
        if key == self.theme_key {
            return;
        }
        self.theme_key = key;
        let accent = self.accent();
        let mut visuals = if self.settings.dark {
            egui::Visuals::dark()
        } else {
            egui::Visuals::light()
        };
        visuals.selection.bg_fill = accent;
        visuals.selection.stroke = Stroke::new(1.0, Color32::WHITE);
        visuals.hyperlink_color = accent;
        visuals.widgets.hovered.bg_stroke = Stroke::new(1.2, accent);
        visuals.widgets.active.bg_fill = accent;
        visuals.widgets.active.fg_stroke = Stroke::new(1.0, Color32::WHITE);
        ctx.set_visuals(visuals);
    }

    fn sample(&mut self, tasks: &[Arc<Task>]) {
        if self.last_sample.elapsed() < Duration::from_millis(500) {
            return;
        }
        self.last_sample = Instant::now();
        let mut total_speed = 0.0f64;
        let mut sum_dl: u64 = 0;
        for task in tasks {
            let sp = *task.state.speed_bps.lock().unwrap();
            if *task.state.status.lock().unwrap() == Status::Running {
                total_speed += sp;
            }
            sum_dl = sum_dl.saturating_add(task.state.downloaded.load(Ordering::Relaxed));
            let h = self.task_hist.entry(task.id).or_default();
            h.push_back(sp);
            while h.len() > 120 {
                h.pop_front();
            }
        }
        if self.first_sample {
            self.last_sum_downloaded = sum_dl;
            self.first_sample = false;
        }
        if sum_dl >= self.last_sum_downloaded {
            self.session_volume += sum_dl - self.last_sum_downloaded;
        }
        self.last_sum_downloaded = sum_dl;
        self.speed_hist.push_back(total_speed);
        while self.speed_hist.len() > 120 {
            self.speed_hist.pop_front();
        }
        if total_speed > self.session_peak {
            self.session_peak = total_speed;
        }
    }

    fn find_task(&self, id: u64) -> Option<Arc<Task>> {
        self.manager
            .tasks
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.id == id)
            .cloned()
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // Fonts are installed in the eframe creation closure (main.rs)
        // before the first frame; installing them here would be too late
        // for first-frame layout (v1.1 "vazir-bold" panic).
        self.apply_theme(ctx);
        ctx.request_repaint_after(Duration::from_millis(250));

        let tasks_snapshot = self.manager.tasks.lock().unwrap().clone();
        self.sample(&tasks_snapshot);

        self.header(ctx);
        self.bottom_nav(ctx);
        match self.view {
            View::Downloads => self.downloads_view(ctx, &tasks_snapshot),
            View::Detail => self.detail_view(ctx),
            View::Settings => self.settings_view(ctx),
        }
        self.zip_window(ctx);
    }
}

impl App {
    fn header(&mut self, ctx: &egui::Context) {
        let accent = self.accent();
        egui::TopBottomPanel::top("header").show(ctx, |ui| {
            ui.add_space(6.0);
            ui.with_layout(self.dir_layout(), |ui| {
                ui.label(RichText::new("RDM").font(bold(30.0)).color(accent));
                ui.label(
                    RichText::new(self.t("دانلود منیجر سریع و سبک", "Fast, light download manager"))
                        .size(13.0)
                        .color(ui.visuals().weak_text_color()),
                );
                ui.with_layout(egui::Layout::top_down(egui::Align::Max), |ui| {
                    ui.horizontal(|ui| {
                        // Language toggle
                        let lang_label = if self.en() { "فا" } else { "EN" };
                        if ui.button(lang_label).clicked() {
                            self.settings.lang_en = !self.settings.lang_en;
                            self.settings_changed();
                        }
                        // Dark / light toggle
                        let theme_label = if self.settings.dark {
                            self.t("روشن", "Light")
                        } else {
                            self.t("تیره", "Dark")
                        };
                        if ui.button(theme_label).clicked() {
                            self.settings.dark = !self.settings.dark;
                            self.settings_changed();
                        }
                        // Accent swatches
                        for (i, (_, _, c)) in ACCENTS.iter().enumerate() {
                            if swatch(ui, *c, self.settings.accent == i) {
                                self.settings.accent = i;
                                self.settings_changed();
                            }
                        }
                    });
                });
            });
            ui.add_space(4.0);
        });
    }

    fn bottom_nav(&mut self, ctx: &egui::Context) {
        let accent = self.accent();
        egui::TopBottomPanel::bottom("nav").show(ctx, |ui| {
            ui.add_space(6.0);
            ui.vertical_centered(|ui| {
                egui::Frame::none()
                    .fill(ui.visuals().extreme_bg_color)
                    .rounding(24.0)
                    .inner_margin(egui::Margin::symmetric(8.0, 6.0))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            for (view, fa, en) in [
                                (View::Downloads, "دانلودها", "Downloads"),
                                (View::Settings, "تنظیمات", "Settings"),
                            ] {
                                let selected = self.view == view
                                    || (view == View::Downloads && self.view == View::Detail);
                                let mut btn = egui::Button::new(
                                    RichText::new(self.t(fa, en)).size(15.0),
                                )
                                .min_size(egui::vec2(130.0, 34.0))
                                .rounding(18.0);
                                if selected {
                                    btn = btn.fill(accent);
                                }
                                let resp = ui.add(btn);
                                if resp.clicked() {
                                    self.view = view;
                                }
                            }
                        });
                    });
            });
            ui.add_space(6.0);
        });
    }
}

impl App {
    fn add_current_input(&mut self) {
        let url = self.url_input.trim().to_string();
        if url.is_empty() {
            return;
        }
        let lower = url.to_lowercase();
        let path_part = lower.split(['?', '#']).next().unwrap_or("");
        if path_part.ends_with(".zip") && !lower.starts_with("magnet:") {
            // Offer selective download from inside the ZIP first.
            *self.zip_result.lock().unwrap() = None;
            self.zip_extracting = None;
            self.zip_offer = Some(ZipOffer { url: url.clone() });
            let engine = self.manager.engine();
            let slot = self.zip_result.clone();
            self.manager.handle().spawn(async move {
                let r = crate::zipview::list(&engine, &url)
                    .await
                    .map_err(|e| e.to_string());
                *slot.lock().unwrap() = Some(r);
            });
            self.url_input.clear();
            return;
        }
        let kind = classify(&url);
        self.manager.add(
            &url,
            kind,
            PathBuf::from(self.settings.download_dir.clone()),
            &self.settings.quality.clone(),
        );
        self.url_input.clear();
    }

    fn downloads_view(&mut self, ctx: &egui::Context, tasks: &[Arc<Task>]) {
        let accent = self.accent();
        // — Add bar —
        egui::TopBottomPanel::top("addbar").show(ctx, |ui| {
            ui.add_space(4.0);
            let hint = self.t(
                "لینک دانلود، ویدیو یا مگنت را بچسبانید…",
                "Paste a download link, video URL or magnet…",
            );
            ui.horizontal(|ui| {
                let edit = ui.add(
                    egui::TextEdit::singleline(&mut self.url_input)
                        .desired_width(ui.available_width() - 190.0)
                        .hint_text(hint),
                );
                let enter = edit.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                let mut q = self.settings.quality.clone();
                egui::ComboBox::from_id_salt("quality")
                    .selected_text(q.clone())
                    .width(74.0)
                    .show_ui(ui, |ui| {
                        for item in QUALITIES {
                            ui.selectable_value(&mut q, item.to_string(), *item);
                        }
                    });
                if q != self.settings.quality {
                    self.settings.quality = q;
                    self.settings_changed();
                }
                let add_btn = egui::Button::new(
                    RichText::new(self.t("افزودن", "Add")).color(Color32::WHITE),
                )
                .fill(accent);
                if ui.add(add_btn).clicked() || enter {
                    self.add_current_input();
                }
            });
            ui.add_space(4.0);
        });

        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                self.speed_card(ui, tasks);
                ui.add_space(10.0);
                if tasks.is_empty() {
                    ui.label(
                        RichText::new(self.t(
                            "هنوز دانلودی نیست — یک لینک در بالا بچسبانید.",
                            "No downloads yet — paste a link above.",
                        ))
                        .color(ui.visuals().weak_text_color()),
                    );
                }
                let mut open_detail: Option<u64> = None;
                let mut ids: Vec<u64> = tasks.iter().map(|t| t.id).collect();
                ids.reverse(); // newest first
                for id in ids {
                    if let Some(task) = tasks.iter().find(|t| t.id == id) {
                        if self.download_card(ui, task) {
                            open_detail = Some(id);
                        }
                        ui.add_space(8.0);
                    }
                }
                if let Some(id) = open_detail {
                    self.detail_id = Some(id);
                    self.revive_ui = None;
                    self.view = View::Detail;
                }
            });
        });
    }

    fn speed_card(&mut self, ui: &mut egui::Ui, tasks: &[Arc<Task>]) {
        let accent = self.accent();
        let total_speed: f64 = tasks
            .iter()
            .filter(|t| *t.state.status.lock().unwrap() == Status::Running)
            .map(|t| *t.state.speed_bps.lock().unwrap())
            .sum();
        let active = tasks
            .iter()
            .find(|t| *t.state.status.lock().unwrap() == Status::Running);
        egui::Frame::none()
            .fill(ui.visuals().panel_fill)
            .stroke(Stroke::new(1.0, ui.visuals().widgets.noninteractive.bg_stroke.color))
            .rounding(16.0)
            .inner_margin(egui::Margin::same(16.0))
            .show(ui, |ui| {
                ui.with_layout(self.dir_layout(), |ui| {
                    ui.label(RichText::new(self.t("سرعت لحظه‌ای", "Live speed")).font(bold(17.0)));
                });
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("{:.1}", total_speed / 1_000_000.0))
                            .font(bold(44.0))
                            .color(accent),
                    );
                    ui.label(RichText::new("MB/s").size(15.0));
                });
                // stat chips
                ui.horizontal(|ui| {
                    let ram = rss_mb()
                        .map(|m| format!("{:.0} MB", m))
                        .unwrap_or_else(|| "—".to_string());
                    for (fa, en, val) in [
                        ("حجم این نشست", "Session volume", human_bytes(self.session_volume)),
                        ("رکورد نشست", "Session peak", human_speed(self.session_peak)),
                        ("مصرف رم", "RAM", ram),
                    ] {
                        egui::Frame::none()
                            .fill(ui.visuals().extreme_bg_color)
                            .rounding(10.0)
                            .inner_margin(egui::Margin::symmetric(10.0, 6.0))
                            .show(ui, |ui| {
                                ui.vertical(|ui| {
                                    ui.label(
                                        RichText::new(self.t(fa, en))
                                            .size(11.0)
                                            .color(ui.visuals().weak_text_color()),
                                    );
                                    ui.label(RichText::new(val).strong());
                                });
                            });
                    }
                });
                ui.add_space(6.0);
                let hist = self.speed_hist.clone();
                speed_chart(ui, &hist, accent, 84.0);
                if let Some(task) = active {
                    ui.add_space(6.0);
                    let segs = task.state.segments.lock().unwrap().clone();
                    let segs = if segs.is_empty() {
                        vec![(task.state.pct() / 100.0) as f32]
                    } else {
                        segs
                    };
                    let done = segs.iter().filter(|f| **f >= 1.0).count();
                    ui.label(
                        RichText::new(format!(
                            "{}: {} / {}",
                            self.t("قطعه‌ها", "Segments"),
                            done,
                            segs.len()
                        ))
                        .size(12.0)
                        .color(ui.visuals().weak_text_color()),
                    );
                    segment_bar(ui, &segs, accent);
                }
            });
    }

    /// Renders one download card. Returns true when the user asked to
    /// open the detail page.
    fn download_card(&mut self, ui: &mut egui::Ui, task: &Arc<Task>) -> bool {
        let accent = self.accent();
        let st = &task.state;
        let status = *st.status.lock().unwrap();
        let name = st.name.lock().unwrap().clone();
        let total = st.total.load(Ordering::Relaxed);
        let got = st.downloaded.load(Ordering::Relaxed);
        let speed = *st.speed_bps.lock().unwrap();
        let pct = st.pct();
        let mut open = false;

        egui::Frame::none()
            .fill(ui.visuals().panel_fill)
            .stroke(Stroke::new(1.0, ui.visuals().widgets.noninteractive.bg_stroke.color))
            .rounding(16.0)
            .inner_margin(egui::Margin::same(14.0))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    // type chip
                    egui::Frame::none()
                        .fill(accent.linear_multiply(0.16))
                        .rounding(8.0)
                        .inner_margin(egui::Margin::symmetric(8.0, 5.0))
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new(chip_text(task, &name))
                                    .strong()
                                    .color(accent),
                            );
                        });
                    // filename → detail
                    let name_btn = egui::Button::new(
                        RichText::new(truncate(&name, 64)).font(bold(15.0)),
                    )
                    .frame(false);
                    if ui.add(name_btn).clicked() {
                        open = true;
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("✕").clicked() {
                            self.manager.remove(task.id);
                        }
                        match status {
                            Status::Running => {
                                if ui.button("⏸").clicked() {
                                    task.pause.store(true, Ordering::Relaxed);
                                }
                            }
                            Status::Paused | Status::Error => {
                                if ui.button("▶").clicked() {
                                    self.manager.resume(task);
                                }
                            }
                            Status::Done => {
                                if ui.button(self.t("پوشه", "Folder")).clicked() {
                                    if let Some(p) = st.path.lock().unwrap().clone() {
                                        open_folder(&p);
                                    }
                                }
                            }
                        }
                        if ui.button("›").clicked() {
                            open = true;
                        }
                    });
                });
                // meta line
                let meta = meta_line(self, task, status);
                if !meta.is_empty() {
                    ui.label(
                        RichText::new(meta)
                            .size(12.0)
                            .color(ui.visuals().weak_text_color()),
                    );
                }
                ui.add_space(4.0);
                ui.add(
                    egui::ProgressBar::new((pct / 100.0) as f32)
                        .fill(accent)
                        .rounding(5.0),
                );
                // stats row
                let eta = if status == Status::Running && speed > 0.0 && total > got {
                    format!(" • {} {}", self.t("مانده", "ETA"), fmt_eta((total - got) as f64 / speed))
                } else {
                    String::new()
                };
                let stats = match status {
                    Status::Done => format!(
                        "{} • {}",
                        human_bytes(got),
                        self.t("کامل شد", "Done")
                    ),
                    Status::Error => format!(
                        "{}: {}",
                        self.t("خطا", "Error"),
                        st.error.lock().unwrap().clone().unwrap_or_default()
                    ),
                    Status::Paused => format!(
                        "{:.0}% • {} / {} • {}",
                        pct,
                        human_bytes(got),
                        human_bytes(total),
                        self.t("متوقف", "Paused")
                    ),
                    Status::Running => format!(
                        "{:.0}% • {} / {} • {}{}",
                        pct,
                        human_bytes(got),
                        human_bytes(total),
                        human_speed(speed),
                        eta
                    ),
                };
                ui.label(RichText::new(stats).size(12.5));
                if let Some(note) = st.note.lock().unwrap().clone() {
                    ui.label(RichText::new(note).size(12.0).color(accent));
                }
            });
        open
    }

    fn zip_window(&mut self, ctx: &egui::Context) {
        // Extraction finished? register the file as a completed task.
        let extracted = self.zip_extract_result.lock().unwrap().take();
        if let Some(res) = extracted {
            self.zip_extracting = None;
            if let Ok(path) = res {
                let name = path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                self.manager.note_task(
                    name,
                    path,
                    PathBuf::from(self.settings.download_dir.clone()),
                );
            }
        }
        let Some(offer) = self.zip_offer.clone() else {
            return;
        };
        let mut open = true;
        let mut close = false;
        let mut extract_name: Option<String> = None;
        egui::Window::new(self.t("دانلود انتخابی از داخل ZIP", "Selective ZIP download"))
            .open(&mut open)
            .resizable(true)
            .default_width(520.0)
            .show(ctx, |ui| {
                ui.label(RichText::new(truncate(&offer.url, 80)).size(12.0));
                ui.separator();
                let state = self.zip_result.lock().unwrap().clone();
                match state {
                    None => {
                        ui.horizontal(|ui| {
                            ui.spinner();
                            ui.label(self.t("در حال خواندن فهرست فایل‌ها…", "Reading archive listing…"));
                        });
                    }
                    Some(Err(e)) => {
                        ui.label(
                            RichText::new(format!("{}: {}", self.t("خطا", "Error"), e))
                                .color(Color32::from_rgb(0xC0, 0x39, 0x2B)),
                        );
                        if ui
                            .button(self.t("دانلود کل فایل ZIP", "Download the whole ZIP instead"))
                            .clicked()
                        {
                            self.manager.add(
                                &offer.url,
                                Kind::Http,
                                PathBuf::from(self.settings.download_dir.clone()),
                                "best",
                            );
                            close = true;
                        }
                    }
                    Some(Ok(entries)) => {
                        let total_zip: u64 = entries.iter().map(|e| e.uncompressed_size).sum();
                        ui.label(format!(
                            "{} {} • {}",
                            entries.len(),
                            self.t("فایل", "files"),
                            human_bytes(total_zip)
                        ));
                        ui.separator();
                        egui::ScrollArea::vertical()
                            .max_height(300.0)
                            .show(ui, |ui| {
                                for e in &entries {
                                    if e.is_dir() {
                                        continue;
                                    }
                                    ui.horizontal(|ui| {
                                        ui.label(truncate(&e.name, 44));
                                        ui.label(
                                            RichText::new(human_bytes(e.uncompressed_size))
                                                .color(ui.visuals().weak_text_color()),
                                        );
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                let busy = self.zip_extracting.is_some();
                                                if ui
                                                    .add_enabled(
                                                        !busy,
                                                        egui::Button::new(self.t("فقط این", "Only this")),
                                                    )
                                                    .clicked()
                                                {
                                                    extract_name = Some(e.name.clone());
                                                }
                                            },
                                        );
                                    });
                                }
                            });
                        if let Some(name) = &self.zip_extracting {
                            ui.horizontal(|ui| {
                                ui.spinner();
                                ui.label(format!(
                                    "{} {}…",
                                    self.t("در حال استخراج", "Extracting"),
                                    truncate(name, 40)
                                ));
                            });
                        }
                        ui.separator();
                        if ui
                            .button(self.t("دانلود کل فایل ZIP", "Download the whole ZIP"))
                            .clicked()
                        {
                            self.manager.add(
                                &offer.url,
                                Kind::Http,
                                PathBuf::from(self.settings.download_dir.clone()),
                                "best",
                            );
                            close = true;
                        }
                    }
                }
            });
        if let Some(name) = extract_name {
            self.zip_extracting = Some(name.clone());
            let engine = self.manager.engine();
            let url = offer.url.clone();
            let dir = PathBuf::from(self.settings.download_dir.clone());
            let slot = self.zip_extract_result.clone();
            self.manager.handle().spawn(async move {
                let r = crate::zipview::extract_by_name(&engine, &url, &name, &dir)
                    .await
                    .map_err(|e| e.to_string());
                *slot.lock().unwrap() = Some(r);
            });
        }
        if !open || close {
            self.zip_offer = None;
        }
    }
}

fn chip_text(task: &Task, name: &str) -> String {
    match task.kind {
        Kind::Video => "MP4".to_string(),
        Kind::Torrent => "MAG".to_string(),
        Kind::Http => {
            let ext = Path::new(name)
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("")
                .to_uppercase();
            if ext.is_empty() {
                "FILE".to_string()
            } else {
                ext.chars().take(4).collect()
            }
        }
    }
}

fn meta_line(app: &App, task: &Task, status: Status) -> String {
    let st = &task.state;
    let mut parts: Vec<String> = Vec::new();
    match task.kind {
        Kind::Video => parts.push(format!("{} • {}", app.t("ویدیو", "Video"), task.quality)),
        Kind::Torrent => parts.push(app.t("تورنت", "Torrent").to_string()),
        Kind::Http => {
            let m = st.mirrors_used.load(Ordering::Relaxed);
            if m > 1 {
                parts.push(format!("{} {}", m, app.t("منبع همزمان", "sources")));
            }
            let kills = st.lazy_kills.load(Ordering::Relaxed);
            if kills > 0 {
                parts.push(format!("{} {}", kills, app.t("اتصال تنبل کشته شد", "lazy killed")));
            }
            let w = st.workers.load(Ordering::Relaxed);
            if status == Status::Running && w > 0 {
                parts.push(format!("{} {}", w, app.t("اتصال", "connections")));
            }
        }
    }
    parts.join(" • ")
}

fn fmt_eta(secs: f64) -> String {
    let s = secs as u64;
    if s >= 3600 {
        format!("{}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60)
    } else {
        format!("{:02}:{:02}", s / 60, s % 60)
    }
}

impl App {
    fn detail_view(&mut self, ctx: &egui::Context) {
        let accent = self.accent();
        let Some(id) = self.detail_id else {
            self.view = View::Downloads;
            return;
        };
        let Some(task) = self.find_task(id) else {
            self.view = View::Downloads;
            return;
        };
        let st = task.state.clone();
        let status = *st.status.lock().unwrap();
        let name = st.name.lock().unwrap().clone();
        let total = st.total.load(Ordering::Relaxed);
        let got = st.downloaded.load(Ordering::Relaxed);
        let speed = *st.speed_bps.lock().unwrap();
        let pct = st.pct();
        let path = st.path.lock().unwrap().clone();

        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                if ui
                    .button(format!("‹ {}", self.t("بازگشت", "Back")))
                    .clicked()
                {
                    self.view = View::Downloads;
                }
                ui.add_space(6.0);
                ui.label(RichText::new(truncate(&name, 90)).font(bold(20.0)));
                ui.label(
                    RichText::new(format!(
                        "{} • {}",
                        task.kind.label(),
                        status_text(self, status)
                    ))
                    .color(ui.visuals().weak_text_color()),
                );
                ui.add_space(8.0);
                // big speed + percent
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("{:.1}", speed / 1_000_000.0))
                            .font(bold(40.0))
                            .color(accent),
                    );
                    ui.label("MB/s");
                    ui.label(RichText::new(format!("{:.0}%", pct)).font(bold(24.0)));
                });
                // chips
                ui.horizontal(|ui| {
                    let eta = if status == Status::Running && speed > 0.0 && total > got {
                        fmt_eta((total - got) as f64 / speed)
                    } else {
                        "—".to_string()
                    };
                    for (fa, en, val) in [
                        ("کل", "Total", human_bytes(total)),
                        ("دریافت‌شده", "Downloaded", human_bytes(got)),
                        (
                            "اتصال‌ها",
                            "Connections",
                            format!("{}", st.workers.load(Ordering::Relaxed)),
                        ),
                        (
                            "منابع",
                            "Sources",
                            format!("{}", st.mirrors_used.load(Ordering::Relaxed)),
                        ),
                        ("زمان مانده", "ETA", eta),
                    ] {
                        egui::Frame::none()
                            .fill(ui.visuals().extreme_bg_color)
                            .rounding(10.0)
                            .inner_margin(egui::Margin::symmetric(10.0, 6.0))
                            .show(ui, |ui| {
                                ui.vertical(|ui| {
                                    ui.label(
                                        RichText::new(self.t(fa, en))
                                            .size(11.0)
                                            .color(ui.visuals().weak_text_color()),
                                    );
                                    ui.label(RichText::new(val).strong());
                                });
                            });
                    }
                });
                ui.add_space(8.0);
                let hist = self
                    .task_hist
                    .get(&id)
                    .cloned()
                    .unwrap_or_default();
                speed_chart(ui, &hist, accent, 110.0);
                ui.add_space(6.0);
                let segs = st.segments.lock().unwrap().clone();
                let segs = if segs.is_empty() {
                    vec![(pct / 100.0) as f32]
                } else {
                    segs
                };
                ui.label(
                    RichText::new(format!("{}: {}", self.t("قطعه‌ها", "Segments"), segs.len()))
                        .size(12.0)
                        .color(ui.visuals().weak_text_color()),
                );
                segment_bar(ui, &segs, accent);
                ui.add_space(10.0);
                // link + folder
                if !task.url.is_empty() {
                    ui.label(
                        RichText::new(self.t("لینک", "Link"))
                            .strong()
                            .color(ui.visuals().weak_text_color()),
                    );
                    ui.horizontal(|ui| {
                        ui.label(RichText::new(truncate(&task.url, 76)).size(12.0));
                        if ui.button(self.t("کپی لینک", "Copy link")).clicked() {
                            ctx.copy_text(task.url.clone());
                        }
                    });
                }
                ui.label(
                    RichText::new(self.t("پوشه", "Folder"))
                        .strong()
                        .color(ui.visuals().weak_text_color()),
                );
                ui.horizontal(|ui| {
                    let shown = path
                        .as_ref()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|| task.dir.display().to_string());
                    ui.label(RichText::new(truncate(&shown, 76)).size(12.0));
                    if ui.button(self.t("باز کردن پوشه", "Open folder")).clicked() {
                        open_folder(path.as_deref().unwrap_or(&task.dir));
                    }
                });
                if let Some(note) = st.note.lock().unwrap().clone() {
                    ui.label(RichText::new(note).color(accent));
                }
                if let Some(err) = st.error.lock().unwrap().clone() {
                    ui.label(
                        RichText::new(format!("{}: {}", self.t("خطا", "Error"), err))
                            .color(Color32::from_rgb(0xC0, 0x39, 0x2B)),
                    );
                }
                ui.add_space(10.0);
                // actions
                let mut go_back = false;
                ui.horizontal(|ui| {
                    match status {
                        Status::Running => {
                            if ui.button(format!("⏸ {}", self.t("توقف", "Pause"))).clicked() {
                                task.pause.store(true, Ordering::Relaxed);
                            }
                        }
                        Status::Paused | Status::Error => {
                            if ui.button(format!("▶ {}", self.t("ادامه", "Resume"))).clicked() {
                                self.manager.resume(&task);
                            }
                        }
                        Status::Done => {}
                    }
                    if task.kind == Kind::Http && !task.url.is_empty() {
                        let busy = self
                            .revive_ui
                            .as_ref()
                            .map(|r| r.running && r.for_id == id)
                            .unwrap_or(false);
                        if ui
                            .add_enabled(
                                !busy,
                                egui::Button::new(self.t("بررسی سلامت / احیای لینک", "Check health / revive")),
                            )
                            .clicked()
                        {
                            let slot: Arc<Mutex<Option<Vec<crate::revive::Candidate>>>> =
                                Arc::new(Mutex::new(None));
                            self.revive_ui = Some(ReviveUi {
                                for_id: id,
                                running: true,
                                slot: slot.clone(),
                                candidates: Vec::new(),
                            });
                            let engine = self.manager.engine();
                            let url = task.url.clone();
                            let fname = name.clone();
                            self.manager.handle().spawn(async move {
                                let cands = crate::revive::revive(
                                    &engine,
                                    &url,
                                    Some(&fname),
                                    if total > 0 { Some(total) } else { None },
                                    None,
                                )
                                .await;
                                *slot.lock().unwrap() = Some(cands);
                            });
                        }
                    }
                    if ui.button(format!("✕ {}", self.t("حذف", "Delete"))).clicked() {
                        self.manager.remove(id);
                        go_back = true;
                    }
                });
                // revive results: first pick up a finished search.
                if let Some(rv) = &mut self.revive_ui {
                    if rv.for_id == id && rv.running {
                        if let Some(cands) = rv.slot.lock().unwrap().take() {
                            rv.candidates = cands;
                            rv.running = false;
                        }
                    }
                }
                if let Some(rv) = &self.revive_ui {
                    if rv.for_id == id {
                        ui.add_space(8.0);
                        if rv.running {
                            ui.horizontal(|ui| {
                                ui.spinner();
                                ui.label(self.t("در حال جستجوی آینه‌ها…", "Searching for mirrors…"));
                            });
                        } else if rv.candidates.is_empty() {
                            ui.label(self.t(
                                "آینه‌ای پیدا نشد.",
                                "No mirrors found.",
                            ));
                        } else {
                            ui.label(RichText::new(self.t("آینه‌های پیدا شده", "Found mirrors")).strong());
                            let mut use_mirror: Option<String> = None;
                            for c in &rv.candidates {
                                ui.horizontal(|ui| {
                                    ui.label(
                                        RichText::new(format!("{} • {}", c.source, c.note))
                                            .size(12.0)
                                            .color(ui.visuals().weak_text_color()),
                                    );
                                    if ui
                                        .button(self.t("دانلود از این آینه", "Download from this mirror"))
                                        .clicked()
                                    {
                                        use_mirror = Some(c.url.clone());
                                    }
                                });
                                ui.label(RichText::new(truncate(&c.url, 84)).size(11.0));
                            }
                            if let Some(m) = use_mirror {
                                self.manager.add_with_mirrors(
                                    &task.url,
                                    Kind::Http,
                                    task.dir.clone(),
                                    "best",
                                    vec![m],
                                );
                                go_back = true;
                            }
                        }
                    }
                }
                if go_back {
                    self.view = View::Downloads;
                }
            });
        });
    }

}

fn status_text(app: &App, s: Status) -> &'static str {
    match s {
        Status::Running => app.t("در حال دانلود", "Downloading"),
        Status::Paused => app.t("متوقف", "Paused"),
        Status::Done => app.t("کامل شد", "Done"),
        Status::Error => app.t("خطا", "Error"),
    }
}

impl App {
    fn settings_view(&mut self, ctx: &egui::Context) {
        let accent = self.accent();
        let mut changed = false;
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.label(RichText::new(self.t("تنظیمات", "Settings")).font(bold(22.0)));
                ui.add_space(8.0);

                // ——— دانلود / Downloads ———
                changed |= self.section(ui, "دانلود", "Downloads", |app, ui| {
                    let mut ch = false;
                    ch |= app.row_dir(ui);
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "دسته‌بندی خودکار فایل‌های تمام‌شده",
                        "Auto-categorize finished files",
                        &mut app.settings.categorize,
                    );
                    ch
                });

                // ——— سرعت و اتصال / Speed & connection ———
                changed |= self.section(ui, "سرعت و اتصال", "Speed & connection", |app, ui| {
                    let mut ch = false;
                    ui.horizontal(|ui| {
                        ui.label(app.t("سقف سرعت دانلود (KB/s — صفر یعنی نامحدود)", "Download speed limit (KB/s — 0 = unlimited)"));
                        if ui
                            .add(egui::DragValue::new(&mut app.settings.speed_limit_kbps).speed(50.0))
                            .changed()
                        {
                            ch = true;
                        }
                    });
                    ui.label(
                        RichText::new(app.t(
                            "نکته: سقف سرعت و پروکسی محیطی فعلاً ذخیره می‌شوند؛ موتور پروکسی را از متغیرهای محیطی می‌خواند.",
                            "Note: the speed limit is stored for now; the engine reads proxies from environment variables.",
                        ))
                        .size(11.5)
                        .color(ui.visuals().weak_text_color()),
                    );
                    ch
                });

                // ——— قابلیت‌ها / Features ———
                changed |= self.section(ui, "قابلیت‌ها", "Features", |app, ui| {
                    let mut ch = false;
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "قاتل اتصال‌های تنبل",
                        "Lazy-connection killer",
                        &mut app.settings.lazy_kill,
                    );
                    ui.horizontal(|ui| {
                        ui.label(app.t("آستانه کشتن (٪ از میانگین بقیه)", "Kill threshold (% of others' mean)"));
                        if ui
                            .add(egui::Slider::new(&mut app.settings.kill_threshold_pct, 2.0..=50.0).suffix("%"))
                            .changed()
                        {
                            ch = true;
                        }
                    });
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "دانلود چندمنبعی (آینه‌ها)",
                        "Multi-source (mirror) downloads",
                        &mut app.settings.multi_source,
                    );
                    ch |= switch_row(ui, app.en(), app.accent(), "HTTP/3 (QUIC)", "HTTP/3 (QUIC)", &mut app.settings.http3);
                    ui.label(
                        RichText::new(app.t(
                            "نکته: HTTP/3 فعلاً فقط ذخیره می‌شود — بیلد فعلی reqwest بدون HTTP/3 است.",
                            "Note: HTTP/3 is stored only — the current reqwest build has no HTTP/3.",
                        ))
                        .size(11.5)
                        .color(ui.visuals().weak_text_color()),
                    );
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "محافظ SSD (نوشتن ترتیبی با بافر)",
                        "SSD protection (buffered sequential writes)",
                        &mut app.settings.ssd_mode,
                    );
                    ui.horizontal(|ui| {
                        ui.label(app.t("بافر نمایشی (MB)", "Display buffer (MB)"));
                        if ui
                            .add(egui::DragValue::new(&mut app.settings.ssd_buffer_mb).speed(4.0))
                            .changed()
                        {
                            ch = true;
                        }
                    });
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "تشخیص فایل تکراری (هش SHA-256)",
                        "Duplicate detection (SHA-256)",
                        &mut app.settings.dedupe,
                    );
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "احیای خودکار لینک مرده",
                        "Automatic dead-link revival",
                        &mut app.settings.revive_auto,
                    );
                    ui.label(
                        RichText::new(app.t(
                            "احیا از صفحه جزئیات هر دانلود هم به‌صورت دستی در دسترس است.",
                            "Revival is also available manually on each download's detail page.",
                        ))
                        .size(11.5)
                        .color(ui.visuals().weak_text_color()),
                    );
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "خلبان خودکار پهنای باند",
                        "Bandwidth autopilot",
                        &mut app.settings.autopilot,
                    );
                    ui.horizontal(|ui| {
                        ui.label(app.t("سقف هنگام بازی/کلاس (٪)", "Cap during game/class (%)"));
                        if ui
                            .add(egui::DragValue::new(&mut app.settings.autopilot_cap_pct).speed(1.0).range(1..=100))
                            .changed()
                        {
                            ch = true;
                        }
                    });
                    ui.label(
                        RichText::new(app.t(
                            "نکته: خلبان خودکار فعلاً ذخیره می‌شود؛ قلاب تشخیص بازی در موتور جزئی است.",
                            "Note: autopilot is stored; the game-detection engine hook is partial.",
                        ))
                        .size(11.5)
                        .color(ui.visuals().weak_text_color()),
                    );
                    ch
                });

                // ——— زمان‌بندی / Scheduling ———
                changed |= self.section(ui, "زمان‌بندی", "Scheduling", |app, ui| {
                    let mut ch = false;
                    ch |= switch_row(ui, app.en(), app.accent(),
                        "فعال‌سازی زمان‌بندی",
                        "Enable scheduling",
                        &mut app.settings.schedule_enabled,
                    );
                    ui.horizontal(|ui| {
                        ui.label(app.t("از", "From"));
                        if ui
                            .add(egui::TextEdit::singleline(&mut app.settings.schedule_from).desired_width(70.0))
                            .changed()
                        {
                            ch = true;
                        }
                        ui.label(app.t("تا", "To"));
                        if ui
                            .add(egui::TextEdit::singleline(&mut app.settings.schedule_to).desired_width(70.0))
                            .changed()
                        {
                            ch = true;
                        }
                    });
                    ui.label(
                        RichText::new(app.t(
                            "نکته: زمان‌بندی فعلاً ذخیره می‌شود و در موتور اعمال نمی‌شود.",
                            "Note: scheduling is stored; it is not enforced by the engine yet.",
                        ))
                        .size(11.5)
                        .color(ui.visuals().weak_text_color()),
                    );
                    ch
                });

                // ——— ویدیو و تورنت / Video & torrent ———
                changed |= self.section(ui, "ویدیو و تورنت", "Video & torrent", |app, ui| {
                    let mut ch = false;
                    ui.horizontal(|ui| {
                        ui.label(app.t("کیفیت پیش‌فرض ویدیو", "Default video quality"));
                        egui::ComboBox::from_id_salt("quality_settings")
                            .selected_text(app.settings.quality.clone())
                            .show_ui(ui, |ui| {
                                for item in QUALITIES {
                                    if ui
                                        .selectable_value(
                                            &mut app.settings.quality,
                                            item.to_string(),
                                            *item,
                                        )
                                        .changed()
                                    {
                                        ch = true;
                                    }
                                }
                            });
                    });
                    ui.horizontal(|ui| {
                        ui.label(app.t("سقف آپلود تورنت (KB/s — صفر یعنی نامحدود)", "Torrent upload limit (KB/s — 0 = unlimited)"));
                        if ui
                            .add(egui::DragValue::new(&mut app.settings.torrent_upload_kbps).speed(10.0))
                            .changed()
                        {
                            ch = true;
                        }
                    });
                    ui.label(
                        RichText::new(app.t(
                            "نکته: سقف آپلود تورنت فعلاً ذخیره می‌شود.",
                            "Note: the torrent upload limit is stored for now.",
                        ))
                        .size(11.5)
                        .color(ui.visuals().weak_text_color()),
                    );
                    ch
                });

                // ——— سیستم / System ———
                changed |= self.section(ui, "سیستم", "System", |app, ui| {
                    let mut ch = false;
                    ui.horizontal(|ui| {
                        ui.label(app.t("رنگ لهجه", "Accent"));
                        for (i, (_, _, c)) in ACCENTS.iter().enumerate() {
                            if swatch(ui, *c, app.settings.accent == i) {
                                app.settings.accent = i;
                                ch = true;
                            }
                        }
                        let (fa_name, en_name, _) = ACCENTS[app.settings.accent.min(ACCENTS.len() - 1)];
                        ui.label(app.t(fa_name, en_name));
                    });
                    ch |= switch_row(ui, app.en(), app.accent(), "تم تیره", "Dark theme", &mut app.settings.dark);
                    ch |= switch_row(ui, app.en(), app.accent(), "English UI", "English UI", &mut app.settings.lang_en);
                    if let Some(mb) = rss_mb() {
                        ui.label(format!("{}: {:.0} MB", app.t("مصرف رم فعلی", "Current RAM"), mb));
                    }
                    ui.label(
                        RichText::new(format!(
                            "{}: {}",
                            app.t("فایل تنظیمات", "Settings file"),
                            app.settings_path.display()
                        ))
                        .size(11.5)
                        .color(ui.visuals().weak_text_color()),
                    );
                    if ui.button(app.t("بازنشانی تنظیمات", "Reset settings")).clicked() {
                        let keep_dir = app.settings.download_dir.clone();
                        app.settings = Settings {
                            download_dir: keep_dir,
                            ..Settings::default()
                        };
                        ch = true;
                    }
                    ch
                });

                ui.add_space(4.0);
                ui.label(
                    RichText::new(format!("RDM • {}", accent.to_hex()))
                        .size(11.0)
                        .color(ui.visuals().weak_text_color()),
                );
            });
        });
        if changed {
            self.settings_changed();
        }
    }

    fn section(
        &mut self,
        ui: &mut egui::Ui,
        fa: &'static str,
        en: &'static str,
        body: impl FnOnce(&mut App, &mut egui::Ui) -> bool,
    ) -> bool {
        let mut changed = false;
        egui::Frame::none()
            .fill(ui.visuals().panel_fill)
            .stroke(Stroke::new(1.0, ui.visuals().widgets.noninteractive.bg_stroke.color))
            .rounding(16.0)
            .inner_margin(egui::Margin::same(14.0))
            .show(ui, |ui| {
                ui.label(RichText::new(self.t(fa, en)).font(bold(16.0)));
                ui.add_space(6.0);
                changed = body(self, ui);
            });
        ui.add_space(10.0);
        changed
    }

    fn row_dir(&mut self, ui: &mut egui::Ui) -> bool {
        let mut changed = false;
        ui.horizontal(|ui| {
            ui.label(self.t("پوشه دانلود", "Download folder"));
            if ui
                .add(
                    egui::TextEdit::singleline(&mut self.settings.download_dir)
                        .desired_width(ui.available_width() - 90.0),
                )
                .changed()
            {
                changed = true;
            }
            if ui.button(self.t("پیش‌فرض", "Default")).clicked() {
                self.settings.download_dir = default_download_dir().display().to_string();
                changed = true;
            }
        });
        changed
    }
}

/// A labelled settings switch row (free function so callers can pass a
/// mutable borrow of a single settings field without borrowing all of App).
fn switch_row(
    ui: &mut egui::Ui,
    en: bool,
    accent: Color32,
    fa: &str,
    en_str: &str,
    value: &mut bool,
) -> bool {
    let mut changed = false;
    ui.horizontal(|ui| {
        if switch(ui, value, accent) {
            changed = true;
        }
        ui.label(if en { en_str } else { fa });
    });
    changed
}

#[cfg(test)]
mod font_binding_tests {
    use super::*;

    /// Regression test for the v1.1 startup crash:
    /// `FontFamily::Name("vazir-bold") is not bound to any fonts`
    /// (epaint fonts.rs panic during first-frame layout).
    ///
    /// Exercises the exact layout path that panicked, headlessly:
    /// the raw epaint Fonts built from `font_definitions()`, and a full
    /// egui pass with fonts installed the way main.rs now installs them
    /// (before the first frame).
    #[test]
    fn vazir_families_are_bound_and_layout_works() {
        // 1) Raw epaint level: build Fonts from the same definitions the
        //    app installs and lay out text with the bold named family —
        //    this is precisely where epaint panicked.
        let fonts = egui::epaint::Fonts::new(1.0, 2048, font_definitions());
        let mut job = egui::epaint::text::LayoutJob::default();
        job.append(
            "RDM 123",
            0.0,
            egui::TextFormat {
                font_id: bold(30.0),
                ..Default::default()
            },
        );
        job.append(
            " regular",
            0.0,
            egui::TextFormat {
                font_id: egui::FontId::new(
                    14.0,
                    egui::FontFamily::Name("vazir".into()),
                ),
                ..Default::default()
            },
        );
        let galley = fonts.layout_job(job);
        assert!(!galley.rows.is_empty(), "layout produced no rows");
        assert!(galley.size().x > 0.0, "layout produced zero width");

        // 2) Full egui pass, mirroring the fixed startup flow: install
        //    fonts on the context BEFORE running the first frame, then
        //    lay out bold() text inside the frame.
        let ctx = egui::Context::default();
        install_fonts(&ctx);
        let _out = ctx.run(egui::RawInput::default(), |ctx| {
            egui::CentralPanel::default().show(ctx, |ui| {
                ui.label(egui::RichText::new("RDM").font(bold(30.0)));
                ui.label(egui::RichText::new("body text").size(13.0));
            });
        });
    }
}
