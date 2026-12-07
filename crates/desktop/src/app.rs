use std::collections::HashSet;
use std::path::PathBuf;

use betterfdm_core::rules::parse_hhmm;
use betterfdm_core::{CongestionProfile, HashAlgorithm, MirrorSpec, TransferId, TransferState};
use betterfdm_proto::{
    AddTransferRequest, CreateRoutingRuleRequest, CreateScheduleRequest, ExtractionModeDto,
    TransferSummary, UpdateDaemonConfigRequest,
};
use eframe::egui::{self, Color32, CornerRadius, Margin, RichText, Stroke, Vec2};

use crate::backend::{DesktopBackend, UiSnapshot};
use crate::theme::{
    ACCENT_AMBER, ACCENT_CYAN, ACCENT_EMERALD, ACCENT_ROSE, BG_CARD, BG_DEEP, BG_ELEVATED,
    BG_SIDEBAR, BORDER_SUBTLE, TEXT_MUTED, TEXT_PRIMARY, apply_theme, card_frame, fmt_bytes,
    fmt_eta, fmt_speed, item_frame, open_in_file_manager, profile_description, profile_label,
    state_badge,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NavTab {
    Downloads,
    RemoteZip,
    DeltaUpdate,
    AutoSort,
    Settings,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DownloadFilter {
    All,
    Active,
    Paused,
    Completed,
    ActionNeeded,
}

/// Native BetterFDM desktop application state.
pub struct BetterFdmApp {
    backend: DesktopBackend,
    theme_initialized: bool,
    tab: NavTab,
    filter: DownloadFilter,

    // Quick Download form
    url_input: String,
    output_dir: String,
    filename_override: String,
    mirrors_input: String,
    hash_algo_idx: usize, // 0 = None, 1 = BLAKE3, 2 = SHA-256
    hash_hex: String,
    auto_extract_tar: bool,
    show_more_options: bool,

    // Expired link refresh modal
    refresh_modal_id: Option<TransferId>,
    refresh_url: String,
    refresh_headers: String,

    // Remote ZIP view
    zip_url: String,
    zip_filter: String,
    zip_out_dir: String,
    zip_selected: HashSet<String>,

    // Delta Update view
    delta_url: String,
    delta_seed_path: String,
    delta_manifest: String,
    delta_out_dir: String,
    delta_index_file: String,

    // Auto-Sort Rules view
    rule_name: String,
    rule_host: String,
    rule_filename: String,
    rule_subfolder: String,
    rule_extract_idx: usize, // 0 = Keep, 1 = stream_tar, 2 = remote_zip

    // Settings & Schedules view
    cap_enabled: bool,
    cap_mbps: f64,
    max_concurrent: usize,
    settings_synced: bool,
    sched_name: String,
    sched_start: String,
    sched_end: String,
    sched_profile: CongestionProfile,
    sched_cap_mbps: String,
}

impl BetterFdmApp {
    pub fn new(backend: DesktopBackend) -> Self {
        let default_dir = backend.default_download_dir.to_string_lossy().into_owned();
        Self {
            backend,
            theme_initialized: false,
            tab: NavTab::Downloads,
            filter: DownloadFilter::All,
            url_input: String::new(),
            output_dir: default_dir.clone(),
            filename_override: String::new(),
            mirrors_input: String::new(),
            hash_algo_idx: 0,
            hash_hex: String::new(),
            auto_extract_tar: false,
            show_more_options: false,
            refresh_modal_id: None,
            refresh_url: String::new(),
            refresh_headers: String::new(),
            zip_url: String::new(),
            zip_filter: String::new(),
            zip_out_dir: default_dir.clone(),
            zip_selected: HashSet::new(),
            delta_url: String::new(),
            delta_seed_path: String::new(),
            delta_manifest: String::new(),
            delta_out_dir: default_dir,
            delta_index_file: String::new(),
            rule_name: String::new(),
            rule_host: String::new(),
            rule_filename: String::new(),
            rule_subfolder: String::new(),
            rule_extract_idx: 0,
            cap_enabled: false,
            cap_mbps: 25.0,
            max_concurrent: 4,
            settings_synced: false,
            sched_name: String::new(),
            sched_start: "23:00".to_owned(),
            sched_end: "07:00".to_owned(),
            sched_profile: CongestionProfile::FullThrottle,
            sched_cap_mbps: String::new(),
        }
    }

    fn handle_dropped_files(&mut self, ctx: &egui::Context, active_profile: CongestionProfile) {
        let dropped: Vec<PathBuf> = ctx.input(|i| {
            i.raw
                .dropped_files
                .iter()
                .filter_map(|f| f.path.clone())
                .collect()
        });
        for path in dropped {
            let ext = path
                .extension()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            if ext == "meta4" || ext == "metalink" {
                self.backend
                    .import_metalink_file(path, self.output_dir.clone(), active_profile);
            } else if ext == "txt" {
                self.backend
                    .import_batch_file(path, self.output_dir.clone(), active_profile);
            } else {
                self.backend.set_banner(
                    "Drop a .meta4 Metalink file or a .txt URL list to queue downloads.",
                    false,
                );
            }
        }
    }

    fn submit_quick_download(&mut self, active_profile: CongestionProfile) {
        let url = self.url_input.trim().to_owned();
        if url.is_empty() {
            self.backend
                .set_banner("Paste a download URL first.", false);
            return;
        }

        let mirrors: Vec<MirrorSpec> = self
            .mirrors_input
            .split([',', '\n'])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .enumerate()
            .map(|(i, u)| MirrorSpec {
                url: u.to_owned(),
                priority: u8::try_from(i + 1).unwrap_or(u8::MAX),
            })
            .collect();

        let expected_hash = match (self.hash_algo_idx, self.hash_hex.trim()) {
            (1, hex) if !hex.is_empty() => Some((HashAlgorithm::Blake3, hex.to_owned())),
            (2, hex) if !hex.is_empty() => Some((HashAlgorithm::Sha256, hex.to_owned())),
            _ => None,
        };

        let req = AddTransferRequest {
            primary_url: url,
            mirrors,
            headers: Vec::new(),
            output_dir: (!self.output_dir.trim().is_empty())
                .then(|| self.output_dir.trim().to_owned()),
            output_filename: (!self.filename_override.trim().is_empty())
                .then(|| self.filename_override.trim().to_owned()),
            congestion_profile: active_profile,
            max_rate_bps: None,
            expected_hash,
            extraction_mode: if self.auto_extract_tar {
                ExtractionModeDto::StreamTar
            } else {
                ExtractionModeDto::None
            },
            priority: None,
            delta_seed_path: None,
            delta_manifest: None,
            apply_rules: Some(true),
        };

        self.backend.enqueue(req);
        self.url_input.clear();
        self.filename_override.clear();
        self.mirrors_input.clear();
        self.hash_hex.clear();
    }

    fn render_top_bar(&mut self, ctx: &egui::Context, snap: &UiSnapshot) {
        egui::TopBottomPanel::top("top_bar")
            .frame(
                egui::Frame::NONE
                    .fill(BG_SIDEBAR)
                    .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                    .inner_margin(Margin::symmetric(16, 10)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("BetterFDM")
                            .size(18.0)
                            .strong()
                            .color(TEXT_PRIMARY),
                    );
                    ui.label(RichText::new("v2.1").size(11.0).strong().color(ACCENT_CYAN));

                    ui.add_space(16.0);

                    // 1-click Speed Mode selector
                    ui.label(RichText::new("Speed Mode:").color(TEXT_MUTED).size(12.5));
                    for mode in [
                        CongestionProfile::FullThrottle,
                        CongestionProfile::Balanced,
                        CongestionProfile::Realtime,
                    ] {
                        let selected = snap.runtime_config.default_profile == mode;
                        let btn =
                            egui::Button::new(RichText::new(profile_label(mode)).size(12.5).color(
                                if selected {
                                    Color32::from_rgb(7, 17, 29)
                                } else {
                                    TEXT_PRIMARY
                                },
                            ))
                            .fill(if selected { ACCENT_CYAN } else { BG_ELEVATED })
                            .corner_radius(CornerRadius::same(7));

                        if ui
                            .add(btn)
                            .on_hover_text(profile_description(mode))
                            .clicked()
                            && !selected
                        {
                            self.backend.update_config(UpdateDaemonConfigRequest {
                                default_profile: Some(mode),
                                ..UpdateDaemonConfigRequest::default()
                            });
                        }
                    }

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Resume All").clicked() {
                            self.backend.resume_all();
                        }
                        if ui.button("Pause All").clicked() {
                            self.backend.pause_all();
                        }

                        ui.add_space(8.0);
                        ui.label(
                            RichText::new(format!("RTT +{:.0} ms", snap.max_queue_delay_ms))
                                .size(12.5)
                                .color(if snap.max_queue_delay_ms > 25.0 {
                                    ACCENT_AMBER
                                } else {
                                    TEXT_MUTED
                                }),
                        );
                        ui.label(RichText::new("|").color(BORDER_SUBTLE));
                        ui.label(
                            RichText::new(fmt_speed(snap.total_speed_bps))
                                .size(13.5)
                                .strong()
                                .color(ACCENT_EMERALD),
                        );
                    });
                });
            });
    }

    fn render_sidebar(&mut self, ctx: &egui::Context, snap: &UiSnapshot) {
        let active_count = snap
            .transfers
            .iter()
            .filter(|t| {
                matches!(
                    t.state,
                    TransferState::Running
                        | TransferState::Probing
                        | TransferState::Queued
                        | TransferState::Verifying
                )
            })
            .count();
        let expired_count = snap
            .transfers
            .iter()
            .filter(|t| t.state == TransferState::NeedsAuthRefresh)
            .count();

        egui::SidePanel::left("sidebar")
            .resizable(false)
            .exact_width(185.0)
            .frame(
                egui::Frame::NONE
                    .fill(BG_SIDEBAR)
                    .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
                    .inner_margin(Margin::same(12)),
            )
            .show(ctx, |ui| {
                ui.add_space(4.0);
                let items = [
                    (
                        NavTab::Downloads,
                        if active_count > 0 {
                            format!("Downloads ({active_count})")
                        } else {
                            "Downloads".to_owned()
                        },
                    ),
                    (NavTab::RemoteZip, "Remote ZIP".to_owned()),
                    (NavTab::DeltaUpdate, "Delta Update".to_owned()),
                    (NavTab::AutoSort, "Auto-Sort Rules".to_owned()),
                    (NavTab::Settings, "Settings".to_owned()),
                ];

                for (tab, label) in items {
                    let selected = self.tab == tab;
                    let fill = if selected {
                        Color32::from_rgba_unmultiplied(56, 189, 248, 36)
                    } else {
                        Color32::TRANSPARENT
                    };
                    let stroke = if selected {
                        Stroke::new(1.0_f32, ACCENT_CYAN)
                    } else {
                        Stroke::NONE
                    };
                    let btn =
                        egui::Button::new(RichText::new(label).size(14.0).color(if selected {
                            ACCENT_CYAN
                        } else {
                            TEXT_PRIMARY
                        }))
                        .min_size(Vec2::new(160.0, 34.0))
                        .fill(fill)
                        .stroke(stroke)
                        .corner_radius(CornerRadius::same(8));

                    if ui.add(btn).clicked() {
                        self.tab = tab;
                        self.backend.refresh_all_sync();
                    }
                }

                if expired_count > 0 {
                    ui.add_space(12.0);
                    egui::Frame::NONE
                        .fill(Color32::from_rgba_unmultiplied(245, 158, 11, 28))
                        .stroke(Stroke::new(1.0_f32, ACCENT_AMBER))
                        .corner_radius(CornerRadius::same(8))
                        .inner_margin(Margin::same(10))
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new(format!("{expired_count} expired link(s)"))
                                    .strong()
                                    .color(ACCENT_AMBER)
                                    .size(12.5),
                            );
                            ui.label(
                                RichText::new("Click 'Update Link' on the download to resume.")
                                    .size(11.5)
                                    .color(TEXT_PRIMARY),
                            );
                        });
                }

                ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
                    if let Some(ref sched) = snap.runtime_config.active_schedule {
                        ui.label(
                            RichText::new(format!("Schedule: {sched}"))
                                .size(11.5)
                                .color(ACCENT_CYAN),
                        );
                    }
                    let cap_txt = snap.runtime_config.global_max_rate_bps.map_or_else(
                        || "Cap: Unlimited".to_owned(),
                        |b| format!("Cap: {}", fmt_speed(b as f64)),
                    );
                    ui.label(RichText::new(cap_txt).size(11.5).color(TEXT_MUTED));
                    ui.label(
                        RichText::new("Native Rust Engine")
                            .size(11.5)
                            .color(TEXT_MUTED),
                    );
                });
            });
    }

    fn render_downloads_tab(&mut self, ui: &mut egui::Ui, snap: &UiSnapshot) {
        // Quick Download Card
        card_frame().show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new("New Download").size(15.5).strong());
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .small_button("Import Metalink / List")
                        .on_hover_text("Pick a .meta4 Metalink file or a .txt file with URLs")
                        .clicked()
                        && let Some(path) = rfd::FileDialog::new()
                            .add_filter("Metalink or URL List", &["meta4", "metalink", "txt"])
                            .pick_file()
                    {
                        let ext = path
                            .extension()
                            .and_then(|s| s.to_str())
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        if ext == "txt" {
                            self.backend.import_batch_file(
                                path,
                                self.output_dir.clone(),
                                snap.runtime_config.default_profile,
                            );
                        } else {
                            self.backend.import_metalink_file(
                                path,
                                self.output_dir.clone(),
                                snap.runtime_config.default_profile,
                            );
                        }
                    }
                });
            });

            ui.add_space(6.0);
            ui.horizontal(|ui| {
                let resp = ui.add_sized(
                    Vec2::new((ui.available_width() - 210.0).max(200.0), 32.0),
                    egui::TextEdit::singleline(&mut self.url_input)
                        .hint_text("Paste any HTTP/HTTPS download link here..."),
                );
                let enter_pressed =
                    resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));

                if ui
                    .add_sized(Vec2::new(82.0, 32.0), egui::Button::new("Folder..."))
                    .on_hover_text(format!("Save to: {}", self.output_dir))
                    .clicked()
                    && let Some(dir) = rfd::FileDialog::new()
                        .set_directory(&self.output_dir)
                        .pick_folder()
                {
                    self.output_dir = dir.to_string_lossy().into_owned();
                }

                let dl_btn = egui::Button::new(
                    RichText::new("Download")
                        .strong()
                        .color(Color32::from_rgb(5, 19, 31)),
                )
                .fill(ACCENT_CYAN)
                .corner_radius(CornerRadius::same(8));
                if ui.add_sized(Vec2::new(110.0, 32.0), dl_btn).clicked() || enter_pressed {
                    self.submit_quick_download(snap.runtime_config.default_profile);
                }
            });

            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new(format!("Saving to: {}", self.output_dir))
                        .size(12.0)
                        .color(TEXT_MUTED),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let toggle_lbl = if self.show_more_options {
                        "Hide options"
                    } else {
                        "More options (checksum, mirrors, auto-extract)"
                    };
                    if ui.small_button(toggle_lbl).clicked() {
                        self.show_more_options = !self.show_more_options;
                    }
                });
            });

            if self.show_more_options {
                ui.add_space(8.0);
                ui.separator();
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label("Filename:");
                    ui.add_sized(
                        Vec2::new(200.0, 26.0),
                        egui::TextEdit::singleline(&mut self.filename_override)
                            .hint_text("Optional custom filename"),
                    );
                    ui.checkbox(
                        &mut self.auto_extract_tar,
                        "Auto-extract .tar.zst / .tar.gz in memory",
                    );
                });
                ui.horizontal(|ui| {
                    ui.label("Checksum:");
                    egui::ComboBox::from_id_salt("hash_algo_combo")
                        .selected_text(match self.hash_algo_idx {
                            1 => "BLAKE3",
                            2 => "SHA-256",
                            _ => "None",
                        })
                        .show_ui(ui, |ui| {
                            ui.selectable_value(&mut self.hash_algo_idx, 0, "None");
                            ui.selectable_value(&mut self.hash_algo_idx, 1, "BLAKE3");
                            ui.selectable_value(&mut self.hash_algo_idx, 2, "SHA-256");
                        });
                    ui.add_sized(
                        Vec2::new(ui.available_width().max(180.0), 26.0),
                        egui::TextEdit::singleline(&mut self.hash_hex)
                            .hint_text("Optional 64-char hex checksum for live verification"),
                    );
                });
                ui.horizontal(|ui| {
                    ui.label("Mirrors:   ");
                    ui.add_sized(
                        Vec2::new(ui.available_width().max(180.0), 26.0),
                        egui::TextEdit::singleline(&mut self.mirrors_input)
                            .hint_text("Optional comma-separated mirror URLs for faster racing"),
                    );
                });
            }
        });

        ui.add_space(10.0);

        // Live Speed Sparkline + Filter Pills
        ui.horizontal(|ui| {
            for (filt, label) in [
                (DownloadFilter::All, "All"),
                (DownloadFilter::Active, "Active"),
                (DownloadFilter::Paused, "Paused"),
                (DownloadFilter::Completed, "Completed"),
                (DownloadFilter::ActionNeeded, "Expired Links"),
            ] {
                let sel = self.filter == filt;
                let btn = egui::Button::new(RichText::new(label).size(12.5).color(if sel {
                    ACCENT_CYAN
                } else {
                    TEXT_MUTED
                }))
                .fill(if sel { BG_CARD } else { Color32::TRANSPARENT })
                .stroke(if sel {
                    Stroke::new(1.0_f32, ACCENT_CYAN)
                } else {
                    Stroke::new(1.0_f32, BORDER_SUBTLE)
                });
                if ui.add(btn).clicked() {
                    self.filter = filt;
                }
            }

            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                draw_mini_sparkline(ui, &snap.speed_history);
            });
        });

        ui.add_space(8.0);

        // Transfer List
        let filtered: Vec<&TransferSummary> = snap
            .transfers
            .iter()
            .filter(|t| match self.filter {
                DownloadFilter::All => true,
                DownloadFilter::Active => matches!(
                    t.state,
                    TransferState::Queued
                        | TransferState::Probing
                        | TransferState::Running
                        | TransferState::Verifying
                ),
                DownloadFilter::Paused => t.state == TransferState::Paused,
                DownloadFilter::Completed => t.state == TransferState::Completed,
                DownloadFilter::ActionNeeded => t.state == TransferState::NeedsAuthRefresh,
            })
            .collect();

        if filtered.is_empty() {
            card_frame().show(ui, |ui| {
                ui.vertical_centered(|ui| {
                    ui.add_space(28.0);
                    ui.label(
                        RichText::new("No downloads here yet")
                            .size(16.0)
                            .strong()
                            .color(TEXT_PRIMARY),
                    );
                    ui.add_space(4.0);
                    ui.label(
                        RichText::new(
                            "Paste any download link above and click Download — or drop a .meta4 / .txt file onto this window.",
                        )
                        .size(13.0)
                        .color(TEXT_MUTED),
                    );
                    ui.add_space(28.0);
                });
            });
            return;
        }

        egui::ScrollArea::vertical()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                for t in filtered {
                    self.render_transfer_card(ui, t);
                    ui.add_space(8.0);
                }
            });
    }

    fn render_transfer_card(&mut self, ui: &mut egui::Ui, t: &TransferSummary) {
        let (state_text, state_color) = state_badge(t.state);
        let pct = match t.total_bytes {
            Some(tot) if tot > 0 => (t.bytes_downloaded as f32 / tot as f32).clamp(0.0, 1.0),
            _ if t.state == TransferState::Completed => 1.0,
            _ => 0.0,
        };

        item_frame().show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new(&t.filename).size(14.5).strong());
                egui::Frame::NONE
                    .fill(Color32::from_rgba_unmultiplied(
                        state_color.r(),
                        state_color.g(),
                        state_color.b(),
                        32,
                    ))
                    .corner_radius(CornerRadius::same(99))
                    .inner_margin(Margin::symmetric(8, 2))
                    .show(ui, |ui| {
                        ui.label(
                            RichText::new(state_text)
                                .size(11.5)
                                .strong()
                                .color(state_color),
                        );
                    });

                if t.delta_saved_bytes > 0 {
                    egui::Frame::NONE
                        .fill(Color32::from_rgba_unmultiplied(34, 197, 94, 30))
                        .corner_radius(CornerRadius::same(99))
                        .inner_margin(Margin::symmetric(8, 2))
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new(format!(
                                    "Saved {} via Delta",
                                    fmt_bytes(t.delta_saved_bytes)
                                ))
                                .size(11.0)
                                .color(ACCENT_EMERALD),
                            );
                        });
                }

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .small_button("Remove")
                        .on_hover_text("Remove from list")
                        .clicked()
                    {
                        self.backend.remove(t.id);
                    }

                    if !t.output_path.is_empty()
                        && ui
                            .small_button("Open Folder")
                            .on_hover_text(&t.output_path)
                            .clicked()
                    {
                        open_in_file_manager(&PathBuf::from(&t.output_path));
                    }

                    match t.state {
                        TransferState::NeedsAuthRefresh => {
                            let btn = egui::Button::new(
                                RichText::new("Update Link")
                                    .strong()
                                    .color(Color32::from_rgb(20, 12, 0)),
                            )
                            .fill(ACCENT_AMBER);
                            if ui.add(btn).clicked() {
                                self.refresh_modal_id = Some(t.id);
                                self.refresh_url.clear();
                                self.refresh_headers.clear();
                            }
                        }
                        TransferState::Running | TransferState::Queued | TransferState::Probing => {
                            if ui.small_button("Pause").clicked() {
                                self.backend.pause(t.id);
                            }
                        }
                        TransferState::Paused | TransferState::Failed => {
                            let btn = egui::Button::new(
                                RichText::new("Resume")
                                    .strong()
                                    .color(Color32::from_rgb(5, 19, 31)),
                            )
                            .fill(ACCENT_CYAN);
                            if ui.add(btn).clicked() {
                                self.backend.resume(t.id);
                            }
                        }
                        TransferState::Completed | TransferState::Verifying => {}
                    }
                });
            });

            ui.add_space(6.0);
            let bar_color = if t.state == TransferState::Completed {
                ACCENT_EMERALD
            } else if t.state == TransferState::NeedsAuthRefresh {
                ACCENT_AMBER
            } else if t.state == TransferState::Failed {
                ACCENT_ROSE
            } else {
                ACCENT_CYAN
            };
            ui.add(
                egui::ProgressBar::new(pct)
                    .desired_height(8.0)
                    .fill(bar_color)
                    .corner_radius(CornerRadius::same(4)),
            );

            ui.add_space(4.0);
            ui.horizontal(|ui| {
                let total_str = t
                    .total_bytes
                    .map_or_else(|| "Unknown size".to_owned(), fmt_bytes);
                ui.label(
                    RichText::new(format!(
                        "{} / {}  ({:.1}%)",
                        fmt_bytes(t.bytes_downloaded),
                        total_str,
                        pct * 100.0
                    ))
                    .size(12.0)
                    .color(TEXT_MUTED),
                );

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if matches!(t.state, TransferState::Running | TransferState::Probing) {
                        let eta_part = fmt_eta(t.bytes_downloaded, t.total_bytes, t.speed_bps)
                            .map_or_else(String::new, |e| format!("  •  {e}"));
                        ui.label(
                            RichText::new(format!(
                                "{}  •  {} conn(s){}",
                                fmt_speed(t.speed_bps),
                                t.active_connections,
                                eta_part
                            ))
                            .size(12.0)
                            .color(TEXT_PRIMARY),
                        );
                    } else if !t.primary_url.is_empty() {
                        ui.label(
                            RichText::new(truncate_str(&t.primary_url, 60))
                                .size(11.5)
                                .color(TEXT_MUTED),
                        );
                    }
                });
            });
        });
    }

    fn render_remote_zip_tab(&mut self, ui: &mut egui::Ui, snap: &UiSnapshot) {
        card_frame().show(ui, |ui| {
            ui.label(RichText::new("Remote ZIP Inspector").size(16.0).strong());
            ui.label(
                RichText::new(
                    "Peek inside a huge online .zip archive (reads only <= 64 KB) and download just the files you need.",
                )
                .size(12.5)
                .color(TEXT_MUTED),
            );
            ui.add_space(8.0);

            ui.horizontal(|ui| {
                ui.add_sized(
                    Vec2::new((ui.available_width() - 125.0).max(200.0), 30.0),
                    egui::TextEdit::singleline(&mut self.zip_url)
                        .hint_text("https://example.com/archive.zip"),
                );
                let btn = egui::Button::new(
                    RichText::new("Inspect ZIP")
                        .strong()
                        .color(Color32::from_rgb(5, 19, 31)),
                )
                .fill(ACCENT_CYAN);
                if ui
                    .add_enabled(!snap.zip_loading, btn)
                    .clicked()
                    && !self.zip_url.trim().is_empty()
                {
                    self.zip_selected.clear();
                    self.backend.inspect_remote_zip(self.zip_url.trim().to_owned());
                }
            });

            if let Some(ref status) = snap.zip_status {
                ui.add_space(6.0);
                ui.label(RichText::new(status).color(ACCENT_CYAN).size(12.5));
            }
        });

        if !snap.zip_entries.is_empty() {
            ui.add_space(10.0);
            card_frame().show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.add_sized(
                        Vec2::new(220.0, 28.0),
                        egui::TextEdit::singleline(&mut self.zip_filter)
                            .hint_text("Filter files..."),
                    );
                    if ui.button("Select All").clicked() {
                        for e in &snap.zip_entries {
                            if self.zip_filter.is_empty()
                                || e.name
                                    .to_ascii_lowercase()
                                    .contains(&self.zip_filter.to_ascii_lowercase())
                            {
                                self.zip_selected.insert(e.name.clone());
                            }
                        }
                    }
                    if ui.button("Clear").clicked() {
                        self.zip_selected.clear();
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let ex_btn = egui::Button::new(
                            RichText::new(format!(
                                "Extract Selected ({})",
                                self.zip_selected.len()
                            ))
                            .strong()
                            .color(Color32::from_rgb(5, 19, 31)),
                        )
                        .fill(ACCENT_EMERALD);
                        if ui
                            .add_enabled(!snap.zip_loading && !self.zip_selected.is_empty(), ex_btn)
                            .clicked()
                        {
                            let list: Vec<String> = self.zip_selected.iter().cloned().collect();
                            self.backend.extract_remote_zip(
                                self.zip_url.trim().to_owned(),
                                self.zip_out_dir.clone(),
                                list,
                            );
                        }
                        if ui
                            .button("Folder...")
                            .on_hover_text(&self.zip_out_dir)
                            .clicked()
                            && let Some(dir) = rfd::FileDialog::new()
                                .set_directory(&self.zip_out_dir)
                                .pick_folder()
                        {
                            self.zip_out_dir = dir.to_string_lossy().into_owned();
                        }
                    });
                });

                ui.add_space(8.0);
                let needle = self.zip_filter.to_ascii_lowercase();
                egui::ScrollArea::vertical()
                    .max_height(360.0)
                    .show(ui, |ui| {
                        for entry in &snap.zip_entries {
                            if !needle.is_empty()
                                && !entry.name.to_ascii_lowercase().contains(&needle)
                            {
                                continue;
                            }
                            let mut checked = self.zip_selected.contains(&entry.name);
                            ui.horizontal(|ui| {
                                if ui.checkbox(&mut checked, &entry.name).changed() {
                                    if checked {
                                        self.zip_selected.insert(entry.name.clone());
                                    } else {
                                        self.zip_selected.remove(&entry.name);
                                    }
                                }
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        ui.label(
                                            RichText::new(fmt_bytes(entry.uncompressed_size))
                                                .size(12.0)
                                                .color(TEXT_MUTED),
                                        );
                                    },
                                );
                            });
                        }
                    });
            });
        }
    }

    fn render_delta_tab(&mut self, ui: &mut egui::Ui, snap: &UiSnapshot) {
        card_frame().show(ui, |ui| {
            ui.label(RichText::new("Smart Delta Update").size(16.0).strong());
            ui.label(
                RichText::new(
                    "Already have an older copy of a large file (ISO, game build, model)? BetterFDM reuses unchanged blocks locally and downloads only the differences.",
                )
                .size(12.5)
                .color(TEXT_MUTED),
            );
            ui.add_space(10.0);

            ui.horizontal(|ui| {
                ui.label("Old local file:     ");
                ui.add_sized(
                    Vec2::new((ui.available_width() - 95.0).max(180.0), 28.0),
                    egui::TextEdit::singleline(&mut self.delta_seed_path)
                        .hint_text("Select your previous version file..."),
                );
                if ui.button("Browse...").clicked()
                    && let Some(p) = rfd::FileDialog::new().pick_file()
                {
                    self.delta_seed_path = p.to_string_lossy().into_owned();
                }
            });

            ui.horizontal(|ui| {
                ui.label("New file URL:       ");
                ui.add_sized(
                    Vec2::new(ui.available_width().max(200.0), 28.0),
                    egui::TextEdit::singleline(&mut self.delta_url)
                        .hint_text("https://example.com/release-v2.iso"),
                );
            });

            ui.horizontal(|ui| {
                ui.label("Delta manifest:     ");
                ui.add_sized(
                    Vec2::new((ui.available_width() - 95.0).max(180.0), 28.0),
                    egui::TextEdit::singleline(&mut self.delta_manifest)
                        .hint_text("URL or local .bfdm-delta.json manifest"),
                );
                if ui.button("Browse...").clicked()
                    && let Some(p) = rfd::FileDialog::new()
                        .add_filter("BetterFDM Delta Manifest", &["json"])
                        .pick_file()
                {
                    self.delta_manifest = p.to_string_lossy().into_owned();
                }
            });

            ui.horizontal(|ui| {
                ui.label("Save to folder:     ");
                ui.add_sized(
                    Vec2::new((ui.available_width() - 95.0).max(180.0), 28.0),
                    egui::TextEdit::singleline(&mut self.delta_out_dir),
                );
                if ui.button("Folder...").clicked()
                    && let Some(dir) = rfd::FileDialog::new()
                        .set_directory(&self.delta_out_dir)
                        .pick_folder()
                {
                    self.delta_out_dir = dir.to_string_lossy().into_owned();
                }
            });

            ui.add_space(6.0);
            let btn = egui::Button::new(
                RichText::new("Start Delta Download")
                    .strong()
                    .color(Color32::from_rgb(5, 19, 31)),
            )
            .fill(ACCENT_CYAN);
            if ui.add(btn).clicked() {
                self.backend.enqueue(AddTransferRequest {
                    primary_url: self.delta_url.trim().to_owned(),
                    mirrors: Vec::new(),
                    headers: Vec::new(),
                    output_dir: Some(self.delta_out_dir.trim().to_owned()),
                    output_filename: None,
                    congestion_profile: snap.runtime_config.default_profile,
                    max_rate_bps: None,
                    expected_hash: None,
                    extraction_mode: ExtractionModeDto::None,
                    priority: None,
                    delta_seed_path: Some(self.delta_seed_path.trim().to_owned()),
                    delta_manifest: Some(self.delta_manifest.trim().to_owned()),
                    apply_rules: Some(false),
                });
                self.tab = NavTab::Downloads;
            }
        });

        ui.add_space(12.0);

        card_frame().show(ui, |ui| {
            ui.label(RichText::new("Create a Delta Manifest").size(15.0).strong());
            ui.label(
                RichText::new(
                    "Publishing a release? Index any file into a small .bfdm-delta.json manifest so users can delta-update it.",
                )
                .size(12.5)
                .color(TEXT_MUTED),
            );
            ui.add_space(8.0);

            ui.horizontal(|ui| {
                ui.add_sized(
                    Vec2::new((ui.available_width() - 220.0).max(180.0), 28.0),
                    egui::TextEdit::singleline(&mut self.delta_index_file)
                        .hint_text("Pick any local file to index..."),
                );
                if ui.button("Browse...").clicked()
                    && let Some(p) = rfd::FileDialog::new().pick_file()
                {
                    self.delta_index_file = p.to_string_lossy().into_owned();
                }
                if ui
                    .add_enabled(
                        !snap.delta_busy && !self.delta_index_file.trim().is_empty(),
                        egui::Button::new("Generate Manifest"),
                    )
                    .clicked()
                {
                    self.backend
                        .create_delta_manifest(PathBuf::from(self.delta_index_file.trim()), 64);
                }
            });

            if let Some(ref msg) = snap.delta_status {
                ui.add_space(6.0);
                ui.label(RichText::new(msg).color(ACCENT_EMERALD).size(12.5));
            }
        });
    }

    fn render_rules_tab(&mut self, ui: &mut egui::Ui, snap: &UiSnapshot) {
        card_frame().show(ui, |ui| {
            ui.label(RichText::new("Auto-Sort Rules").size(16.0).strong());
            ui.label(
                RichText::new(
                    "Automatically place matching downloads into neat subfolders or auto-extract archives.",
                )
                .size(12.5)
                .color(TEXT_MUTED),
            );
            ui.add_space(8.0);

            ui.horizontal(|ui| {
                ui.label(RichText::new("Quick Presets:").size(12.5).color(TEXT_MUTED));
                if ui.small_button("+ Put .iso in ISOs/").clicked() {
                    self.backend.create_rule(CreateRoutingRuleRequest {
                        name: "ISO Images".to_owned(),
                        enabled: true,
                        priority: 10,
                        host_pattern: None,
                        filename_pattern: Some("*.iso".to_owned()),
                        url_pattern: None,
                        target_subfolder: Some("ISOs".to_owned()),
                        congestion_profile: None,
                        max_rate_bps: None,
                        queue_priority: None,
                        extraction_mode: None,
                    });
                }
                if ui.small_button("+ Auto-extract .tar.zst").clicked() {
                    self.backend.create_rule(CreateRoutingRuleRequest {
                        name: "Auto-Extract Tar.Zst".to_owned(),
                        enabled: true,
                        priority: 10,
                        host_pattern: None,
                        filename_pattern: Some("*.tar.zst".to_owned()),
                        url_pattern: None,
                        target_subfolder: Some("Extracted".to_owned()),
                        congestion_profile: None,
                        max_rate_bps: None,
                        queue_priority: None,
                        extraction_mode: Some("stream_tar".to_owned()),
                    });
                }
                if ui.small_button("+ Put .zip in Archives/").clicked() {
                    self.backend.create_rule(CreateRoutingRuleRequest {
                        name: "ZIP Archives".to_owned(),
                        enabled: true,
                        priority: 5,
                        host_pattern: None,
                        filename_pattern: Some("*.zip".to_owned()),
                        url_pattern: None,
                        target_subfolder: Some("Archives".to_owned()),
                        congestion_profile: None,
                        max_rate_bps: None,
                        queue_priority: None,
                        extraction_mode: None,
                    });
                }
            });

            ui.add_space(10.0);
            ui.horizontal(|ui| {
                ui.add_sized(
                    Vec2::new(170.0, 28.0),
                    egui::TextEdit::singleline(&mut self.rule_name).hint_text("Rule name"),
                );
                ui.add_sized(
                    Vec2::new(160.0, 28.0),
                    egui::TextEdit::singleline(&mut self.rule_filename)
                        .hint_text("File pattern (e.g. *.iso)"),
                );
                ui.add_sized(
                    Vec2::new(160.0, 28.0),
                    egui::TextEdit::singleline(&mut self.rule_host)
                        .hint_text("Site (e.g. *.github.com)"),
                );
            });
            ui.horizontal(|ui| {
                ui.add_sized(
                    Vec2::new(170.0, 28.0),
                    egui::TextEdit::singleline(&mut self.rule_subfolder)
                        .hint_text("Subfolder (e.g. ISOs)"),
                );
                egui::ComboBox::from_id_salt("rule_extract_combo")
                    .selected_text(match self.rule_extract_idx {
                        1 => "Auto-extract .tar.zst/.gz",
                        2 => "Auto-extract remote ZIP",
                        _ => "Save file normally",
                    })
                    .show_ui(ui, |ui| {
                        ui.selectable_value(&mut self.rule_extract_idx, 0, "Save file normally");
                        ui.selectable_value(
                            &mut self.rule_extract_idx,
                            1,
                            "Auto-extract .tar.zst/.gz",
                        );
                        ui.selectable_value(
                            &mut self.rule_extract_idx,
                            2,
                            "Auto-extract remote ZIP",
                        );
                    });

                let add_btn = egui::Button::new(
                    RichText::new("Add Rule")
                        .strong()
                        .color(Color32::from_rgb(5, 19, 31)),
                )
                .fill(ACCENT_CYAN);
                if ui.add(add_btn).clicked() {
                    self.backend.create_rule(CreateRoutingRuleRequest {
                        name: self.rule_name.trim().to_owned(),
                        enabled: true,
                        priority: 10,
                        host_pattern: (!self.rule_host.trim().is_empty())
                            .then(|| self.rule_host.trim().to_owned()),
                        filename_pattern: (!self.rule_filename.trim().is_empty())
                            .then(|| self.rule_filename.trim().to_owned()),
                        url_pattern: None,
                        target_subfolder: (!self.rule_subfolder.trim().is_empty())
                            .then(|| self.rule_subfolder.trim().to_owned()),
                        congestion_profile: None,
                        max_rate_bps: None,
                        queue_priority: None,
                        extraction_mode: match self.rule_extract_idx {
                            1 => Some("stream_tar".to_owned()),
                            2 => Some("remote_zip".to_owned()),
                            _ => None,
                        },
                    });
                    self.rule_name.clear();
                    self.rule_host.clear();
                    self.rule_filename.clear();
                    self.rule_subfolder.clear();
                    self.rule_extract_idx = 0;
                }
            });
        });

        ui.add_space(10.0);
        card_frame().show(ui, |ui| {
            ui.label(RichText::new("Active Rules").size(15.0).strong());
            if snap.rules.is_empty() {
                ui.label(
                    RichText::new("No rules yet. Click one of the presets above to try it out.")
                        .color(TEXT_MUTED),
                );
            } else {
                for rule in &snap.rules {
                    item_frame().show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.label(RichText::new(&rule.name).strong());
                            let mut parts = Vec::new();
                            if let Some(ref f) = rule.filename_pattern {
                                parts.push(format!("files: {f}"));
                            }
                            if let Some(ref h) = rule.host_pattern {
                                parts.push(format!("site: {h}"));
                            }
                            if let Some(ref d) = rule.target_subfolder {
                                parts.push(format!("-> {d}/"));
                            }
                            ui.label(RichText::new(parts.join("  •  ")).color(TEXT_MUTED));
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui.small_button("Delete").clicked() {
                                        self.backend.delete_rule(rule.id);
                                    }
                                },
                            );
                        });
                    });
                    ui.add_space(6.0);
                }
            }
        });
    }

    fn render_settings_tab(&mut self, ui: &mut egui::Ui, snap: &UiSnapshot) {
        if !self.settings_synced {
            self.cap_enabled = snap.runtime_config.global_max_rate_bps.is_some();
            if let Some(bps) = snap.runtime_config.global_max_rate_bps {
                self.cap_mbps = (bps as f64 / (1024.0 * 1024.0)).max(0.5);
            }
            self.max_concurrent = snap.runtime_config.max_concurrent_transfers.clamp(1, 16);
            self.settings_synced = true;
        }

        egui::ScrollArea::vertical().show(ui, |ui| {
            card_frame().show(ui, |ui| {
                ui.label(
                    RichText::new("Speed & Bandwidth Limits")
                        .size(16.0)
                        .strong(),
                );
                ui.add_space(6.0);

                ui.horizontal(|ui| {
                    ui.checkbox(&mut self.cap_enabled, "Limit total download speed:");
                    ui.add_enabled(
                        self.cap_enabled,
                        egui::Slider::new(&mut self.cap_mbps, 0.5..=250.0)
                            .suffix(" MB/s")
                            .logarithmic(true),
                    );
                });

                ui.horizontal(|ui| {
                    ui.label("Simultaneous downloads:");
                    ui.add(egui::Slider::new(&mut self.max_concurrent, 1..=16));
                });

                ui.add_space(6.0);
                let save_btn = egui::Button::new(
                    RichText::new("Apply Settings")
                        .strong()
                        .color(Color32::from_rgb(5, 19, 31)),
                )
                .fill(ACCENT_CYAN);
                if ui.add(save_btn).clicked() {
                    self.backend.update_config(UpdateDaemonConfigRequest {
                        default_profile: None,
                        global_max_rate_bps: self
                            .cap_enabled
                            .then_some((self.cap_mbps * 1024.0 * 1024.0) as u64),
                        clear_global_max_rate: !self.cap_enabled,
                        max_concurrent_transfers: Some(self.max_concurrent),
                    });
                }
            });

            ui.add_space(10.0);
            card_frame().show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("Automatic Speed Schedules (UTC)")
                            .size(15.5)
                            .strong(),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .small_button("+ Overnight Max Speed (23:00-07:00)")
                            .clicked()
                        {
                            self.backend.create_schedule(CreateScheduleRequest {
                                name: "Overnight Max Speed".to_owned(),
                                enabled: true,
                                days_mask: 0x7F,
                                start_minute: 23 * 60,
                                end_minute: 7 * 60,
                                congestion_profile: CongestionProfile::FullThrottle,
                                global_max_rate_bps: None,
                            });
                        }
                    });
                });
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.add_sized(
                        Vec2::new(150.0, 26.0),
                        egui::TextEdit::singleline(&mut self.sched_name).hint_text("Schedule name"),
                    );
                    ui.label("From");
                    ui.add_sized(
                        Vec2::new(60.0, 26.0),
                        egui::TextEdit::singleline(&mut self.sched_start),
                    );
                    ui.label("to");
                    ui.add_sized(
                        Vec2::new(60.0, 26.0),
                        egui::TextEdit::singleline(&mut self.sched_end),
                    );
                    egui::ComboBox::from_id_salt("sched_profile_combo")
                        .selected_text(profile_label(self.sched_profile))
                        .show_ui(ui, |ui| {
                            for p in [
                                CongestionProfile::FullThrottle,
                                CongestionProfile::Balanced,
                                CongestionProfile::Realtime,
                            ] {
                                ui.selectable_value(&mut self.sched_profile, p, profile_label(p));
                            }
                        });
                    ui.add_sized(
                        Vec2::new(90.0, 26.0),
                        egui::TextEdit::singleline(&mut self.sched_cap_mbps).hint_text("MB/s cap"),
                    );
                    if ui.button("Add").clicked() {
                        match (parse_hhmm(&self.sched_start), parse_hhmm(&self.sched_end)) {
                            (Ok(start_minute), Ok(end_minute)) => {
                                let cap = self
                                    .sched_cap_mbps
                                    .trim()
                                    .parse::<f64>()
                                    .ok()
                                    .filter(|&v| v > 0.0)
                                    .map(|mb| (mb * 1024.0 * 1024.0) as u64);
                                self.backend.create_schedule(CreateScheduleRequest {
                                    name: self.sched_name.trim().to_owned(),
                                    enabled: true,
                                    days_mask: 0x7F,
                                    start_minute,
                                    end_minute,
                                    congestion_profile: self.sched_profile,
                                    global_max_rate_bps: cap,
                                });
                                self.sched_name.clear();
                                self.sched_cap_mbps.clear();
                            }
                            _ => self.backend.set_banner(
                                "Use HH:MM format for start and end times (e.g. 23:00).",
                                false,
                            ),
                        }
                    }
                });

                ui.add_space(8.0);
                for s in &snap.schedules {
                    item_frame().show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.label(RichText::new(&s.name).strong());
                            ui.label(
                                RichText::new(format!(
                                    "{:02}:{:02}-{:02}:{:02} UTC  •  {}  •  {}",
                                    s.start_minute / 60,
                                    s.start_minute % 60,
                                    s.end_minute / 60,
                                    s.end_minute % 60,
                                    profile_label(s.congestion_profile),
                                    s.global_max_rate_bps.map_or_else(
                                        || "Unlimited".to_owned(),
                                        |b| fmt_speed(b as f64)
                                    )
                                ))
                                .color(TEXT_MUTED),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui.small_button("Delete").clicked() {
                                        self.backend.delete_schedule(s.id);
                                    }
                                },
                            );
                        });
                    });
                    ui.add_space(4.0);
                }
            });

            if let Some(ref data) = snap.stats {
                ui.add_space(10.0);
                card_frame().show(ui, |ui| {
                    ui.label(RichText::new("Transfer Statistics").size(15.5).strong());
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        stat_tile(
                            ui,
                            "Total Transfers",
                            &data.stats.total_transfers.to_string(),
                            TEXT_PRIMARY,
                        );
                        stat_tile(
                            ui,
                            "Completed",
                            &data.stats.completed_transfers.to_string(),
                            ACCENT_EMERALD,
                        );
                        stat_tile(
                            ui,
                            "Downloaded",
                            &fmt_bytes(data.stats.total_downloaded_bytes),
                            ACCENT_CYAN,
                        );
                        stat_tile(
                            ui,
                            "Delta Saved",
                            &fmt_bytes(data.stats.total_delta_saved_bytes),
                            ACCENT_EMERALD,
                        );
                    });
                });
            }
        });
    }

    fn render_refresh_modal(&mut self, ctx: &egui::Context) {
        let Some(target_id) = self.refresh_modal_id else {
            return;
        };

        let mut open = true;
        egui::Window::new(format!("Update Expired Link (#{target_id})"))
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
            .open(&mut open)
            .show(ctx, |ui| {
                ui.set_min_width(420.0);
                ui.label(
                    RichText::new(
                        "This download link expired (HTTP 401/403/410). Paste a fresh link below — BetterFDM will verify existing bytes and resume without losing progress.",
                    )
                    .size(12.5)
                    .color(TEXT_MUTED),
                );
                ui.add_space(8.0);
                ui.label("Fresh URL:");
                ui.add_sized(
                    Vec2::new(410.0, 28.0),
                    egui::TextEdit::singleline(&mut self.refresh_url)
                        .hint_text("https://..."),
                );
                ui.add_space(6.0);
                ui.label("Optional updated headers (one per line: Name: Value):");
                ui.add_sized(
                    Vec2::new(410.0, 64.0),
                    egui::TextEdit::multiline(&mut self.refresh_headers),
                );
                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    if ui.button("Cancel").clicked() {
                        self.refresh_modal_id = None;
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let ok_btn = egui::Button::new(
                            RichText::new("Verify & Resume")
                                .strong()
                                .color(Color32::from_rgb(5, 19, 31)),
                        )
                        .fill(ACCENT_EMERALD);
                        if ui.add(ok_btn).clicked() {
                            let headers: Vec<(String, String)> = self
                                .refresh_headers
                                .lines()
                                .filter_map(|line| {
                                    let (k, v) = line.split_once(':')?;
                                    let k = k.trim();
                                    (!k.is_empty()).then(|| (k.to_owned(), v.trim().to_owned()))
                                })
                                .collect();
                            let url = (!self.refresh_url.trim().is_empty())
                                .then(|| self.refresh_url.trim().to_owned());
                            self.backend.refresh_auth(target_id, url, headers);
                            self.refresh_modal_id = None;
                        }
                    });
                });
            });

        if !open {
            self.refresh_modal_id = None;
        }
    }
}

impl eframe::App for BetterFdmApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if !self.theme_initialized {
            apply_theme(ctx);
            self.backend.attach_egui_ctx(ctx.clone());
            self.theme_initialized = true;
        }

        let snap = self.backend.snapshot();
        self.handle_dropped_files(ctx, snap.runtime_config.default_profile);

        self.render_top_bar(ctx, &snap);
        self.render_sidebar(ctx, &snap);

        egui::CentralPanel::default()
            .frame(
                egui::Frame::NONE
                    .fill(BG_DEEP)
                    .inner_margin(Margin::same(16)),
            )
            .show(ctx, |ui| {
                if let Some((ref msg, is_ok, _)) = snap.banner {
                    let accent = if is_ok { ACCENT_EMERALD } else { ACCENT_ROSE };
                    egui::Frame::NONE
                        .fill(Color32::from_rgba_unmultiplied(
                            accent.r(),
                            accent.g(),
                            accent.b(),
                            26,
                        ))
                        .stroke(Stroke::new(1.0_f32, accent))
                        .corner_radius(CornerRadius::same(8))
                        .inner_margin(Margin::symmetric(12, 8))
                        .show(ui, |ui| {
                            ui.label(RichText::new(msg).color(accent).size(12.5));
                        });
                    ui.add_space(10.0);
                }

                match self.tab {
                    NavTab::Downloads => self.render_downloads_tab(ui, &snap),
                    NavTab::RemoteZip => self.render_remote_zip_tab(ui, &snap),
                    NavTab::DeltaUpdate => self.render_delta_tab(ui, &snap),
                    NavTab::AutoSort => self.render_rules_tab(ui, &snap),
                    NavTab::Settings => self.render_settings_tab(ui, &snap),
                }
            });

        self.render_refresh_modal(ctx);
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.backend.shutdown();
    }
}

fn stat_tile(ui: &mut egui::Ui, label: &str, value: &str, color: Color32) {
    item_frame().show(ui, |ui| {
        ui.set_min_width(135.0);
        ui.label(RichText::new(label).size(11.5).color(TEXT_MUTED));
        ui.label(RichText::new(value).size(17.0).strong().color(color));
    });
}

fn draw_mini_sparkline(ui: &mut egui::Ui, samples: &std::collections::VecDeque<f64>) {
    let desired = Vec2::new(180.0, 26.0);
    let (rect, _) = ui.allocate_exact_size(desired, egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, CornerRadius::same(6), BG_CARD);
    painter.rect_stroke(
        rect,
        CornerRadius::same(6),
        Stroke::new(1.0_f32, BORDER_SUBTLE),
        egui::StrokeKind::Inside,
    );

    if samples.len() < 2 {
        return;
    }
    let max_val = samples.iter().copied().fold(1024.0 * 1024.0, f64::max);
    let step_x = (rect.width() - 8.0) / (samples.len() - 1) as f32;
    let points: Vec<egui::Pos2> = samples
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            let norm = (v / max_val).clamp(0.0, 1.0) as f32;
            let x = rect.left() + 4.0 + i as f32 * step_x;
            let y = rect.bottom() - 4.0 - norm * (rect.height() - 8.0);
            egui::pos2(x, y)
        })
        .collect();
    painter.add(egui::Shape::line(points, Stroke::new(1.8_f32, ACCENT_CYAN)));
}

fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_owned()
    } else {
        let mut out: String = s.chars().take(max_chars.saturating_sub(3)).collect();
        out.push_str("...");
        out
    }
}
