use std::path::{Path, PathBuf};
use std::process::Command;

use betterfdm_core::{CongestionProfile, TransferState};
use eframe::egui::{self, Color32, CornerRadius, Margin, Stroke, Visuals};

pub const BG_DEEP: Color32 = Color32::from_rgb(11, 15, 23);
pub const BG_SIDEBAR: Color32 = Color32::from_rgb(15, 21, 32);
pub const BG_CARD: Color32 = Color32::from_rgb(20, 28, 42);
pub const BG_ELEVATED: Color32 = Color32::from_rgb(27, 37, 54);
pub const BORDER_SUBTLE: Color32 = Color32::from_rgb(41, 54, 76);

pub const TEXT_PRIMARY: Color32 = Color32::from_rgb(235, 241, 250);
pub const TEXT_MUTED: Color32 = Color32::from_rgb(142, 159, 184);

pub const ACCENT_CYAN: Color32 = Color32::from_rgb(56, 189, 248);
pub const ACCENT_EMERALD: Color32 = Color32::from_rgb(34, 197, 94);
pub const ACCENT_AMBER: Color32 = Color32::from_rgb(245, 158, 11);
pub const ACCENT_ROSE: Color32 = Color32::from_rgb(239, 68, 68);
pub const ACCENT_INDIGO: Color32 = Color32::from_rgb(129, 140, 248);

/// Applies the BetterFDM modern dark theme to an `egui::Context`.
pub fn apply_theme(ctx: &egui::Context) {
    let mut visuals = Visuals::dark();
    visuals.panel_fill = BG_DEEP;
    visuals.window_fill = BG_CARD;
    visuals.extreme_bg_color = Color32::from_rgb(8, 11, 18);
    visuals.faint_bg_color = BG_ELEVATED;
    visuals.override_text_color = Some(TEXT_PRIMARY);

    visuals.widgets.noninteractive.bg_fill = BG_CARD;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0_f32, BORDER_SUBTLE);
    visuals.widgets.noninteractive.corner_radius = CornerRadius::same(8);

    visuals.widgets.inactive.bg_fill = BG_ELEVATED;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0_f32, BORDER_SUBTLE);
    visuals.widgets.inactive.corner_radius = CornerRadius::same(8);
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0_f32, TEXT_PRIMARY);

    visuals.widgets.hovered.bg_fill = Color32::from_rgb(36, 49, 71);
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0_f32, ACCENT_CYAN);
    visuals.widgets.hovered.corner_radius = CornerRadius::same(8);

    visuals.widgets.active.bg_fill = Color32::from_rgb(42, 60, 88);
    visuals.widgets.active.bg_stroke = Stroke::new(1.2_f32, ACCENT_CYAN);
    visuals.widgets.active.corner_radius = CornerRadius::same(8);

    visuals.selection.bg_fill = Color32::from_rgba_unmultiplied(56, 189, 248, 55);
    visuals.selection.stroke = Stroke::new(1.0_f32, ACCENT_CYAN);

    ctx.set_visuals(visuals);

    let mut style = (*ctx.style()).clone();
    style.spacing.item_spacing = egui::vec2(10.0, 8.0);
    style.spacing.button_padding = egui::vec2(12.0, 6.0);
    style.spacing.window_margin = Margin::same(16);
    ctx.set_style(style);
}

/// Returns a reusable rounded card `egui::Frame`.
pub fn card_frame() -> egui::Frame {
    egui::Frame::NONE
        .fill(BG_CARD)
        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
        .corner_radius(CornerRadius::same(10))
        .inner_margin(Margin::same(14))
}

/// Returns a highlighted subtle surface `egui::Frame` for inner rows/items.
pub fn item_frame() -> egui::Frame {
    egui::Frame::NONE
        .fill(BG_ELEVATED)
        .stroke(Stroke::new(1.0_f32, BORDER_SUBTLE))
        .corner_radius(CornerRadius::same(9))
        .inner_margin(Margin::same(12))
}

/// Renders a vertically centered, comfortably padded single-line text input.
pub fn styled_input(
    ui: &mut egui::Ui,
    text: &mut String,
    hint: &str,
    width: f32,
    height: f32,
) -> egui::Response {
    let mut edit = egui::TextEdit::singleline(text)
        .vertical_align(egui::Align::Center)
        .margin(Margin::symmetric(10, 6))
        .min_size(egui::vec2(width, height));
    if !hint.is_empty() {
        edit = edit.hint_text(hint);
    }
    ui.add_sized(egui::vec2(width, height), edit)
}

/// Human-friendly label & color for each `TransferState`.
#[must_use]
pub const fn state_badge(state: TransferState) -> (&'static str, Color32) {
    match state {
        TransferState::Queued => ("Queued", TEXT_MUTED),
        TransferState::Probing => ("Connecting", ACCENT_CYAN),
        TransferState::Running => ("Downloading", ACCENT_CYAN),
        TransferState::Paused => ("Paused", ACCENT_INDIGO),
        TransferState::NeedsAuthRefresh => ("Link Expired", ACCENT_AMBER),
        TransferState::Verifying => ("Verifying", ACCENT_EMERALD),
        TransferState::Completed => ("Completed", ACCENT_EMERALD),
        TransferState::Failed => ("Failed", ACCENT_ROSE),
    }
}

/// Human-friendly label for each `CongestionProfile`.
#[must_use]
pub const fn profile_label(profile: CongestionProfile) -> &'static str {
    match profile {
        CongestionProfile::FullThrottle => "Max Speed",
        CongestionProfile::Balanced => "Balanced",
        CongestionProfile::Realtime => "Gaming & Calls",
    }
}

/// Short plain-English explanation of each `CongestionProfile`.
#[must_use]
pub const fn profile_description(profile: CongestionProfile) -> &'static str {
    match profile {
        CongestionProfile::FullThrottle => {
            "Uses 100% of available bandwidth with no latency throttling."
        }
        CongestionProfile::Balanced => {
            "Smart auto-pacing (+25ms max queue delay) — fast and smooth for browsing."
        }
        CongestionProfile::Realtime => {
            "Protects online gaming, Discord, and video calls (+10ms max queue delay)."
        }
    }
}

/// Formats byte counts cleanly (`B`, `KB`, `MB`, `GB`, `TB`).
#[must_use]
pub fn fmt_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut val = bytes as f64;
    let mut idx = 0usize;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.2} {}", UNITS[idx])
    }
}

/// Formats transfer throughput cleanly (`KB/s` or `MB/s`).
#[must_use]
pub fn fmt_speed(bps: f64) -> String {
    if !bps.is_finite() || bps <= 0.0 {
        return "0.00 MB/s".to_owned();
    }
    if bps < 1024.0 * 1024.0 {
        format!("{:.1} KB/s", bps / 1024.0)
    } else {
        format!("{:.2} MB/s", bps / (1024.0 * 1024.0))
    }
}

/// Estimates human-readable remaining time from remaining bytes and speed.
#[must_use]
pub fn fmt_eta(downloaded: u64, total: Option<u64>, speed_bps: f64) -> Option<String> {
    let total = total?;
    if downloaded >= total || !speed_bps.is_finite() || speed_bps < 1.0 {
        return None;
    }
    let rem = total.saturating_sub(downloaded) as f64;
    let secs = (rem / speed_bps).ceil() as u64;
    if secs < 60 {
        Some(format!("{secs}s left"))
    } else if secs < 3600 {
        Some(format!("{}m {:02}s left", secs / 60, secs % 60))
    } else {
        let hrs = secs / 3600;
        let mins = (secs % 3600) / 60;
        Some(format!("{hrs}h {mins:02}m left"))
    }
}

/// Resolves the user's standard Downloads folder across Windows, macOS, and Linux.
#[must_use]
pub fn default_downloads_dir() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(profile) = std::env::var_os("USERPROFILE") {
            let dl = PathBuf::from(profile).join("Downloads");
            if dl.exists() {
                return dl;
            }
        }
    }
    #[cfg(not(windows))]
    {
        if let Some(home) = std::env::var_os("HOME") {
            let dl = PathBuf::from(home).join("Downloads");
            if dl.exists() {
                return dl;
            }
        }
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// Opens the containing folder of `path` (or selects the file in Windows Explorer / macOS Finder).
pub fn open_in_file_manager(path: &Path) {
    #[cfg(windows)]
    {
        if path.exists() && path.is_file() {
            let arg = format!("/select,{}", path.display());
            let _ = Command::new("explorer.exe").arg(arg).spawn();
        } else {
            let dir = if path.is_dir() {
                path
            } else {
                path.parent().unwrap_or(path)
            };
            let _ = Command::new("explorer.exe").arg(dir).spawn();
        }
    }
    #[cfg(target_os = "macos")]
    {
        if path.exists() && path.is_file() {
            let _ = Command::new("open").arg("-R").arg(path).spawn();
        } else {
            let dir = if path.is_dir() {
                path
            } else {
                path.parent().unwrap_or(path)
            };
            let _ = Command::new("open").arg(dir).spawn();
        }
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let dir = if path.is_dir() {
            path
        } else {
            path.parent().unwrap_or(path)
        };
        let _ = Command::new("xdg-open").arg(dir).spawn();
    }
}

/// Procedurally generates a crisp 32×32 RGBA desktop icon (cyan-to-emerald down-arrow emblem).
#[must_use]
pub fn generate_app_icon() -> egui::IconData {
    let size = 32usize;
    let mut rgba = vec![0u8; size * size * 4];

    for y in 0..size {
        for x in 0..size {
            let idx = (y * size + x) * 4;
            let dx = x as f32 - 15.5;
            let dy = y as f32 - 15.5;
            let dist = (dx * dx + dy * dy).sqrt();

            // Rounded square dark badge
            let in_badge = dx.abs() <= 14.0 && dy.abs() <= 14.0 && dist <= 18.0;
            if !in_badge {
                continue;
            }

            // Downward arrow silhouette
            let in_shaft = (13..=18).contains(&x) && (7..=19).contains(&y);
            let in_head = (16..=24).contains(&y) && (dx.abs() <= (24.5 - y as f32));
            let in_tray = (25..=27).contains(&y) && (8..=23).contains(&x);

            if in_shaft || in_head || in_tray {
                // Smooth cyan -> emerald vertical gradient
                let t = (y as f32 / 31.0).clamp(0.0, 1.0);
                rgba[idx] = (56.0 * (1.0 - t) + 34.0 * t) as u8;
                rgba[idx + 1] = (189.0 * (1.0 - t) + 197.0 * t) as u8;
                rgba[idx + 2] = (248.0 * (1.0 - t) + 94.0 * t) as u8;
                rgba[idx + 3] = 255;
            } else {
                rgba[idx] = 17;
                rgba[idx + 1] = 24;
                rgba[idx + 2] = 39;
                rgba[idx + 3] = 255;
            }
        }
    }

    egui::IconData {
        rgba,
        width: size as u32,
        height: size as u32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_bytes_speed_and_eta_cleanly() {
        assert_eq!(fmt_bytes(512), "512 B");
        assert_eq!(fmt_bytes(1024 * 1024), "1.00 MB");
        assert_eq!(fmt_speed(10.0 * 1024.0 * 1024.0), "10.00 MB/s");
        assert_eq!(fmt_eta(0, Some(120), 2.0), Some("1m 00s left".to_owned()));
        assert_eq!(fmt_eta(120, Some(120), 2.0), None);
    }

    #[test]
    fn generates_valid_32x32_rgba_icon() {
        let icon = generate_app_icon();
        assert_eq!(icon.width, 32);
        assert_eq!(icon.height, 32);
        assert_eq!(icon.rgba.len(), 32 * 32 * 4);
    }
}
