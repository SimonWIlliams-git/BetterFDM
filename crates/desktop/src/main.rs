#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;
mod backend;
mod theme;

use std::process::ExitCode;

use eframe::egui;
use tracing_subscriber::EnvFilter;

use app::BetterFdmApp;
use backend::DesktopBackend;
use theme::generate_app_icon;

fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

    let backend = match DesktopBackend::start() {
        Ok(b) => b,
        Err(err) => {
            eprintln!("error: failed to start BetterFDM desktop engine: {err}");
            return ExitCode::FAILURE;
        }
    };

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("BetterFDM")
            .with_inner_size([1080.0, 700.0])
            .with_min_inner_size([820.0, 540.0])
            .with_drag_and_drop(true)
            .with_icon(generate_app_icon()),
        ..eframe::NativeOptions::default()
    };

    let res = eframe::run_native(
        "BetterFDM",
        options,
        Box::new(move |_cc| Ok(Box::new(BetterFdmApp::new(backend)))),
    );

    if let Err(err) = res {
        eprintln!("error: desktop UI exited with error: {err}");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
