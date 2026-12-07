# Changelog

All notable changes to **BetterFDM** are documented in this file.

## [2.1.0] — Native Desktop App (`BetterFDM`)

### Added
- **Native 100% Rust Desktop App (`crates/desktop`, binary `BetterFDM`)**:
  - Built on `eframe`/`egui` + native OS file/folder dialogs (`rfd`) with **zero Electron, zero WebView, zero terminal, and zero Bearer token copy-pasting** — embeds the full `betterfdm-core` engine directly in-process on a background Tokio runtime with zero performance overhead.
  - Intuitive English UI with 1-click Speed Mode buttons (**Max Speed**, **Balanced**, **Gaming & Calls**), Quick Download bar with native Folder picker, drag & drop `.meta4`/`.txt` import, live throughput sparkline + real-time ETA, one-click **Open Folder**, guided **Update Expired Link** dialog, **Remote ZIP Inspector**, **Smart Delta Update**, **Auto-Sort Rules** presets, and **Settings & Schedules**.
- **Windows Start Menu Installer (`scripts/install.ps1`) & Cross-Platform Release Packaging**:
  - Prebuilt release archives now bundle `BetterFDM` (Desktop App) alongside `betterfdm` (CLI) and `betterfdmd` (Daemon), and `install.ps1` automatically creates a **Start Menu shortcut** for instant one-click launch.

## [2.0.0] — Embedded WebUI, Automation, Browser Companion & IPC v2

### Added
- **Embedded Zero-CDN WebUI (`betterfdmd`)**:
  - Served directly at `http://127.0.0.1:47219/` via `include_str!` with strict CSP (`default-src 'self'; script-src 'self'; style-src 'self'`), `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, and zero `innerHTML` usage.
  - Live WebSocket throughput sparkline, RTT queue delay telemetry, pause/resume/remove, one-click `NeedsAuthRefresh` modal, Delta-Sync enqueueing, Remote ZIP Inspector & selective extractor, Smart Routing Rules UI, Live Config & Bandwidth Schedules, and Analytics/Activity log.
  - Optional `--no-webui` daemon flag and `#token=<HEX>` fragment handoff (cleared immediately via `history.replaceState`).
- **Smart Auto-Routing Rules Engine (`crates/core/src/rules.rs`, `/v2/rules`, `betterfdm rules`)**:
  - Case-insensitive glob matching (`*`, `?`) on host, filename, and URL to auto-assign safe relative destination subfolders, congestion profile, rate limit, queue priority, and streaming extraction mode.
- **Time-of-Day Bandwidth Scheduler & Global Aggregate Rate Limiter**:
  - Daemon-wide `GlobalRateLimiter` shared across all concurrent transfers and live-updatable via `PATCH /v2/config` or `betterfdm config set`.
  - Persisted UTC time-of-day schedules (supporting overnight windows such as `23:00`–`07:00`) via `/v2/schedules` and `betterfdm schedule`.
- **Browser Extension & Native Messaging Host (`extensions/chromium/`, `betterfdm native-host`)**:
  - Standard 4-byte LE length-prefixed stdio Native Messaging bridge (`betterfdm native-host`) + Manifest V3 Chromium companion extension for one-click download handoff and `NeedsAuthRefresh` resolution.
- **IPC Protocol v2 (`PROTOCOL_VERSION = 2`) & Diagnostics**:
  - Full backward compatibility for `/v1/*` routes alongside `/v2/config`, `/v2/stats`, `/v2/rules`, `/v2/schedules`, `/v2/batch`, `/v2/metalink`, `/v2/remote-zip/*`, `/v2/transfers/{id}`, `/v2/transfers/pause-all`, and `/v2/transfers/resume-all`.
  - New CLI commands: `betterfdm config`, `betterfdm rules`, `betterfdm schedule`, `betterfdm stats`, `betterfdm doctor`, `betterfdm pause-all`, `betterfdm resume-all`, `betterfdm priority`, and `betterfdm native-host`.

## [1.1.0] — FastCDC Delta-Sync, Metalink v4, Batch Queue & Crash Auto-Recovery

### Added
- **FastCDC Content-Defined Chunking & HTTP Range Delta-Sync (`crates/core/src/delta/`)**:
  - Normalized Gear-hash FastCDC chunker in 100% safe Rust (`unsafe_code = "deny"`) with bounded streaming RAM (`2 * max_size`) and versioned `.bfdm-delta.json` BLAKE3 manifests.
  - Zero-merge HTTP Range delta-sync engine: verifies & reuses matching chunks locally from a seed file, coalesces missing gaps into parallel HTTP Range fetches with RTT pacing and mirror failover, and verifies whole-file BLAKE3 via `FrontierHasher` before atomic `.part` rename.
  - CLI commands: `betterfdm delta index`, `betterfdm delta sync`, plus `--seed` / `--manifest` flags on `betterfdm get` and `betterfdm add`.
- **RFC 5854 Metalink v4 (`.meta4`) Parser & Batch Queue (`crates/core/src/metalink.rs`)**:
  - Strict XXE-blocking, size-bounded XML parser extracting prioritized HTTP(S) mirrors, BLAKE3/SHA-256 checksums, and sanitized filenames (`betterfdm metalink`, `betterfdm batch`).
- **Daemon Crash Auto-Recovery & Priority Queue**:
  - Idempotent SQLite WAL schema migrations adding `priority`, `delta_saved_bytes`, `routing_rules`, `bandwidth_schedules`, and `transfer_events`.
  - Startup recovery transitioning stale interrupted transfers cleanly to `Paused` (with optional `betterfdmd --auto-resume`).

## [1.0.0] — Core Transfer Engine & Headless Daemon
- HTTP/1.1–2 adaptive work-stealing scheduler (`rustls` native roots, zero OpenSSL).
- Anti-bufferbloat passive/active RTT pacer (`FullThrottle`, `Balanced`, `Realtime`).
- Zero-merge positional `.part` I/O with bounded `BufferPool` and streaming BLAKE3 / SHA-256 `FrontierHasher`.
- Crash-safe SQLite WAL state + `NeedsAuthRefresh` pause-on-`401`/`403`/`410`.
- In-memory streaming `.tar.zst`/`.tar.gz` extraction and Remote ZIP Range extraction.
