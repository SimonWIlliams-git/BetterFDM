# BetterFDM v2.1

A next-generation, open-source **native desktop & CLI transfer engine** written in **100% safe Rust** (`GPL-3.0-or-later`, `unsafe_code = "deny"`, zero OpenSSL, zero Electron) — engineered from the ground up for gigabit networks, NVMe SSDs, ephemeral cloud links, and zero-lag downloads.

## Highlights
- **Native Desktop App (`BetterFDM`):** Double-click and go — zero terminal, zero tokens, instant startup, native folder picker, 1-click Speed Modes (**Max Speed**, **Balanced**, **Gaming & Calls**), live ETA & sparkline, drag-and-drop Metalink/URL lists, and guided expired-link recovery.

## Core Architectural Pillars

1. **HTTP/1.1–2 (+ HTTP/3 `Alt-Svc` Detection) & Dynamic Work-Stealing:** Adaptive AIMD concurrency controller with `rustls` (native platform trust store) and tail-latency-eliminating range splitting.
2. **RTT-Aware Anti-Bufferbloat & Global Pacing:** Dual passive/active RTT monitoring (`FullThrottle`, `Balanced`, `Realtime`), daemon-wide shared `GlobalRateLimiter`, and UTC time-of-day bandwidth schedules.
3. **Zero-Waste Disk Pipeline:** OS `.part` preallocation, bounded `BufferPool`, positional offset writes (zero final merge step), atomic rename, and streaming BLAKE3 / SHA-256 `FrontierHasher` verification.
4. **Modern Web Resilience:** Crash-safe SQLite WAL state with startup auto-recovery, `NeedsAuthRefresh` pause-on-`401`/`403`/`410`, multi-mirror racing, and fail-closed cross-origin credential stripping.
5. **Streaming Extraction & FastCDC Delta-Sync (v1.1):** In-memory streaming `.tar.zst`/`.tar.gz` extraction, Remote ZIP Central Directory HTTP Range extraction, FastCDC + BLAKE3 delta-sync, and RFC 5854 Metalink v4 / Batch queueing.
6. **Embedded WebUI, Smart Rules & Browser Companion (v2.0):** Zero-CDN embedded dark-mode dashboard served by `betterfdmd`, glob-based auto-routing rules, analytics & audit log, and a Manifest V3 Chromium extension + Native Messaging host.

## Workspace Layout

- `crates/desktop` (`BetterFDM`): Native 100% Rust desktop app (`eframe`/`egui` + native OS dialogs, embedded engine, zero Electron/WebView).
- `crates/core` (`betterfdm-core`): Embeddable transfer engine, FastCDC delta-sync, Metalink v4 parser, smart routing rules, RTT/global pacer, zero-merge storage, and SQLite WAL store.
- `crates/proto` (`betterfdm-proto`): Shared IPC v2 types and API contracts for daemon, CLI, WebUI, and browser clients.
- `crates/daemon` (`betterfdmd`): Headless transfer service, queue manager, embedded WebUI, and authenticated HTTP/WS IPC v2 server.
- `crates/cli` (`betterfdm`): Standalone engine, daemon client, delta-sync indexer/syncer, diagnostics (`doctor`), and browser Native Messaging host.
- `extensions/chromium`: Manifest V3 browser companion extension.
- `docs/ARCHITECTURE.md` & `CHANGELOG.md`: Design overview and release history.

## Install

### Windows (PowerShell — Native Desktop App + Start Menu Shortcut + SHA-256 Verification)
```powershell
irm https://raw.githubusercontent.com/SimonWIlliams-git/BetterFDM/main/scripts/install.ps1 | iex
```
After installing, press the **Windows key** and launch **BetterFDM**!

### Linux & macOS (Prebuilt Binary + SHA-256 Verification)
```sh
curl -fsSL https://raw.githubusercontent.com/SimonWIlliams-git/BetterFDM/main/scripts/install.sh | sh
```

### Direct Downloads & Source Build
- **Prebuilt Archives (`Windows x86_64`, `Linux x86_64`, `macOS arm64/x86_64`) + `SHA256SUMS.txt`:** [GitHub Releases](https://github.com/SimonWIlliams-git/BetterFDM/releases)
- **From source with Cargo (Rust 1.85+):**
  ```sh
  cargo install --git https://github.com/SimonWIlliams-git/BetterFDM betterfdm-cli betterfdm-daemon
  ```

## Quickstart

### Standalone Mode (No Daemon Required)
```sh
# Work-stealing download with Realtime anti-bufferbloat & streaming BLAKE3 check
betterfdm get https://example.com/archive.tar.zst --profile realtime --blake3 <HEX>

# Streaming in-memory archive extraction (never saves compressed archive to disk)
betterfdm get https://example.com/bundle.tar.gz --extract-stream -d ./extracted

# Remote ZIP inspection (<= 64 KiB fetched) & selective HTTP Range extraction
betterfdm zip list https://example.com/release.zip
betterfdm zip extract https://example.com/release.zip --match config/ -d ./out

# FastCDC Delta-Sync (v1.1): index an artifact and sync updates fetching only changed chunks
betterfdm delta index release-v2.iso -o release-v2.iso.bfdm-delta.json
betterfdm delta sync https://example.com/release-v2.iso \
  --seed release-v1.iso \
  --manifest https://example.com/release-v2.iso.bfdm-delta.json

# Metalink v4 & Batch downloads
betterfdm metalink https://example.com/ubuntu.meta4 -d ./downloads
betterfdm batch urls.txt -d ./downloads

# Local work-stealing benchmark
betterfdm bench --size-mb 32
```

### Daemon + Embedded WebUI + CLI v2
```sh
# Start daemon with embedded WebUI on http://127.0.0.1:47219/
betterfdmd --profile balanced --global-max-rate 50M --auto-resume --print-token

# Queue transfers, control priority & inspect live status
betterfdm add https://example.com/ubuntu.iso -d ./downloads --priority 10
betterfdm status
betterfdm watch
betterfdm pause-all
betterfdm resume-all
betterfdm refresh <ID> --url "https://example.com/fresh-signed-url"

# Live daemon configuration, Smart Routing Rules & Bandwidth Schedules (v2.0)
betterfdm config set --profile realtime --global-max-rate 25M --max-concurrent 6
betterfdm rules add "Linux ISOs" --filename "*.iso" --subfolder "ISOs" --priority 20
betterfdm schedule add "Overnight Boost" --start 23:00 --end 07:00 --profile full-throttle
betterfdm stats
betterfdm doctor
```

### Browser Extension (Chromium / Edge / Brave)
1. Load `extensions/chromium` as an unpacked Manifest V3 extension.
2. Register `extensions/chromium/com.betterfdm.host.json.example` pointing to `betterfdm` (which runs `betterfdm native-host`), or paste your daemon Bearer token in the popup for authenticated localhost fallback.

## Build & Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## License

Licensed under the [GNU General Public License v3.0](LICENSE) (`GPL-3.0-or-later`).
