# BetterFDM v2 Architecture

## Overview

BetterFDM is a layered, pure-Rust transfer engine (`unsafe_code = "deny"`, zero OpenSSL) split across four workspace crates plus a Manifest V3 browser companion extension:

```
┌──────────────────────────────────────────────────────────────────────┐
│  Clients:  betterfdm CLI  │  Embedded WebUI  │  Chromium MV3 Ext    │
│                           │  (Strict CSP)    │  (Native Messaging)  │
└──────────────┬────────────┴────────┬─────────┴──────────┬───────────┘
               │ HTTP/WS + 256-bit Bearer Token (IPC v2)  │
┌──────────────▼──────────────────────────────────────────▼───────────┐
│  betterfdmd (crates/daemon)                                          │
│  • Axum HTTP/WS API (/v1/* compat + /v2/*) & Static Embedded WebUI  │
│  • QueueManager (Priority, Concurrency, Crash Recovery, Bulk Ctrl)  │
│  • Time-of-Day Bandwidth Scheduler + GlobalRateLimiter              │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
┌──────────────────────────────▼──────────────────────────────────────┐
│  betterfdm-core (crates/core)                                        │
│  • TransferEngine  • RangeScheduler (Work-Stealing + AIMD)          │
│  • HttpClient (rustls, fail-closed cross-origin header strip)       │
│  • TokenBucketPacer + GlobalRateLimiter (Passive/Active RTT)        │
│  • FastCDC Delta-Sync Engine (Gear hash + BLAKE3 + HTTP Range)      │
│  • Metalink v4 Parser (XXE-safe) & Smart Routing Rules Engine       │
│  • Streaming Tar (.zst/.gz) & Remote ZIP Central Directory Range    │
│  • ZeroWasteFile (.part prealloc + positional write + FrontierHash) │
│  • StateStore (Crash-safe SQLite WAL + Audit Events)                │
└─────────────────────────────────────────────────────────────────────┘
```

## Version 1.1 Subsystems

### 1. FastCDC Delta-Sync (`crates/core/src/delta/`)
- **Chunking (`fastcdc.rs`)**: Normalized Gear-hash FastCDC using a compile-time SplitMix64 256-entry table. Streams any `Read` source in a rolling buffer of `2 * max_size` bytes (bounded RAM regardless of artifact size).
- **Manifest (`manifest.rs`)**: Versioned `.bfdm-delta.json` recording `filename`, `total_bytes`, `whole_file_blake3`, `FastCdcConfig`, and contiguous `(offset, len, blake3)` chunk entries. Validated strictly against filename safety, offset continuity, and chunk count caps.
- **Sync Pipeline (`sync.rs`)**:
  1. Indexes the local seed file using the manifest's FastCDC parameters.
  2. Verifies each matching chunk's BLAKE3 digest on read before writing into `.part` via `DiskWriter` + `BufferPool`.
  3. Coalesces missing chunks within `merge_gap_bytes` (default 16 KiB) into contiguous HTTP `Range` spans fetched concurrently via `HttpClient` + `MirrorPool` + `TokenBucketPacer`.
  4. Runs streaming whole-file BLAKE3 verification (`FrontierHasher`) and atomically renames `.part` -> final path.

### 2. Metalink v4 & Batch (`crates/core/src/metalink.rs`)
- Pure-Rust, bounded-size (4 MiB max), XXE-rejecting parser for RFC 5854 `.meta4` XML.
- Sanitizes every `<file name="...">` via `sanitize_filename`, filters to `http`/`https` mirrors only, sorts by `<url priority>`, and attaches BLAKE3/SHA-256 `ExpectedHash`.

### 3. Crash Recovery & Priority Queue
- On daemon startup, `StateStore::recover_interrupted_transfers` transitions any stale `queued`/`probing`/`running`/`verifying` jobs into `paused` while preserving `.part` files and completed ranges in SQLite WAL.

## Version 2.0 Subsystems

### 1. Embedded WebUI & IPC v2 (`crates/daemon/src/webui.rs`, `server.rs`, `crates/proto`)
- Compiled directly into `betterfdmd` via `include_str!` (zero Node.js build pipeline, zero external CDNs).
- Hardened HTTP headers: strict CSP without `'unsafe-inline'`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`.
- All `/v1/*` and `/v2/*` routes remain protected by 256-bit constant-time Bearer token verification.

### 2. Smart Routing Rules & Time-of-Day Schedules (`crates/core/src/rules.rs`)
- **Routing Rules**: Case-insensitive `*`/`?` glob rules persisted in SQLite (`routing_rules`), automatically assigning verified safe subfolders (blocked against traversal via `resolve_safe_output_path`), congestion profile, per-transfer cap, priority, and extraction mode.
- **Bandwidth Schedules**: UTC time-of-day windows (including overnight wrap) persisted in `bandwidth_schedules` and evaluated periodically by `QueueManager`, dynamically updating the shared `GlobalRateLimiter` and default `CongestionProfile`.

### 3. Browser Companion & Native Messaging (`crates/cli/src/native_host.rs`, `extensions/chromium/`)
- `betterfdm native-host` implements Chrome/Edge/Firefox 4-byte LE length-prefixed JSON framing over stdio (1 MiB cap) for download handoff and one-click `NeedsAuthRefresh` updates.

## Non-Negotiable Security Invariants
1. `unsafe_code = "deny"` workspace-wide.
2. Strict filename, Windows reserved-name (`CON`, `NUL`, `COM1`..), and Zip-Slip/Tar-Slip/rule-subfolder path-traversal rejection.
3. Fail-closed stripping of `Authorization`, `Cookie`, and `Proxy-Authorization` across origin boundaries on HTTP redirects.
4. Bounded RAM (`BufferPool`, streaming FastCDC, bounded manifest/metalink/central-directory caps) and zero-merge `.part` disk I/O.
5. Crash-safe SQLite WAL state and non-destructive `NeedsAuthRefresh` pause on `401`/`403`/`410`.
