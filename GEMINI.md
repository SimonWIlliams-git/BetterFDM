# BetterFDM — Project Instructions

## Architecture Map
- `crates/core`: Embeddable engine (HTTP/1.1–3, dynamic work-stealing, RTT pacer, zero-merge I/O, streaming hash/extract, SQLite WAL).
- `crates/proto`: Shared IPC types and API contracts for daemon, CLI, and future Tauri/WebUI clients.
- `crates/daemon`: Headless transfer service (`betterfdmd`), queue manager, UDS/Named Pipe IPC.
- `crates/cli`: Standalone and daemon-client CLI (`betterfdm`).
- `tests/`: Integration tests with mock HTTP servers.

## Commands (Windows MSVC `x86_64-pc-windows-msvc`, `rustls`, zero OpenSSL)
- If `link.exe` is not on `PATH`, run inside `"C:\Program Files (x86)\Microsoft Visual Studio\2019\BuildTools\VC\Auxiliary\Build\vcvars64.bat"`.
- Format check: `cargo fmt --all -- --check`
- Lint: `cargo clippy --workspace --all-targets -- -D warnings`
- Test: `cargo test --workspace`

## Non-Negotiable Invariants
1. `unsafe_code = "deny"` workspace-wide (only isolated OS FFI wrappers with `// SAFETY:` comments if ever needed).
2. Strict path-traversal, Windows reserved-name (`CON`, `NUL`, `COM1`..), and Zip-Slip/Tar-Slip sanitization on all remote filenames/entries.
3. Strip `Authorization`, `Cookie`, and `Proxy-Authorization` headers on cross-origin redirects (fail-closed).
4. Bounded memory via `BufferPool` and zero final-merge disk writes (`.part` preallocation + positional offset writes + atomic rename).
5. Crash-safe SQLite WAL state and `NeedsAuthRefresh` pause on HTTP `401`/`403`/`410` instead of losing progress.
