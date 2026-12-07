use std::path::{Path, PathBuf};

use url::Url;

use crate::error::CoreError;

const MAX_FILENAME_BYTES: usize = 255;

const WINDOWS_RESERVED_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

fn is_windows_reserved_name(segment: &str) -> bool {
    // Windows treats names like "CON.txt", "CON .txt", or "lpt1.tar.gz" as device names.
    let stem = segment
        .split('.')
        .next()
        .unwrap_or(segment)
        .trim_end_matches(' ');
    WINDOWS_RESERVED_NAMES
        .iter()
        .any(|reserved| stem.eq_ignore_ascii_case(reserved))
}

fn validate_segment(segment: &str, raw_context: &str) -> Result<String, CoreError> {
    if segment.is_empty() || segment == "." || segment == ".." {
        return Err(CoreError::UnsafeFilename(raw_context.to_owned()));
    }

    if segment.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7F) {
        return Err(CoreError::UnsafeFilename(raw_context.to_owned()));
    }

    let cleaned: String = segment
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            _ => c,
        })
        .collect();

    // Trim trailing dots/spaces because Windows silently strips them on creation.
    let trimmed = cleaned.trim_end_matches(['.', ' ']);
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return Err(CoreError::UnsafeFilename(raw_context.to_owned()));
    }

    if is_windows_reserved_name(trimmed) {
        return Err(CoreError::UnsafeFilename(raw_context.to_owned()));
    }

    if trimmed.len() > MAX_FILENAME_BYTES {
        return Err(CoreError::UnsafeFilename(raw_context.to_owned()));
    }

    Ok(trimmed.to_owned())
}

/// Sanitizes a remote or `Content-Disposition` filename into a single safe file component.
pub fn sanitize_filename(raw: &str) -> Result<String, CoreError> {
    if raw.is_empty() || raw.contains('\0') {
        return Err(CoreError::UnsafeFilename(raw.to_owned()));
    }
    if raw.bytes().any(|b| b < 0x20 || b == 0x7F) {
        return Err(CoreError::UnsafeFilename(raw.to_owned()));
    }

    let last_segment = raw
        .rsplit(['/', '\\'])
        .find(|part| !part.is_empty())
        .ok_or_else(|| CoreError::UnsafeFilename(raw.to_owned()))?;

    validate_segment(last_segment, raw)
}

/// Resolves an archive or relative entry path under `base_dir`, preventing Zip-Slip / Tar-Slip.
pub fn resolve_safe_output_path(
    base_dir: &Path,
    relative_entry: &str,
) -> Result<PathBuf, CoreError> {
    if relative_entry.is_empty()
        || relative_entry.contains('\0')
        || relative_entry.starts_with(['/', '\\'])
        || relative_entry.bytes().any(|b| b < 0x20 || b == 0x7F)
    {
        return Err(CoreError::PathTraversal(relative_entry.to_owned()));
    }

    let mut out = base_dir.to_path_buf();
    let mut segment_count = 0usize;

    for raw_part in relative_entry.split(['/', '\\']) {
        if raw_part.is_empty() || raw_part == "." {
            continue;
        }
        if raw_part == ".." {
            return Err(CoreError::PathTraversal(relative_entry.to_owned()));
        }
        // Reject Windows drive prefixes like "C:" or embedded colon/illegal chars.
        if raw_part.contains(':')
            || raw_part
                .chars()
                .any(|c| matches!(c, '<' | '>' | '"' | '|' | '?' | '*'))
        {
            return Err(CoreError::PathTraversal(relative_entry.to_owned()));
        }
        let trimmed = raw_part.trim_end_matches(['.', ' ']);
        if trimmed.is_empty()
            || trimmed == "."
            || trimmed == ".."
            || is_windows_reserved_name(trimmed)
            || trimmed.len() > MAX_FILENAME_BYTES
        {
            return Err(CoreError::PathTraversal(relative_entry.to_owned()));
        }
        out.push(trimmed);
        segment_count += 1;
    }

    if segment_count == 0 {
        return Err(CoreError::PathTraversal(relative_entry.to_owned()));
    }

    Ok(out)
}

fn parse_http_origin(raw: &str) -> Option<url::Origin> {
    let parsed = Url::parse(raw).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") || !parsed.has_host() {
        return None;
    }
    let origin = parsed.origin();
    if origin.is_tuple() {
        Some(origin)
    } else {
        None
    }
}

/// Returns `true` when `Authorization`, `Cookie`, and `Proxy-Authorization` headers
/// MUST be stripped when transitioning from `from_url` to `to_url` (redirect, mirror, or Metalink).
///
/// Uses `url::Url` (the exact WHATWG parser used by `reqwest`) to prevent parser differentials,
/// and fails closed (`true`) if either URL cannot be parsed cleanly as HTTP(S).
#[must_use]
pub fn should_strip_sensitive_headers(from_url: &str, to_url: &str) -> bool {
    match (parse_http_origin(from_url), parse_http_origin(to_url)) {
        (Some(from), Some(to)) => from != to,
        _ => true,
    }
}

/// Returns `true` if `header_name` is a credential-bearing HTTP header that must not cross origins.
#[must_use]
pub fn is_sensitive_header_name(header_name: &str) -> bool {
    let trimmed = header_name.trim();
    trimmed.eq_ignore_ascii_case("authorization")
        || trimmed.eq_ignore_ascii_case("cookie")
        || trimmed.eq_ignore_ascii_case("proxy-authorization")
}

/// Returns a copy of `headers` with sensitive credential headers stripped whenever `target_url`
/// does not share the exact HTTP(S) origin of `source_url` (fail-closed).
#[must_use]
pub fn filter_headers_for_target(
    source_url: &str,
    target_url: &str,
    headers: &[(String, String)],
) -> Vec<(String, String)> {
    if !should_strip_sensitive_headers(source_url, target_url) {
        return headers.to_vec();
    }
    headers
        .iter()
        .filter(|(name, _)| !is_sensitive_header_name(name))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_filename_rejects_dangerous_inputs() {
        assert_eq!(
            sanitize_filename("https://example.com/path/ubuntu-24.04.iso").unwrap(),
            "ubuntu-24.04.iso"
        );
        assert_eq!(
            sanitize_filename(r"C:\fakepath\archive.tar.zst").unwrap(),
            "archive.tar.zst"
        );
        assert_eq!(
            sanitize_filename("report:v1?.pdf.. ").unwrap(),
            "report_v1_.pdf"
        );

        assert!(sanitize_filename("").is_err());
        assert!(sanitize_filename(".").is_err());
        assert!(sanitize_filename("..").is_err());
        assert!(sanitize_filename("foo\0bar").is_err());
        assert!(sanitize_filename("CON").is_err());
        assert!(sanitize_filename("CON.txt").is_err());
        assert!(sanitize_filename("CON .txt").is_err());
        assert!(sanitize_filename("lpt1.tar.gz").is_err());
        assert!(sanitize_filename("nul").is_err());
        assert!(sanitize_filename("...").is_err());
    }

    #[test]
    fn resolve_safe_output_path_blocks_zip_slip() {
        let base = Path::new("downloads");
        let ok = resolve_safe_output_path(base, "sub/dir/file.bin").unwrap();
        assert_eq!(
            ok,
            Path::new("downloads")
                .join("sub")
                .join("dir")
                .join("file.bin")
        );

        assert!(resolve_safe_output_path(base, "../../etc/passwd").is_err());
        assert!(resolve_safe_output_path(base, r"a\..\b").is_err());
        assert!(resolve_safe_output_path(base, "/abs/path").is_err());
        assert!(resolve_safe_output_path(base, r"\abs\path").is_err());
        assert!(resolve_safe_output_path(base, r"C:\Windows\System32\x.dll").is_err());
        assert!(resolve_safe_output_path(base, "dir/CON.txt").is_err());
        assert!(resolve_safe_output_path(base, "dir/CON .txt").is_err());
        assert!(resolve_safe_output_path(base, "").is_err());
    }

    #[test]
    fn redirect_header_stripping_is_strict_and_fail_closed() {
        // Same origin with explicit vs implicit default port
        assert!(!should_strip_sensitive_headers(
            "https://cdn.example.com/a",
            "HTTPS://CDN.EXAMPLE.COM:443/b?x=1"
        ));
        // IPv6 same origin
        assert!(!should_strip_sensitive_headers(
            "http://[::1]:8080/a",
            "http://[::1]:8080/b"
        ));
        // Cross-host, scheme downgrade, or port change
        assert!(should_strip_sensitive_headers(
            "https://example.com/a",
            "https://other.example.com/a"
        ));
        assert!(should_strip_sensitive_headers(
            "https://example.com/a",
            "http://example.com/a"
        ));
        assert!(should_strip_sensitive_headers(
            "https://example.com:8443/a",
            "https://example.com/a"
        ));
        // Backslash authority parser-differential must fail-closed / strip!
        assert!(should_strip_sensitive_headers(
            r"https://good.example.com\@evil.example.com/a",
            "https://evil.example.com/b"
        ));
        // Cross-origin helper strips only sensitive headers
        let headers = vec![
            ("Authorization".to_owned(), "Bearer secret".to_owned()),
            ("Cookie".to_owned(), "sid=1".to_owned()),
            ("Proxy-Authorization".to_owned(), "Basic abc".to_owned()),
            ("X-Trace".to_owned(), "ok".to_owned()),
        ];
        let filtered = filter_headers_for_target(
            "https://api.example.com/a",
            "https://cdn.other.example/b",
            &headers,
        );
        assert_eq!(filtered, vec![("X-Trace".to_owned(), "ok".to_owned())]);
        // Fail-closed on invalid or unsupported scheme
        assert!(should_strip_sensitive_headers(
            "not-a-url",
            "https://example.com/a"
        ));
        assert!(should_strip_sensitive_headers(
            "ftp://example.com/a",
            "ftp://example.com/b"
        ));
    }
}
