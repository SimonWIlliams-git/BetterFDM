use std::pin::Pin;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use http::header::{
    ACCEPT_RANGES, ALT_SVC, AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
    COOKIE, ETAG, LAST_MODIFIED, LOCATION, PROXY_AUTHORIZATION, RANGE, RETRY_AFTER,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use url::Url;

use crate::error::CoreError;
use crate::security::{sanitize_filename, should_strip_sensitive_headers};
use crate::types::{ByteRange, MirrorSpec};

/// Streaming byte chunk stream returned by HTTP range requests.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, CoreError>> + Send>>;

/// Metadata obtained by probing a remote HTTP resource (`HEAD` or `Range: bytes=0-0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteMetadata {
    pub final_url: String,
    pub content_length: Option<u64>,
    pub accepts_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub suggested_filename: Option<String>,
    pub supports_http3: bool,
}

/// Configuration for initial remote endpoint probing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeConfig {
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub max_redirects: u8,
    pub allow_http3: bool,
}

impl Default for ProbeConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(30),
            max_redirects: 10,
            allow_http3: true,
        }
    }
}

fn percent_decode_utf8(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        if b == b'%'
            && let (Some(&b1), Some(&b2)) = (bytes.get(i + 1), bytes.get(i + 2))
        {
            let hi = char::from(b1).to_digit(16)?;
            let lo = char::from(b2).to_digit(16)?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(b);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Extracts and sanitizes a filename from a `Content-Disposition` header value.
#[must_use]
pub fn parse_content_disposition_filename(value: &str) -> Option<String> {
    let mut plain_candidate: Option<String> = None;

    for raw_part in value.split(';') {
        let part = raw_part.trim();
        let Some((key, val)) = part.split_once('=') else {
            continue;
        };
        let key_lower = key.trim().to_ascii_lowercase();
        let val_trimmed = val.trim();

        if key_lower == "filename*" {
            let unquoted = val_trimmed.trim_matches('"');
            let encoded = unquoted.split_once("''").map_or(unquoted, |(_, rest)| rest);
            if let Some(decoded) = percent_decode_utf8(encoded)
                && let Ok(safe) = sanitize_filename(&decoded)
            {
                return Some(safe);
            }
        } else if key_lower == "filename" && plain_candidate.is_none() {
            let unquoted = val_trimmed.trim_matches('"');
            if let Ok(safe) = sanitize_filename(unquoted) {
                plain_candidate = Some(safe);
            }
        }
    }

    plain_candidate
}

/// Detects HTTP/3 (`h3=` or `h3-...=`) advertisement in an `Alt-Svc` header.
#[must_use]
pub fn parse_alt_svc_http3(value: &str) -> bool {
    value.split(',').any(|entry| {
        let proto = entry.trim().split('=').next().unwrap_or("").trim();
        proto.eq_ignore_ascii_case("h3")
            || (proto.len() > 3 && proto[..3].eq_ignore_ascii_case("h3-"))
    })
}

/// Parses total entity length from a `Content-Range` header (e.g. `bytes 0-0/12345`).
#[must_use]
pub fn parse_content_range_total(value: &str) -> Option<u64> {
    let (_, total_part) = value.trim().split_once('/')?;
    let total_str = total_part.trim();
    if total_str == "*" {
        return None;
    }
    total_str.parse::<u64>().ok()
}

/// Parses the inclusive start offset from a `Content-Range` header (e.g. `bytes 1024-2047/4096`).
#[must_use]
pub fn parse_content_range_start(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    let prefix = trimmed.get(..6)?;
    if !prefix.eq_ignore_ascii_case("bytes ") {
        return None;
    }
    let rest = trimmed.get(6..)?;
    let (range_part, _) = rest.split_once('/')?;
    let (start_str, _) = range_part.trim().split_once('-')?;
    start_str.trim().parse::<u64>().ok()
}

fn validate_http_scheme(url: &Url) -> Result<(), CoreError> {
    match url.scheme() {
        "http" | "https" => Ok(()),
        other => Err(CoreError::InvalidUrl(format!(
            "unsupported URL scheme {other:?}; only http and https are allowed"
        ))),
    }
}

/// Parses integer seconds from a `Retry-After` header into milliseconds.
#[must_use]
pub fn parse_retry_after_ms(value: &str) -> Option<u64> {
    value
        .trim()
        .parse::<u64>()
        .ok()
        .map(|secs| secs.saturating_mul(1000))
}

fn build_header_map(headers: &[(String, String)]) -> Result<HeaderMap, CoreError> {
    let mut map = HeaderMap::new();
    for (k, v) in headers {
        let name = HeaderName::from_bytes(k.trim().as_bytes())
            .map_err(|e| CoreError::Http(format!("invalid header name {k:?}: {e}")))?;
        let val = HeaderValue::from_str(v)
            .map_err(|e| CoreError::Http(format!("invalid header value for {k:?}: {e}")))?;
        map.append(name, val);
    }
    Ok(map)
}

fn strip_sensitive_headers(headers: &mut HeaderMap) {
    headers.remove(AUTHORIZATION);
    headers.remove(COOKIE);
    headers.remove(PROXY_AUTHORIZATION);
}

fn check_response_status(
    status: StatusCode,
    final_url: &str,
    headers: &HeaderMap,
) -> Result<(), CoreError> {
    match status.as_u16() {
        401 | 403 | 410 => Err(CoreError::AuthRequired {
            status: status.as_u16(),
            url: final_url.to_owned(),
        }),
        429 | 503 => {
            let retry_after_ms = headers
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_retry_after_ms);
            Err(CoreError::RateLimited { retry_after_ms })
        }
        _ if !status.is_success() => {
            Err(CoreError::Http(format!("HTTP {status} from {final_url}")))
        }
        _ => Ok(()),
    }
}

/// HTTP/1.1–2 client with fail-closed cross-origin redirect credential stripping.
#[derive(Clone)]
pub struct HttpClient {
    client: reqwest::Client,
    probe_cfg: ProbeConfig,
}

impl HttpClient {
    /// Creates an `HttpClient` backed by `rustls` native root certificates and no automatic redirects.
    pub fn new(probe_cfg: ProbeConfig) -> Result<Self, CoreError> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(probe_cfg.connect_timeout)
            .user_agent(concat!("BetterFDM/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| CoreError::Http(format!("failed to build HTTP client: {e}")))?;

        Ok(Self { client, probe_cfg })
    }

    async fn send_with_safe_redirects(
        &self,
        method: Method,
        url: &str,
        headers: &[(String, String)],
        range: Option<ByteRange>,
    ) -> Result<(String, reqwest::Response), CoreError> {
        let initial_parsed = Url::parse(url).map_err(|_| CoreError::InvalidUrl(url.to_owned()))?;
        validate_http_scheme(&initial_parsed)?;
        let mut current_url = initial_parsed.to_string();
        let mut current_headers = build_header_map(headers)?;

        if let Some(r) = range
            && !r.is_empty()
        {
            let range_val = format!("bytes={}-{}", r.start(), r.end() - 1);
            let hv = HeaderValue::from_str(&range_val)
                .map_err(|e| CoreError::Http(format!("invalid range header: {e}")))?;
            current_headers.insert(RANGE, hv);
        }

        for _hop in 0..=self.probe_cfg.max_redirects {
            let req = self
                .client
                .request(method.clone(), &current_url)
                .headers(current_headers.clone());

            let resp = tokio::time::timeout(self.probe_cfg.request_timeout, req.send())
                .await
                .map_err(|_| {
                    CoreError::Http(format!(
                        "request timed out waiting for headers from {current_url}"
                    ))
                })?
                .map_err(|e| CoreError::Http(format!("{e:?}")))?;

            let status = resp.status();
            if matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                let location = resp
                    .headers()
                    .get(LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| {
                        CoreError::Http(format!("redirect {status} missing valid Location header"))
                    })?;

                let base = Url::parse(&current_url)
                    .map_err(|_| CoreError::InvalidUrl(current_url.clone()))?;
                let next_parsed = base
                    .join(location)
                    .map_err(|_| CoreError::InvalidUrl(location.to_owned()))?;
                validate_http_scheme(&next_parsed)?;
                let next_url = next_parsed.to_string();

                if should_strip_sensitive_headers(&current_url, &next_url) {
                    strip_sensitive_headers(&mut current_headers);
                }
                current_url = next_url;
                continue;
            }

            return Ok((current_url, resp));
        }

        Err(CoreError::RedirectLimitExceeded(
            self.probe_cfg.max_redirects,
        ))
    }

    /// Probes remote metadata using `HEAD` with automatic `GET Range: bytes=0-0` fallback.
    pub async fn probe(
        &self,
        url: &str,
        headers: &[(String, String)],
    ) -> Result<RemoteMetadata, CoreError> {
        let (head_url, head_resp) = self
            .send_with_safe_redirects(Method::HEAD, url, headers, None)
            .await?;
        let head_status = head_resp.status();

        if head_status.is_success() {
            let meta = metadata_from_headers(&head_url, head_resp.headers(), false);
            if meta.content_length.is_some() && meta.accepts_ranges {
                return Ok(meta);
            }
            // Fall through to Range=0-0 probe to verify range support / exact length if missing.
        } else if !matches!(
            head_status,
            StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
        ) {
            check_response_status(head_status, &head_url, head_resp.headers())?;
        }

        let probe_range = ByteRange::new(0, 1)?;
        let (get_url, get_resp) = self
            .send_with_safe_redirects(Method::GET, url, headers, Some(probe_range))
            .await?;
        let get_status = get_resp.status();

        if get_status == StatusCode::RANGE_NOT_SATISFIABLE {
            let total = get_resp
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_content_range_total);
            if total == Some(0) {
                return Ok(RemoteMetadata {
                    final_url: get_url,
                    content_length: Some(0),
                    accepts_ranges: true,
                    etag: header_string(get_resp.headers(), ETAG),
                    last_modified: header_string(get_resp.headers(), LAST_MODIFIED),
                    suggested_filename: header_string(get_resp.headers(), CONTENT_DISPOSITION)
                        .and_then(|v| parse_content_disposition_filename(&v)),
                    supports_http3: has_http3_alt_svc(get_resp.headers()),
                });
            }
        }

        check_response_status(get_status, &get_url, get_resp.headers())?;
        let is_partial = get_status == StatusCode::PARTIAL_CONTENT;
        Ok(metadata_from_headers(
            &get_url,
            get_resp.headers(),
            is_partial,
        ))
    }

    /// Opens a streaming `GET` response, enforcing `206 Partial Content` when `range` is `Some`.
    pub async fn open_range_stream(
        &self,
        url: &str,
        headers: &[(String, String)],
        range: Option<ByteRange>,
    ) -> Result<ByteStream, CoreError> {
        let (final_url, resp) = self
            .send_with_safe_redirects(Method::GET, url, headers, range)
            .await?;
        let status = resp.status();
        check_response_status(status, &final_url, resp.headers())?;

        if let Some(req_range) = range {
            if status != StatusCode::PARTIAL_CONTENT {
                return Err(CoreError::Http(format!(
                    "server ignored Range header and responded with {status} for {final_url}"
                )));
            }
            if let Some(cr_val) = resp
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                && let Some(actual_start) = parse_content_range_start(cr_val)
                && actual_start != req_range.start()
            {
                return Err(CoreError::Http(format!(
                    "server returned mismatched Content-Range start {actual_start} (requested {}) for {final_url}",
                    req_range.start()
                )));
            }
        }

        let stream = resp
            .bytes_stream()
            .map_err(|err| CoreError::Http(err.to_string()));
        Ok(Box::pin(stream))
    }

    /// Fetches a small byte sample at `[offset, offset + len)` for resume/auth-refresh validation.
    pub async fn fetch_sample(
        &self,
        url: &str,
        headers: &[(String, String)],
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, CoreError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len as u64)
            .ok_or(CoreError::InvalidRange {
                start: offset,
                end: u64::MAX,
            })?;
        let range = ByteRange::new(offset, end)?;
        let mut stream = self.open_range_stream(url, headers, Some(range)).await?;
        let mut out = Vec::with_capacity(len);

        use futures_util::StreamExt;
        while let Some(chunk) = stream.next().await {
            let bytes = chunk?;
            let remaining = len.saturating_sub(out.len());
            if remaining == 0 {
                break;
            }
            let take = bytes.len().min(remaining);
            if let Some(chunk_slice) = bytes.get(..take) {
                out.extend_from_slice(chunk_slice);
            }
            if out.len() >= len {
                break;
            }
        }

        if out.len() < len {
            return Err(CoreError::ResumeValidationFailed(format!(
                "remote sample truncated: expected {len} bytes, got {}",
                out.len()
            )));
        }

        Ok(out)
    }
}

fn header_string(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn has_http3_alt_svc(headers: &HeaderMap) -> bool {
    headers
        .get_all(ALT_SVC)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(parse_alt_svc_http3)
}

fn metadata_from_headers(
    final_url: &str,
    headers: &HeaderMap,
    is_partial_response: bool,
) -> RemoteMetadata {
    let accepts_ranges = is_partial_response
        || headers
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("bytes"));

    let content_length = if is_partial_response {
        headers
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range_total)
    } else {
        headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
    };

    let suggested_filename = header_string(headers, CONTENT_DISPOSITION)
        .and_then(|v| parse_content_disposition_filename(&v));

    RemoteMetadata {
        final_url: final_url.to_owned(),
        content_length,
        accepts_ranges,
        etag: header_string(headers, ETAG),
        last_modified: header_string(headers, LAST_MODIFIED),
        suggested_filename,
        supports_http3: has_http3_alt_svc(headers),
    }
}

#[derive(Debug, Clone)]
struct MirrorEntry {
    spec: MirrorSpec,
    ewma_bps: f64,
    failures: u32,
    backoff_until: Option<Instant>,
    auth_expired: bool,
}

/// Multi-mirror pool tracking throughput, transient backoff, and auth-expiry state.
#[derive(Debug, Clone)]
pub struct MirrorPool {
    entries: Vec<MirrorEntry>,
}

impl MirrorPool {
    /// Builds a `MirrorPool` with `primary_url` at priority `0` plus deduplicated mirrors.
    #[must_use]
    pub fn new(primary_url: &str, mirrors: &[MirrorSpec]) -> Self {
        let mut entries = vec![MirrorEntry {
            spec: MirrorSpec {
                url: primary_url.to_owned(),
                priority: 0,
            },
            ewma_bps: 0.0,
            failures: 0,
            backoff_until: None,
            auth_expired: false,
        }];

        let mut extra = mirrors.to_vec();
        extra.sort_by_key(|m| m.priority);
        for spec in extra {
            if entries.iter().any(|e| e.spec.url == spec.url) {
                continue;
            }
            entries.push(MirrorEntry {
                spec,
                ewma_bps: 0.0,
                failures: 0,
                backoff_until: None,
                auth_expired: false,
            });
        }

        Self { entries }
    }

    /// Selects the highest-priority, fastest healthy mirror available at `now`.
    #[must_use]
    pub fn select(&self, now: Instant) -> Option<(usize, String)> {
        self.entries
            .iter()
            .enumerate()
            .filter(|(_, e)| !e.auth_expired && e.backoff_until.is_none_or(|until| now >= until))
            .min_by(|(_, a), (_, b)| {
                a.failures
                    .cmp(&b.failures)
                    .then_with(|| a.spec.priority.cmp(&b.spec.priority))
                    .then_with(|| b.ewma_bps.total_cmp(&a.ewma_bps))
            })
            .map(|(idx, e)| (idx, e.spec.url.clone()))
    }

    /// Updates observed EWMA download speed for mirror `idx` and resets failure count.
    pub fn record_speed(&mut self, idx: usize, bps: f64) {
        if let Some(entry) = self.entries.get_mut(idx) {
            entry.failures = 0;
            entry.backoff_until = None;
            entry.ewma_bps = if entry.ewma_bps <= 0.0 {
                bps
            } else {
                0.3 * bps + 0.7 * entry.ewma_bps
            };
        }
    }

    /// Marks a transient error / `429` / `503` on mirror `idx` with exponential backoff.
    pub fn record_transient_failure(
        &mut self,
        idx: usize,
        retry_after_ms: Option<u64>,
        now: Instant,
    ) {
        if let Some(entry) = self.entries.get_mut(idx) {
            entry.failures = entry.failures.saturating_add(1);
            let exp_ms = 500u64.saturating_mul(1u64 << entry.failures.min(5));
            let wait_ms = retry_after_ms.unwrap_or(exp_ms).max(200);
            entry.backoff_until = Some(now + Duration::from_millis(wait_ms));
        }
    }

    /// Marks mirror `idx` as requiring refreshed authentication (`401`/`403`/`410`).
    pub fn mark_auth_expired(&mut self, idx: usize) {
        if let Some(entry) = self.entries.get_mut(idx) {
            entry.auth_expired = true;
        }
    }

    /// Returns `true` when every mirror in the pool has `auth_expired == true`.
    #[must_use]
    pub fn all_auth_expired(&self) -> bool {
        !self.entries.is_empty() && self.entries.iter().all(|e| e.auth_expired)
    }

    /// Replaces the primary URL (e.g. after `NeedsAuthRefresh`) and clears its auth-expired flag.
    pub fn replace_primary(&mut self, new_url: String) {
        if let Some(first) = self.entries.first_mut() {
            first.spec.url = new_url;
            first.auth_expired = false;
            first.failures = 0;
            first.backoff_until = None;
        }
    }

    /// Returns `(primary_url, secondary_mirrors)` for persistence.
    #[must_use]
    pub fn urls(&self) -> (String, Vec<MirrorSpec>) {
        let primary = self
            .entries
            .first()
            .map(|e| e.spec.url.clone())
            .unwrap_or_default();
        let rest = self
            .entries
            .iter()
            .skip(1)
            .map(|e| e.spec.clone())
            .collect();
        (primary, rest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_disposition_and_alt_svc() {
        assert_eq!(
            parse_content_disposition_filename(
                r#"attachment; filename="fallback.iso"; filename*=UTF-8''ubuntu%2024.04.iso"#
            ),
            Some("ubuntu 24.04.iso".to_owned())
        );
        assert_eq!(
            parse_content_disposition_filename(r#"attachment; filename="../../CON.txt""#),
            None
        );
        assert!(parse_alt_svc_http3(r#"h3=":443"; ma=86400, h2=":443""#));
        assert!(parse_alt_svc_http3(r#"h3-29=":443""#));
        assert!(!parse_alt_svc_http3(r#"h2=":443""#));
        assert_eq!(parse_content_range_total("bytes 0-0/987654"), Some(987654));
        assert_eq!(parse_content_range_total("bytes 0-0/*"), None);
        assert_eq!(parse_retry_after_ms(" 5 "), Some(5000));
    }

    #[test]
    fn mirror_pool_failover_and_auth_expiry() {
        let t0 = Instant::now();
        let mut pool = MirrorPool::new(
            "https://primary.example/file",
            &[MirrorSpec {
                url: "https://backup.example/file".to_owned(),
                priority: 1,
            }],
        );
        assert_eq!(
            pool.select(t0),
            Some((0, "https://primary.example/file".to_owned()))
        );
        pool.record_transient_failure(0, Some(1_000), t0);
        assert_eq!(
            pool.select(t0),
            Some((1, "https://backup.example/file".to_owned()))
        );
        pool.mark_auth_expired(0);
        assert!(!pool.all_auth_expired());
        pool.mark_auth_expired(1);
        assert!(pool.all_auth_expired());
        assert_eq!(pool.select(t0 + Duration::from_secs(5)), None);
    }
}
