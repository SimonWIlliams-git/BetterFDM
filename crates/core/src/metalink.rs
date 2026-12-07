//! Safe RFC 5854 Metalink v4 (`.meta4`) XML parser and fetcher (v1.1).

use std::collections::HashSet;

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::CoreError;
use crate::protocol::HttpClient;
use crate::security::sanitize_filename;
use crate::storage::ExpectedHash;
use crate::types::{HashAlgorithm, MirrorSpec};

/// Maximum allowed Metalink document size (4 MiB) to prevent memory exhaustion.
pub const MAX_METALINK_BYTES: usize = 4 * 1024 * 1024;

/// Maximum `<file>` entries accepted from a single Metalink document.
pub const MAX_METALINK_FILES: usize = 10_000;

/// Maximum `<url>` mirrors accepted per `<file>` entry to bound mirror pools and CPU.
pub const MAX_METALINK_URLS_PER_FILE: usize = 64;

/// Parsed Metalink v4 document containing one or more verifiable file targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetalinkDocument {
    pub files: Vec<MetalinkFile>,
}

/// Single `<file>` entry extracted from a Metalink v4 document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetalinkFile {
    pub filename: String,
    pub size: Option<u64>,
    pub primary_url: String,
    pub mirrors: Vec<MirrorSpec>,
    pub expected_hash: Option<(HashAlgorithm, String)>,
}

/// Fetches and parses a remote Metalink v4 XML document via `HttpClient`.
pub async fn fetch_metalink(
    http: &HttpClient,
    url: &str,
    headers: &[(String, String)],
) -> Result<MetalinkDocument, CoreError> {
    let mut stream = http.open_range_stream(url, headers, None).await?;
    let mut buf = Vec::new();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res?;
        if buf.len().saturating_add(chunk.len()) > MAX_METALINK_BYTES {
            return Err(CoreError::Metalink(format!(
                "metalink document exceeds safety limit ({MAX_METALINK_BYTES} bytes)"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    let xml = String::from_utf8(buf)
        .map_err(|e| CoreError::Metalink(format!("metalink is not valid UTF-8: {e}")))?;
    parse_metalink_xml(&xml)
}

/// Parses an RFC 5854 Metalink v4 XML document with strict XXE, size, URL, and filename guards.
pub fn parse_metalink_xml(xml: &str) -> Result<MetalinkDocument, CoreError> {
    if xml.len() > MAX_METALINK_BYTES {
        return Err(CoreError::Metalink(format!(
            "metalink exceeds safety limit ({MAX_METALINK_BYTES} bytes)"
        )));
    }

    if contains_ascii_case_insensitive(xml.as_bytes(), b"<!DOCTYPE")
        || contains_ascii_case_insensitive(xml.as_bytes(), b"<!ENTITY")
    {
        return Err(CoreError::Metalink(
            "DOCTYPE and ENTITY declarations are forbidden in Metalink XML".to_owned(),
        ));
    }

    let mut files = Vec::new();
    let mut cursor = 0usize;

    while let Some((open_attrs, inner, next_pos)) = find_next_element(xml, cursor, "file")? {
        cursor = next_pos;
        if files.len() >= MAX_METALINK_FILES {
            return Err(CoreError::Metalink(format!(
                "metalink document exceeds maximum file entry limit ({MAX_METALINK_FILES})"
            )));
        }

        let raw_name = parse_attribute(&open_attrs, "name").ok_or_else(|| {
            CoreError::Metalink(
                "metalink <file> element missing required 'name' attribute".to_owned(),
            )
        })?;
        let filename = sanitize_filename(&unescape_xml(&raw_name)?)?;

        let size = find_next_element(&inner, 0, "size")?
            .and_then(|(_, txt, _)| txt.trim().parse::<u64>().ok());

        // Collect supported cryptographic hashes (prefer BLAKE3 over SHA-256 if both present).
        // Malformed digests for supported algorithms fail closed rather than silently downgrading.
        let mut blake3_hash: Option<ExpectedHash> = None;
        let mut sha256_hash: Option<ExpectedHash> = None;
        let mut h_pos = 0usize;
        while let Some((attrs, body, next_h)) = find_next_element(&inner, h_pos, "hash")? {
            h_pos = next_h;
            let algo_str = parse_attribute(&attrs, "type")
                .unwrap_or_default()
                .to_ascii_lowercase();
            let digest = unescape_xml(body.trim())?;
            match algo_str.as_str() {
                "blake3" => {
                    let parsed =
                        ExpectedHash::parse(HashAlgorithm::Blake3, &digest).map_err(|e| {
                            CoreError::Metalink(format!(
                                "invalid blake3 <hash> for {filename:?}: {e}"
                            ))
                        })?;
                    blake3_hash = Some(parsed);
                }
                "sha-256" | "sha256" => {
                    let parsed =
                        ExpectedHash::parse(HashAlgorithm::Sha256, &digest).map_err(|e| {
                            CoreError::Metalink(format!(
                                "invalid sha-256 <hash> for {filename:?}: {e}"
                            ))
                        })?;
                    sha256_hash = Some(parsed);
                }
                _ => {}
            }
        }
        let expected_hash = blake3_hash
            .or(sha256_hash)
            .map(|h| (h.algorithm, h.hex_digest));

        // Collect valid HTTP(S) mirror URLs with RFC 5854 priority (1..=999999, default 100) in O(N).
        let mut urls: Vec<(u32, String)> = Vec::new();
        let mut seen_urls: HashSet<String> = HashSet::new();
        let mut u_pos = 0usize;
        while let Some((attrs, body, next_u)) = find_next_element(&inner, u_pos, "url")? {
            u_pos = next_u;
            let raw_url = unescape_xml(body.trim())?;
            let Ok(parsed_url) = Url::parse(&raw_url) else {
                continue;
            };
            if !matches!(parsed_url.scheme(), "http" | "https") || !parsed_url.has_host() {
                continue;
            }
            let priority = parse_attribute(&attrs, "priority")
                .and_then(|p| p.trim().parse::<u32>().ok())
                .unwrap_or(100);
            let normalized = parsed_url.to_string();
            if seen_urls.insert(normalized.clone()) {
                if urls.len() >= MAX_METALINK_URLS_PER_FILE {
                    continue;
                }
                urls.push((priority, normalized));
            }
        }

        urls.sort_by_key(|(prio, _)| *prio);
        let mut url_iter = urls.into_iter();
        let Some((_, primary_url)) = url_iter.next() else {
            return Err(CoreError::Metalink(format!(
                "metalink <file name={filename:?}> contains no valid HTTP/HTTPS <url> entries"
            )));
        };
        let mirrors: Vec<MirrorSpec> = url_iter
            .enumerate()
            .map(|(idx, (prio, url))| MirrorSpec {
                url,
                priority: u8::try_from(prio.min(255))
                    .unwrap_or_else(|_| u8::try_from(idx + 1).unwrap_or(u8::MAX)),
            })
            .collect();

        files.push(MetalinkFile {
            filename,
            size,
            primary_url,
            mirrors,
            expected_hash,
        });
    }

    if files.is_empty() {
        return Err(CoreError::Metalink(
            "metalink document contains no <file> entries".to_owned(),
        ));
    }

    Ok(MetalinkDocument { files })
}

fn contains_ascii_case_insensitive(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || haystack.len() < needle.len() {
        return false;
    }
    haystack
        .windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle))
}

/// Skips over XML comment (`<!--...-->`), CDATA (`<![CDATA[...]]>`), or processing instruction
/// (`<?...?>`) starting at `lt`, returning the byte offset immediately after the construct.
fn skip_xml_special(xml: &str, lt: usize) -> Result<Option<usize>, CoreError> {
    let Some(tail) = xml.get(lt..) else {
        return Ok(None);
    };
    if let Some(after) = tail.strip_prefix("<!--") {
        let Some(end) = after.find("-->") else {
            return Err(CoreError::Metalink("unterminated XML comment".to_owned()));
        };
        return Ok(Some(lt + 4 + end + 3));
    }
    if let Some(after) = tail.strip_prefix("<![CDATA[") {
        let Some(end) = after.find("]]>") else {
            return Err(CoreError::Metalink(
                "unterminated XML CDATA section".to_owned(),
            ));
        };
        return Ok(Some(lt + 9 + end + 3));
    }
    if let Some(after) = tail.strip_prefix("<?") {
        let Some(end) = after.find("?>") else {
            return Err(CoreError::Metalink(
                "unterminated XML processing instruction".to_owned(),
            ));
        };
        return Ok(Some(lt + 2 + end + 2));
    }
    Ok(None)
}

/// Locates the next `<tag ...>inner</tag>` element (case-sensitive XML local name, supporting
/// optional namespace prefix like `ml:file`), properly skipping comments, CDATA, and PIs.
fn find_next_element(
    xml: &str,
    from: usize,
    tag: &str,
) -> Result<Option<(String, String, usize)>, CoreError> {
    let bytes = xml.as_bytes();
    let mut pos = from;

    while pos < bytes.len() {
        let Some(slice) = xml.get(pos..) else {
            return Ok(None);
        };
        let Some(rel_lt) = slice.find('<') else {
            return Ok(None);
        };
        let lt = pos + rel_lt;
        let after_lt = lt + 1;
        let Some(&next_b) = bytes.get(after_lt) else {
            return Ok(None);
        };

        // Properly skip XML comments, CDATA blocks, and processing instructions entirely.
        if let Some(after_special) = skip_xml_special(xml, lt)? {
            pos = after_special;
            continue;
        }

        // Skip closing tags and any other declarations.
        if next_b == b'/' || next_b == b'!' {
            let Some(after_gt) = xml.get(after_lt..).and_then(find_tag_close) else {
                return Err(CoreError::Metalink(
                    "unterminated XML closing/declaration tag".to_owned(),
                ));
            };
            pos = after_lt + after_gt + 1;
            continue;
        }

        // Read qualified tag name.
        let mut name_end = after_lt;
        while let Some(&b) = bytes.get(name_end) {
            if b.is_ascii_whitespace() || b == b'>' || b == b'/' {
                break;
            }
            name_end += 1;
        }
        let Some(full_name) = xml.get(after_lt..name_end) else {
            return Ok(None);
        };
        let local_name = full_name.rsplit_once(':').map_or(full_name, |(_, l)| l);

        let Some(rel_gt) = xml.get(name_end..).and_then(find_tag_close) else {
            return Err(CoreError::Metalink(
                "unterminated XML opening tag".to_owned(),
            ));
        };
        let gt = name_end + rel_gt;
        let self_closing = gt > name_end && bytes.get(gt - 1) == Some(&b'/');

        if local_name != tag {
            pos = gt + 1;
            continue;
        }

        let attrs_end = if self_closing { gt - 1 } else { gt };
        let attrs = xml
            .get(name_end..attrs_end)
            .unwrap_or_default()
            .trim()
            .to_owned();
        if self_closing {
            return Ok(Some((attrs, String::new(), gt + 1)));
        }

        // Scan forward for the matching closing tag while skipping comments, CDATA, PIs,
        // and quoted attribute values inside nested tags.
        let close_needle = format!("</{full_name}");
        let mut search = gt + 1;
        while search < bytes.len() {
            let Some(rem) = xml.get(search..) else {
                break;
            };
            let Some(rel_next_lt) = rem.find('<') else {
                break;
            };
            let next_lt = search + rel_next_lt;
            if let Some(after_special) = skip_xml_special(xml, next_lt)? {
                search = after_special;
                continue;
            }
            if let Some(after_close_name) = xml
                .get(next_lt..)
                .and_then(|s| s.strip_prefix(&close_needle))
            {
                let trimmed_start = after_close_name.trim_start();
                if let Some(after_gt_rel) = trimmed_start.strip_prefix('>') {
                    let consumed = after_close_name.len() - after_gt_rel.len();
                    let close_end = next_lt + close_needle.len() + consumed;
                    let inner = xml.get(gt + 1..next_lt).unwrap_or_default().to_owned();
                    return Ok(Some((attrs, inner, close_end)));
                }
            }
            // Skip past this nested/unrelated tag (respecting attribute quotes).
            let Some(tag_gt) = xml.get(next_lt + 1..).and_then(find_tag_close) else {
                return Err(CoreError::Metalink(format!(
                    "unterminated nested XML tag inside <{full_name}>"
                )));
            };
            search = next_lt + 1 + tag_gt + 1;
        }

        return Err(CoreError::Metalink(format!(
            "missing closing tag </{full_name}>"
        )));
    }

    Ok(None)
}

fn find_tag_close(s: &str) -> Option<usize> {
    let mut quote: Option<u8> = None;
    for (i, b) in s.bytes().enumerate() {
        match quote {
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None if b == b'"' || b == b'\'' => quote = Some(b),
            None if b == b'>' => return Some(i),
            None => {}
        }
    }
    None
}

fn parse_attribute(attrs: &str, name: &str) -> Option<String> {
    let bytes = attrs.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        let key_start = i;
        while bytes
            .get(i)
            .is_some_and(|b| !b.is_ascii_whitespace() && *b != b'=')
        {
            i += 1;
        }
        let key = attrs.get(key_start..i)?;
        while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        if bytes.get(i) != Some(&b'=') {
            if key.is_empty() && i < bytes.len() {
                i += 1;
            }
            continue;
        }
        i += 1;
        while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        let Some(&quote) = bytes.get(i) else {
            break;
        };
        if quote != b'"' && quote != b'\'' {
            continue;
        }
        i += 1;
        let val_start = i;
        while bytes.get(i).is_some_and(|&b| b != quote) {
            i += 1;
        }
        let val = attrs.get(val_start..i)?;
        if i < bytes.len() {
            i += 1;
        }
        if key == name {
            return Some(val.to_owned());
        }
    }
    None
}

fn is_valid_xml_char(ch: char) -> bool {
    matches!(ch as u32, 0x09 | 0x0A | 0x0D | 0x20..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF)
}

fn unescape_xml(input: &str) -> Result<String, CoreError> {
    if !input.contains('&') {
        return Ok(input.to_owned());
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        let Some(prefix) = rest.get(..amp) else {
            break;
        };
        out.push_str(prefix);
        let after = rest.get(amp + 1..).unwrap_or_default();
        let Some(semi) = after.find(';') else {
            return Err(CoreError::Metalink(
                "malformed XML entity reference".to_owned(),
            ));
        };
        let ent = after.get(..semi).unwrap_or_default();
        match ent {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            num if num.starts_with('#') => {
                let code =
                    if let Some(hex) = num.strip_prefix("#x").or_else(|| num.strip_prefix("#X")) {
                        u32::from_str_radix(hex, 16).ok()
                    } else {
                        num.get(1..).and_then(|dec| dec.parse::<u32>().ok())
                    };
                let ch = code
                    .and_then(char::from_u32)
                    .filter(|&c| is_valid_xml_char(c))
                    .ok_or_else(|| {
                        CoreError::Metalink(format!("invalid numeric XML entity &{num};"))
                    })?;
                out.push(ch);
            }
            other => {
                return Err(CoreError::Metalink(format!(
                    "unsupported XML entity &{other};"
                )));
            }
        }
        rest = after.get(semi + 1..).unwrap_or_default();
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_metalink_v4_and_sorts_mirrors() {
        let sha = "a".repeat(64);
        let xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <metalink xmlns="urn:ietf:params:xml:ns:metalink">
              <!-- sample comment -->
              <file name="ubuntu-24.04.iso">
                <size>1048576</size>
                <hash type="sha-256">{sha}</hash>
                <url priority="50">https://mirror2.example.com/ubuntu.iso?a=1&amp;b=2</url>
                <url priority="10">https://primary.example.com/ubuntu.iso</url>
                <url priority="1">ftp://ignored.example.com/ubuntu.iso</url>
              </file>
            </metalink>"#
        );

        let doc = parse_metalink_xml(&xml).unwrap();
        assert_eq!(doc.files.len(), 1);
        let f = &doc.files[0];
        assert_eq!(f.filename, "ubuntu-24.04.iso");
        assert_eq!(f.size, Some(1_048_576));
        assert_eq!(f.primary_url, "https://primary.example.com/ubuntu.iso");
        assert_eq!(f.mirrors.len(), 1);
        assert_eq!(
            f.mirrors[0].url,
            "https://mirror2.example.com/ubuntu.iso?a=1&b=2"
        );
        assert_eq!(f.expected_hash, Some((HashAlgorithm::Sha256, sha)));
    }

    #[test]
    fn rejects_xxe_and_unsafe_filenames() {
        let xxe = r#"<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><metalink><file name="a.bin"><url>https://example.com/a</url></file></metalink>"#;
        assert!(parse_metalink_xml(xxe).is_err());

        let reserved =
            r#"<metalink><file name="CON.txt"><url>https://example.com/a</url></file></metalink>"#;
        assert!(parse_metalink_xml(reserved).is_err());

        // Reject malformed hash instead of silently stripping integrity verification
        let bad_hash = r#"<metalink><file name="ok.bin"><hash type="sha-256">not-a-valid-digest</hash><url>https://example.com/ok</url></file></metalink>"#;
        assert!(parse_metalink_xml(bad_hash).is_err());

        // Ignore injected <file> hidden inside CDATA or Processing Instructions
        let pi_and_cdata = r#"<?pi <file name="evil.bin"><url>https://evil.example/a</url></file> ?>
        <metalink>
          <![CDATA[<file name="cdata_evil.bin"><url>https://evil.example/b</url></file>]]>
          <file name="real.bin"><url>https://good.example/real.bin</url></file>
        </metalink>"#;
        let parsed = parse_metalink_xml(pi_and_cdata).unwrap();
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].filename, "real.bin");

        // Reject illegal XML 1.0 control characters like NUL
        let nul_ent = r#"<metalink><file name="a&#0;b.bin"><url>https://example.com/a</url></file></metalink>"#;
        assert!(parse_metalink_xml(nul_ent).is_err());
    }
}
