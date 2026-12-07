//! Smart auto-routing rules engine and time-of-day bandwidth scheduler (v2.0).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::CoreError;
use crate::pipeline::ExtractionMode;
use crate::security::resolve_safe_output_path;
use crate::types::CongestionProfile;

/// Configurable automatic routing/categorization rule persisted by `StateStore`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingRule {
    pub id: u64,
    pub name: String,
    pub enabled: bool,
    pub priority: i32,
    /// Optional glob matched against the URL host (case-insensitive), e.g. `*.github.com`.
    pub host_pattern: Option<String>,
    /// Optional glob matched against the target filename (case-insensitive), e.g. `*.iso`.
    pub filename_pattern: Option<String>,
    /// Optional glob matched against the full URL (case-insensitive), e.g. `*/releases/*`.
    pub url_pattern: Option<String>,
    /// Relative destination subfolder appended under the transfer's base output directory.
    pub target_subfolder: Option<String>,
    /// Optional congestion profile override.
    pub congestion_profile: Option<CongestionProfile>,
    /// Optional per-transfer rate limit in bytes/sec.
    pub max_rate_bps: Option<u64>,
    /// Optional queue priority assigned to matching transfers (higher runs first).
    pub queue_priority: Option<i32>,
    /// Optional streaming extraction mode override (`"stream_tar"`, `"remote_zip"`, `"none"`).
    pub extraction_mode: Option<String>,
}

/// Output produced when a `RoutingRule` matches an incoming transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedRuleOutcome {
    pub rule_id: u64,
    pub rule_name: String,
    pub resolved_output_dir: Option<PathBuf>,
    pub congestion_profile: Option<CongestionProfile>,
    pub max_rate_bps: Option<u64>,
    pub queue_priority: Option<i32>,
    pub extraction_mode: Option<ExtractionMode>,
}

impl RoutingRule {
    /// Validates that patterns and `target_subfolder` obey security invariants (no path traversal).
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.name.trim().is_empty() {
            return Err(CoreError::UnsafeFilename(
                "rule name cannot be empty".to_owned(),
            ));
        }
        if self.host_pattern.is_none()
            && self.filename_pattern.is_none()
            && self.url_pattern.is_none()
        {
            return Err(CoreError::InvalidUrl(
                "routing rule must specify at least one match pattern (host, filename, or url)"
                    .to_owned(),
            ));
        }
        if let Some(ref sub) = self.target_subfolder {
            let _ = resolve_safe_output_path(Path::new("."), sub)?;
        }
        if let Some(ref mode) = self.extraction_mode
            && parse_extraction_mode_str(mode).is_none()
        {
            return Err(CoreError::Extraction(format!(
                "invalid rule extraction_mode {mode:?}; expected none, stream_tar, or remote_zip"
            )));
        }
        Ok(())
    }

    /// Tests whether this enabled rule matches the given `url` and optional `filename`.
    #[must_use]
    pub fn matches(&self, url: &str, filename: Option<&str>) -> bool {
        if !self.enabled {
            return false;
        }
        let parsed_url = Url::parse(url).ok();
        let host = parsed_url
            .as_ref()
            .and_then(|u| u.host_str())
            .unwrap_or_default();

        let inferred_name = filename.or_else(|| {
            parsed_url.as_ref().and_then(|u| {
                u.path_segments()
                    .and_then(|mut segs| segs.rfind(|s| !s.is_empty()))
            })
        });

        if let Some(ref pat) = self.host_pattern
            && !glob_match_ci(pat, host)
        {
            return false;
        }
        if let Some(ref pat) = self.filename_pattern {
            let Some(name) = inferred_name else {
                return false;
            };
            if !glob_match_ci(pat, name) {
                return false;
            }
        }
        if let Some(ref pat) = self.url_pattern
            && !glob_match_ci(pat, url)
        {
            return false;
        }
        true
    }
}

/// Evaluates `rules` ordered by `(priority DESC, id ASC)` and returns the first match.
pub fn evaluate_routing_rules(
    rules: &[RoutingRule],
    base_output_dir: &Path,
    url: &str,
    filename: Option<&str>,
) -> Result<Option<MatchedRuleOutcome>, CoreError> {
    let mut ordered: Vec<&RoutingRule> = rules.iter().filter(|r| r.enabled).collect();
    ordered.sort_by(|a, b| b.priority.cmp(&a.priority).then_with(|| a.id.cmp(&b.id)));

    for rule in ordered {
        if rule.matches(url, filename) {
            let resolved_output_dir = match rule.target_subfolder.as_deref() {
                Some(sub) => Some(resolve_safe_output_path(base_output_dir, sub)?),
                None => None,
            };
            let extraction_mode = rule
                .extraction_mode
                .as_deref()
                .and_then(parse_extraction_mode_str);
            return Ok(Some(MatchedRuleOutcome {
                rule_id: rule.id,
                rule_name: rule.name.clone(),
                resolved_output_dir,
                congestion_profile: rule.congestion_profile,
                max_rate_bps: rule.max_rate_bps,
                queue_priority: rule.queue_priority,
                extraction_mode,
            }));
        }
    }

    Ok(None)
}

fn parse_extraction_mode_str(s: &str) -> Option<ExtractionMode> {
    match s.trim().to_ascii_lowercase().as_str() {
        "none" => Some(ExtractionMode::None),
        "stream_tar" => Some(ExtractionMode::StreamTar),
        "remote_zip" => Some(ExtractionMode::RemoteZip),
        _ => None,
    }
}

/// Case-insensitive glob matcher supporting `*` (0+ chars) and `?` (single char) in O(N*M) worst-case.
#[must_use]
pub fn glob_match_ci(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().map(|c| c.to_ascii_lowercase()).collect();
    let t: Vec<char> = text.chars().map(|c| c.to_ascii_lowercase()).collect();

    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None::<usize>, 0usize);

    while let Some(&tc) = t.get(ti) {
        match p.get(pi) {
            Some(&pc) if pc == '?' || pc == tc => {
                pi += 1;
                ti += 1;
            }
            Some('*') => {
                star_idx = Some(pi);
                match_idx = ti;
                pi += 1;
            }
            _ => {
                if let Some(si) = star_idx {
                    pi = si + 1;
                    match_idx += 1;
                    ti = match_idx;
                } else {
                    return false;
                }
            }
        }
    }

    while p.get(pi) == Some(&'*') {
        pi += 1;
    }

    pi == p.len()
}

/// Time-of-day bandwidth schedule entry (UTC minutes since midnight).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BandwidthScheduleEntry {
    pub id: u64,
    pub name: String,
    pub enabled: bool,
    /// Bitmask of days: bit 0 = Mon, bit 1 = Tue, ..., bit 6 = Sun (`0x7F` = every day).
    pub days_mask: u8,
    /// Start minute of day (`0..=1439`).
    pub start_minute: u16,
    /// End minute of day (`0..=1439`). If `end_minute < start_minute`, wraps across midnight.
    pub end_minute: u16,
    /// Congestion profile applied while this schedule window is active.
    pub congestion_profile: CongestionProfile,
    /// Optional global aggregate rate limit in bytes/sec while active (`None` = unlimited).
    pub global_max_rate_bps: Option<u64>,
}

impl BandwidthScheduleEntry {
    /// Validates minute bounds and non-empty day mask.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.name.trim().is_empty() {
            return Err(CoreError::UnsafeFilename(
                "schedule name cannot be empty".to_owned(),
            ));
        }
        if self.days_mask == 0 || (self.days_mask & 0x80) != 0 {
            return Err(CoreError::InvalidRange {
                start: u64::from(self.days_mask),
                end: 0x7F,
            });
        }
        if self.start_minute >= 1440 || self.end_minute >= 1440 {
            return Err(CoreError::InvalidRange {
                start: u64::from(self.start_minute),
                end: 1439,
            });
        }
        Ok(())
    }

    /// Returns `true` if this entry is active at `(weekday_mon0: 0..=6, minute_of_day: 0..=1439)`.
    #[must_use]
    pub fn is_active_at(&self, weekday_mon0: u8, minute_of_day: u16) -> bool {
        if !self.enabled || weekday_mon0 > 6 || minute_of_day >= 1440 {
            return false;
        }
        let today_bit = 1u8 << weekday_mon0;
        let prev_day_bit = 1u8 << ((weekday_mon0 + 6) % 7);

        if self.start_minute == self.end_minute {
            // Equal start/end denotes full 24h window on matching days.
            (self.days_mask & today_bit) != 0
        } else if self.start_minute < self.end_minute {
            (self.days_mask & today_bit) != 0
                && minute_of_day >= self.start_minute
                && minute_of_day < self.end_minute
        } else {
            // Overnight wrap (e.g. 23:00 -> 07:00):
            ((self.days_mask & today_bit) != 0 && minute_of_day >= self.start_minute)
                || ((self.days_mask & prev_day_bit) != 0 && minute_of_day < self.end_minute)
        }
    }
}

/// Evaluates active schedule entries at `(weekday_mon0, minute_of_day)`, returning the first match.
#[must_use]
pub fn evaluate_bandwidth_schedule(
    entries: &[BandwidthScheduleEntry],
    weekday_mon0: u8,
    minute_of_day: u16,
) -> Option<&BandwidthScheduleEntry> {
    entries
        .iter()
        .find(|entry| entry.is_active_at(weekday_mon0, minute_of_day))
}

/// Computes `(weekday_mon0, minute_of_day)` in UTC from a Unix timestamp (seconds since 1970-01-01).
/// 1970-01-01 was a Thursday (`weekday_mon0 = 3`).
#[must_use]
pub const fn unix_secs_to_utc_weekday_minute(unix_secs: u64) -> (u8, u16) {
    let days = unix_secs / 86_400;
    let secs_today = unix_secs % 86_400;
    let weekday_mon0 = ((days + 3) % 7) as u8;
    let minute_of_day = (secs_today / 60) as u16;
    (weekday_mon0, minute_of_day)
}

/// Parses `"HH:MM"` into minutes since midnight (`0..=1439`).
pub fn parse_hhmm(raw: &str) -> Result<u16, CoreError> {
    let (h_str, m_str) = raw.trim().split_once(':').ok_or_else(|| {
        CoreError::InvalidUrl(format!("invalid HH:MM time {raw:?}; expected e.g. 22:30"))
    })?;
    let h: u16 = h_str
        .parse()
        .map_err(|_| CoreError::InvalidUrl(format!("invalid hour in {raw:?}")))?;
    let m: u16 = m_str
        .parse()
        .map_err(|_| CoreError::InvalidUrl(format!("invalid minute in {raw:?}")))?;
    if h >= 24 || m >= 60 {
        return Err(CoreError::InvalidUrl(format!(
            "time {raw:?} out of range 00:00..23:59"
        )));
    }
    Ok(h * 60 + m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_and_routing_rules_work_safely() {
        assert!(glob_match_ci("*.github.com", "objects.GITHUB.com"));
        assert!(glob_match_ci("ubuntu-??.04*.iso", "ubuntu-24.04.1.iso"));
        assert!(!glob_match_ci("*.iso", "archive.tar.zst"));

        let rule = RoutingRule {
            id: 1,
            name: "Linux ISOs".to_owned(),
            enabled: true,
            priority: 10,
            host_pattern: Some("*.ubuntu.com".to_owned()),
            filename_pattern: Some("*.iso".to_owned()),
            url_pattern: None,
            target_subfolder: Some("ISOs/Linux".to_owned()),
            congestion_profile: Some(CongestionProfile::Realtime),
            max_rate_bps: Some(5_242_880),
            queue_priority: Some(5),
            extraction_mode: None,
        };
        rule.validate().unwrap();

        let matched = evaluate_routing_rules(
            &[rule],
            Path::new("downloads"),
            "https://releases.ubuntu.com/24.04/ubuntu-24.04.iso",
            None,
        )
        .unwrap()
        .expect("rule should match");

        assert_eq!(
            matched.resolved_output_dir,
            Some(Path::new("downloads").join("ISOs").join("Linux"))
        );
        assert_eq!(
            matched.congestion_profile,
            Some(CongestionProfile::Realtime)
        );

        // Reject traversal subfolder
        let evil = RoutingRule {
            id: 2,
            name: "Evil".to_owned(),
            enabled: true,
            priority: 1,
            host_pattern: Some("*".to_owned()),
            filename_pattern: None,
            url_pattern: None,
            target_subfolder: Some("../../etc".to_owned()),
            congestion_profile: None,
            max_rate_bps: None,
            queue_priority: None,
            extraction_mode: None,
        };
        assert!(evil.validate().is_err());
    }

    #[test]
    fn bandwidth_schedule_handles_daytime_and_overnight_windows() {
        let night = BandwidthScheduleEntry {
            id: 1,
            name: "Overnight Full Speed".to_owned(),
            enabled: true,
            days_mask: 0x7F,
            start_minute: parse_hhmm("23:00").unwrap(),
            end_minute: parse_hhmm("07:00").unwrap(),
            congestion_profile: CongestionProfile::FullThrottle,
            global_max_rate_bps: None,
        };
        night.validate().unwrap();

        assert!(night.is_active_at(0, parse_hhmm("23:30").unwrap()));
        assert!(night.is_active_at(1, parse_hhmm("02:15").unwrap()));
        assert!(!night.is_active_at(1, parse_hhmm("14:00").unwrap()));

        // Epoch 0 = Thursday (3), 00:00
        assert_eq!(unix_secs_to_utc_weekday_minute(0), (3, 0));
        assert_eq!(unix_secs_to_utc_weekday_minute(3660), (3, 61));
    }
}
