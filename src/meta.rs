//! Provenance shared by every report this CLI writes.

use chrono::Utc;
use serde::{Deserialize, Serialize};

/// Which benchmark build, SDK, API version and transport produced a report.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunMetadata {
    /// This crate's version.
    pub cli_version: String,
    /// The commit the binary was built from; `-dirty` when tracked files had changes.
    pub git_sha: String,
    /// The locked `leylinedb` SDK version.
    pub sdk_version: String,
    /// The API version the SDK sends in its `leyline-version` header.
    pub api_version: String,
    /// The HTTP protocol a probe request negotiated, or `not-applicable` for offline commands.
    pub http_protocol: String,
    pub recorded_at_utc: String,
}

/// The API version the SDK pins on `ExecuteQuery`; every operation carries the same one.
pub fn api_version() -> &'static str {
    <leylinedb::ExecuteQuery as leylinedb::runtime::Operation>::API_VERSION.unwrap_or("unversioned")
}

impl RunMetadata {
    pub fn new(http_protocol: impl Into<String>) -> Self {
        Self {
            cli_version: env!("CARGO_PKG_VERSION").to_string(),
            git_sha: env!("LEYLINE_BENCH_GIT_SHA").to_string(),
            sdk_version: env!("LEYLINE_BENCH_SDK_VERSION").to_string(),
            api_version: api_version().to_string(),
            http_protocol: http_protocol.into(),
            recorded_at_utc: Utc::now().to_rfc3339(),
        }
    }

    /// Metadata with no transport, for reports built in tests.
    #[cfg(test)]
    pub fn offline() -> Self {
        Self::new("not-applicable")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_names_build_sdk_and_api() {
        let meta = RunMetadata::new("HTTP/2.0");
        assert_eq!(meta.cli_version, env!("CARGO_PKG_VERSION"));
        assert!(!meta.git_sha.is_empty());
        assert!(!meta.sdk_version.is_empty());
        assert_eq!(meta.http_protocol, "HTTP/2.0");
        // The API version is a calendar date such as 2026-09-04.
        assert_eq!(meta.api_version.len(), 10);
        assert!(chrono::DateTime::parse_from_rfc3339(&meta.recorded_at_utc).is_ok());
    }

    #[test]
    fn metadata_round_trips_through_json() {
        let meta = RunMetadata::offline();
        let json = serde_json::to_string(&meta).unwrap();
        let back: RunMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(back, meta);
        assert_eq!(back.http_protocol, "not-applicable");
    }
}
