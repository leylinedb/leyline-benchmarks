use std::time::Duration;

use anyhow::{Context, Result};
use clap::ValueEnum;
use leylinedb::{Config, Error, LeylineClient, Retry, Token};
use serde::{Deserialize, Serialize};

pub const DEFAULT_ENDPOINT: &str = "https://api.leylinedb.com";

/// The HTTP protocol the benchmark client offers the endpoint.
#[derive(Clone, Copy, Debug, ValueEnum, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum HttpProtocol {
    /// HTTP/1.1 only: one request per pooled connection, as the SDK's default client does.
    Http1,
    /// Offer HTTP/2 through TLS ALPN and multiplex requests; falls back to HTTP/1.1.
    Http2,
}

#[derive(Clone, Debug)]
pub struct ConnectionConfig {
    pub endpoint: String,
    pub api_key: String,
    pub organization_id: String,
    pub http_protocol: HttpProtocol,
}

impl ConnectionConfig {
    fn http_client(&self, pool_max_idle: usize, timeout_secs: u64) -> Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder()
            .pool_max_idle_per_host(pool_max_idle)
            .tcp_nodelay(true)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(timeout_secs));
        if self.http_protocol == HttpProtocol::Http1 {
            builder = builder.http1_only();
        }
        builder.build().context("failed to build HTTP client")
    }

    pub fn build_client(
        &self,
        retries: bool,
        pool_max_idle: usize,
        timeout_secs: u64,
    ) -> Result<LeylineClient> {
        // The SDK installs the TLS provider when a `Config` is created, so the
        // config must exist before the HTTP client is built.
        let mut cfg = Config::new(self.endpoint.clone())
            .token(Token::fixed(self.api_key.clone()))
            .timeout(Duration::from_secs(timeout_secs));
        cfg = cfg.http_client(self.http_client(pool_max_idle, timeout_secs)?);

        if !retries {
            cfg = cfg.retry(Retry::none());
        }

        Ok(LeylineClient::new(cfg))
    }

    /// The protocol one unauthenticated request to the endpoint actually
    /// negotiates. Reports record this instead of the flag that asked for it.
    pub async fn probe_http_protocol(&self) -> String {
        let _ = Config::new(self.endpoint.clone());
        let Ok(http) = self.http_client(1, 15) else {
            return "unknown".to_string();
        };
        match http.get(&self.endpoint).send().await {
            Ok(resp) => format!("{:?}", resp.version()),
            Err(_) => "unknown".to_string(),
        }
    }
}

/// What a failed call reported, with nothing but the modelled fields.
///
/// The SDK's own rendering of a service error prints every response header,
/// which would copy edge and tracing headers into public report files. A
/// report keeps only these members.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErrorDetail {
    /// A short class for counting: `http_<status>` or a transport class.
    pub label: String,
    pub status: Option<u16>,
    /// The modelled error name, such as `ValidationException`.
    pub error_type: Option<String>,
    /// The modelled reason, such as `queryTimeout` or `materializationPending`.
    pub reason: Option<String>,
    pub message: Option<String>,
    pub request_id: Option<String>,
    /// Seconds the service asked the caller to wait, from `Retry-After`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_seconds: Option<u64>,
}

impl ErrorDetail {
    /// The key used in per-stage error counts: the label, and the reason when there is one.
    pub fn count_key(&self) -> String {
        match &self.reason {
            Some(reason) => format!("{}:{reason}", self.label),
            None => self.label.clone(),
        }
    }
}

impl std::fmt::Display for ErrorDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status {
            Some(status) => write!(f, "HTTP {status}")?,
            None => write!(f, "{}", self.label)?,
        }
        if let Some(error_type) = &self.error_type {
            write!(f, " {error_type}")?;
        }
        if let Some(reason) = &self.reason {
            write!(f, " ({reason})")?;
        }
        if let Some(message) = &self.message {
            write!(f, ": {message}")?;
        }
        if let Some(request_id) = &self.request_id {
            write!(f, " [request {request_id}]")?;
        }
        Ok(())
    }
}

/// Turn a failed SDK call into an error whose text holds no response headers.
/// Use it instead of the SDK error's own `Display`, which prints them all.
pub fn call_failed<E: ModeledError>(what: &str, err: &Error<E>) -> anyhow::Error {
    anyhow::anyhow!("{what} failed: {}", describe_error(err))
}

/// A modelled error that can name its reason.
pub trait ModeledError: std::fmt::Display {
    fn reason(&self) -> Option<String>;
}

macro_rules! modeled_reason {
    ($ty:ty { $($variant:ident),* $(,)? }) => {
        impl ModeledError for $ty {
            fn reason(&self) -> Option<String> {
                match self {
                    $(Self::$variant(e) => Some(e.reason.as_str().to_string()),)*
                    _ => None,
                }
            }
        }
    };
}

modeled_reason!(leylinedb::ExecuteQueryError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::EstimateQueryError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::CreateQueryJobError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::ListQueryJobResultsError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::GetQueryJobError {
    ValidationException
});
modeled_reason!(leylinedb::GetWriteError {
    ValidationException
});
modeled_reason!(leylinedb::CreateIndexError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::CreateExportError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::StartExportError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::GetExportError {
    ValidationException
});
modeled_reason!(leylinedb::ListIndexesError {
    ValidationException
});
modeled_reason!(leylinedb::GetIndexError {
    ValidationException
});
modeled_reason!(leylinedb::GetGraphError {
    ValidationException
});
modeled_reason!(leylinedb::GetImportError {
    ValidationException
});
modeled_reason!(leylinedb::GetImportConnectorError {
    ValidationException
});
modeled_reason!(leylinedb::ListGraphGroupsError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::CreateGraphGroupError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::CreateGraphError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::CreateImportError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::StartImportError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::StartImportFileUploadError {
    ConflictException,
    ValidationException
});
modeled_reason!(leylinedb::CompleteImportFileUploadError {
    ConflictException,
    ValidationException
});

const MAX_MESSAGE_CHARS: usize = 300;

/// Header names that identify infrastructure in front of the API. A message
/// that mentions one is cut at that point.
const TRACE_MARKERS: &[&str] = &[
    "metadata:",
    "headers:",
    "responsemetadata",
    "x-amz",
    "x-amzn",
    "x-cache",
    "x-request-id",
    "cloudfront",
    "\"via\"",
    "set-cookie",
];

/// Reduce free text from an error to one bounded line with no response headers.
pub fn sanitize_message(raw: &str) -> String {
    let lower = raw.to_ascii_lowercase();
    let cut = TRACE_MARKERS
        .iter()
        .filter_map(|marker| lower.find(marker))
        .min()
        .unwrap_or(raw.len());
    let mut text: String = raw[..cut].split_whitespace().collect::<Vec<_>>().join(" ");
    while text.ends_with([',', '{', '(', ' ']) {
        text.pop();
    }
    if text.chars().count() > MAX_MESSAGE_CHARS {
        text = text.chars().take(MAX_MESSAGE_CHARS).collect();
        text.push('…');
    }
    text
}

fn retry_after(metadata: &leylinedb::ResponseMetadata) -> Option<u64> {
    metadata
        .headers
        .get("retry-after")?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Build the structured detail for a modelled service error.
pub fn service_error_detail(
    status: u16,
    rendered: &str,
    reason: Option<String>,
    request_id: Option<String>,
    retry_after_seconds: Option<u64>,
) -> ErrorDetail {
    // A modelled error renders as `<Name>: <message>`.
    let (error_type, message) = match rendered.split_once(": ") {
        Some((name, message)) if !name.contains(' ') => (Some(name.to_string()), message),
        _ => (None, rendered),
    };
    ErrorDetail {
        label: format!("http_{status}"),
        status: Some(status),
        error_type,
        reason,
        message: Some(sanitize_message(message)).filter(|m| !m.is_empty()),
        request_id,
        retry_after_seconds,
    }
}

/// Reduce an SDK error to its status, modelled reason, message and request id.
pub fn describe_error<E: ModeledError>(err: &Error<E>) -> ErrorDetail {
    match err {
        Error::Service(svc) => service_error_detail(
            svc.metadata.status,
            &svc.error.to_string(),
            svc.error.reason(),
            svc.metadata.request_id.clone(),
            retry_after(&svc.metadata),
        ),
        Error::Unknown(unknown) => ErrorDetail {
            label: format!("http_{}", unknown.metadata.status),
            status: Some(unknown.metadata.status),
            error_type: unknown.type_name.clone(),
            reason: None,
            message: unknown
                .message
                .as_deref()
                .map(sanitize_message)
                .filter(|m| !m.is_empty()),
            request_id: unknown.metadata.request_id.clone(),
            retry_after_seconds: retry_after(&unknown.metadata),
        },
        Error::Transport(e) => {
            let (label, class) = if e.is_timeout() {
                ("transport_timeout", "request timed out")
            } else if e.is_connect() {
                ("transport_connect", "connection could not be established")
            } else {
                ("transport_error", "request failed in transit")
            };
            ErrorDetail {
                label: label.to_string(),
                message: Some(class.to_string()),
                ..ErrorDetail::default()
            }
        }
        Error::Timeout => ErrorDetail {
            label: "client_deadline".to_string(),
            message: Some("call deadline exceeded".to_string()),
            ..ErrorDetail::default()
        },
        Error::Cancelled => ErrorDetail {
            label: "cancelled".to_string(),
            ..ErrorDetail::default()
        },
        Error::Invalid(message) => ErrorDetail {
            label: "invalid_request".to_string(),
            message: Some(sanitize_message(message)),
            ..ErrorDetail::default()
        },
        Error::Decode(message) => ErrorDetail {
            label: "unreadable_response".to_string(),
            message: Some(sanitize_message(message)),
            ..ErrorDetail::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modelled_error_keeps_only_structured_fields() {
        let detail = service_error_detail(
            400,
            "ValidationException: The query exceeded its execution time limit.",
            Some("queryTimeout".to_string()),
            Some("req_123".to_string()),
            None,
        );
        assert_eq!(detail.label, "http_400");
        assert_eq!(detail.status, Some(400));
        assert_eq!(detail.error_type.as_deref(), Some("ValidationException"));
        assert_eq!(detail.reason.as_deref(), Some("queryTimeout"));
        assert_eq!(
            detail.message.as_deref(),
            Some("The query exceeded its execution time limit.")
        );
        assert_eq!(detail.request_id.as_deref(), Some("req_123"));
        assert_eq!(detail.count_key(), "http_400:queryTimeout");
    }

    #[test]
    fn response_headers_never_reach_a_report() {
        // What the SDK prints for a service error: the modelled error, then
        // every response header.
        let raw = r#"query needs more than 128 MB of working memory, metadata: ResponseMetadata { status: 400, request_id: Some("abc"), headers: {"content-type": "application/json", "x-amz-cf-id": "EXAMPLE-ID", "x-amz-cf-pop": "EXAMPLE-POP", "x-amzn-trace-id": "Root=EXAMPLE", "via": "1.1 example.cloudfront.net (CloudFront)", "x-cache": "Error from cloudfront"} }"#;
        let clean = sanitize_message(raw);
        assert_eq!(clean, "query needs more than 128 MB of working memory");

        let detail = service_error_detail(
            400,
            &format!("ValidationException: {raw}"),
            Some("other".to_string()),
            Some("abc".to_string()),
            None,
        );
        let json = serde_json::to_string(&detail).unwrap().to_ascii_lowercase();
        for leaked in [
            "x-amz",
            "x-amzn",
            "cloudfront",
            "x-cache",
            "trace-id",
            "cf-pop",
            "headers",
        ] {
            assert!(!json.contains(leaked), "report leaked {leaked}: {json}");
        }
        assert!(json.contains("128 mb"));
        assert!(json.contains("\"request_id\":\"abc\""));
    }

    #[test]
    fn message_is_one_bounded_line() {
        let long = format!("first line\n  second   line {}", "x".repeat(1000));
        let clean = sanitize_message(&long);
        assert!(clean.starts_with("first line second line xxx"));
        assert!(!clean.contains('\n'));
        assert_eq!(clean.chars().count(), MAX_MESSAGE_CHARS + 1);
    }

    #[test]
    fn unstructured_text_has_no_error_type() {
        let detail = service_error_detail(503, "upstream unavailable", None, None, Some(2));
        assert_eq!(detail.error_type, None);
        assert_eq!(detail.message.as_deref(), Some("upstream unavailable"));
        assert_eq!(detail.count_key(), "http_503");
        assert_eq!(detail.retry_after_seconds, Some(2));
    }

    #[test]
    fn protocol_flag_serializes_lowercase() {
        assert_eq!(
            serde_json::to_string(&HttpProtocol::Http2).unwrap(),
            "\"http2\""
        );
    }
}
