use std::time::Duration;

use anyhow::{Context, Result};
use leylinedb::{Config, LeylineClient, Retry, Token};

pub const DEFAULT_ENDPOINT: &str = "https://api.leylinedb.com";

#[derive(Clone, Debug)]
pub struct ConnectionConfig {
    pub endpoint: String,
    pub api_key: String,
    pub organization_id: String,
}

impl ConnectionConfig {
    pub fn build_client(
        &self,
        retries: bool,
        pool_max_idle: usize,
        timeout_secs: u64,
    ) -> Result<LeylineClient> {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(pool_max_idle)
            .tcp_nodelay(true)
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .context("failed to build HTTP client")?;

        let mut cfg = Config::new(self.endpoint.clone())
            .token(Token::fixed(self.api_key.clone()))
            .timeout(Duration::from_secs(timeout_secs))
            .http_client(http);

        if !retries {
            cfg = cfg.retry(Retry::none());
        }

        Ok(LeylineClient::new(cfg))
    }
}

/// Extract HTTP status code and structured label from a Leyline SDK error.
pub fn classify_error<E: std::fmt::Debug>(err: &leylinedb::Error<E>) -> (Option<u16>, String) {
    let status = err.metadata().map(|m| m.status);
    let label = match status {
        Some(code) => format!("http_{code}"),
        None => {
            let msg = format!("{err}");
            if msg.to_ascii_lowercase().contains("timeout") {
                "transport_timeout".to_string()
            } else {
                "transport_error".to_string()
            }
        }
    };
    (status, label)
}
