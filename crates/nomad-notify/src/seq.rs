use std::collections::HashMap;

use serde::Serialize;
use thiserror::Error;
use tracing::debug;

#[derive(Debug, Error)]
pub enum SeqError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
}

/// Client for sending structured events to Datalust Seq via CLEF format.
pub struct SeqClient {
    client: reqwest::Client,
    endpoint: String,
    api_key: Option<String>,
}

impl SeqClient {
    pub fn new(endpoint: impl Into<String>, api_key: Option<String>) -> Self {
        Self {
            client: reqwest::Client::new(),
            endpoint: endpoint.into(),
            api_key,
        }
    }

    /// Send a batch of CLEF events to Seq.
    pub async fn send_events(&self, events: &[ClevEvent]) -> Result<(), SeqError> {
        let body: String = events
            .iter()
            .map(|e| serde_json::to_string(e).unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n");

        let url = format!("{}/api/events/raw", self.endpoint.trim_end_matches('/'));

        let mut req = self.client
            .post(&url)
            .header("Content-Type", "application/vnd.serilog.clef")
            .body(body);

        if let Some(ref key) = self.api_key {
            req = req.header("X-Seq-ApiKey", key);
        }

        req.send().await?;
        debug!("Sent {} events to Seq", events.len());
        Ok(())
    }

    /// Send a single event.
    pub async fn send_event(&self, event: ClevEvent) -> Result<(), SeqError> {
        self.send_events(&[event]).await
    }
}

/// A CLEF (Compact Log Event Format) event for Seq.
#[derive(Debug, Serialize)]
pub struct ClevEvent {
    /// Timestamp in ISO 8601 format.
    #[serde(rename = "@t")]
    pub timestamp: String,
    /// Message template.
    #[serde(rename = "@mt")]
    pub message_template: String,
    /// Log level.
    #[serde(rename = "@l")]
    pub level: String,
    /// Additional properties.
    #[serde(flatten)]
    pub properties: HashMap<String, serde_json::Value>,
}

impl ClevEvent {
    pub fn new(message_template: impl Into<String>, level: impl Into<String>) -> Self {
        Self {
            timestamp: chrono::Utc::now().to_rfc3339(),
            message_template: message_template.into(),
            level: level.into(),
            properties: HashMap::new(),
        }
    }

    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<serde_json::Value>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }
}
