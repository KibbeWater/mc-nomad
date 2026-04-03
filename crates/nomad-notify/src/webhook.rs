use serde::Serialize;
use thiserror::Error;
use tracing::{debug, warn};

#[derive(Debug, Error)]
pub enum WebhookError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
}

/// A generic webhook sender that supports Discord embeds and plain JSON POST.
pub struct WebhookSender {
    client: reqwest::Client,
    url: String,
}

impl WebhookSender {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            client: reqwest::Client::new(),
            url: url.into(),
        }
    }

    /// Send a Discord-formatted embed message.
    pub async fn send_discord_embed(
        &self,
        title: &str,
        description: &str,
        color: u32,
    ) -> Result<(), WebhookError> {
        let payload = DiscordWebhook {
            embeds: vec![DiscordEmbed {
                title: title.to_string(),
                description: description.to_string(),
                color,
                timestamp: chrono::Utc::now().to_rfc3339(),
            }],
        };

        debug!(title, "Sending Discord webhook");
        let resp = self.client.post(&self.url).json(&payload).send().await?;

        if !resp.status().is_success() {
            warn!(status = %resp.status(), "Discord webhook returned non-success");
        }

        Ok(())
    }

    /// Send an arbitrary JSON payload.
    pub async fn send_json<T: Serialize>(&self, payload: &T) -> Result<(), WebhookError> {
        self.client.post(&self.url).json(payload).send().await?;
        Ok(())
    }
}

#[derive(Serialize)]
struct DiscordWebhook {
    embeds: Vec<DiscordEmbed>,
}

#[derive(Serialize)]
struct DiscordEmbed {
    title: String,
    description: String,
    color: u32,
    timestamp: String,
}

// Discord embed colors
pub const COLOR_GREEN: u32 = 0x2ECC71;
pub const COLOR_RED: u32 = 0xE74C3C;
pub const COLOR_YELLOW: u32 = 0xF1C40F;
pub const COLOR_BLUE: u32 = 0x3498DB;
