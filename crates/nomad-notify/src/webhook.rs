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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn color_constants_valid() {
        // All colors should be valid 24-bit RGB values (max 0xFFFFFF)
        let colors = [COLOR_GREEN, COLOR_RED, COLOR_YELLOW, COLOR_BLUE];
        for color in colors {
            assert!(color <= 0xFFFFFF, "Color {color:#X} exceeds 24-bit range");
        }

        // Verify specific values
        assert_eq!(COLOR_GREEN, 0x2ECC71);
        assert_eq!(COLOR_RED, 0xE74C3C);
        assert_eq!(COLOR_YELLOW, 0xF1C40F);
        assert_eq!(COLOR_BLUE, 0x3498DB);
    }

    #[test]
    fn webhook_sender_new() {
        let sender = WebhookSender::new("https://discord.com/api/webhooks/test");
        assert_eq!(sender.url, "https://discord.com/api/webhooks/test");
    }

    #[test]
    fn discord_embed_serialization() {
        let embed = DiscordEmbed {
            title: "Migration".to_string(),
            description: "Server migrating to PC".to_string(),
            color: COLOR_GREEN,
            timestamp: "2024-01-01T00:00:00Z".to_string(),
        };
        let json = serde_json::to_string(&embed).unwrap();
        assert!(json.contains(r#""title":"Migration""#));
        assert!(json.contains(r#""description":"Server migrating to PC""#));
        assert!(json.contains(&format!(r#""color":{}"#, COLOR_GREEN)));
    }

    #[test]
    fn discord_webhook_serialization() {
        let webhook = DiscordWebhook {
            embeds: vec![DiscordEmbed {
                title: "Test".to_string(),
                description: "Desc".to_string(),
                color: COLOR_BLUE,
                timestamp: "2024-01-01T00:00:00Z".to_string(),
            }],
        };
        let json = serde_json::to_string(&webhook).unwrap();
        assert!(json.contains(r#""embeds":[{"#));
        assert!(json.contains(r#""title":"Test""#));
    }
}
