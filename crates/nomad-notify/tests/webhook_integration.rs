use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use nomad_notify::webhook::{WebhookSender, COLOR_GREEN};

#[tokio::test]
async fn send_discord_embed_hits_endpoint() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let sender = WebhookSender::new(mock_server.uri());
    sender
        .send_discord_embed("Migration Complete", "Server is now on PC", COLOR_GREEN)
        .await
        .unwrap();
}

#[tokio::test]
async fn send_discord_embed_verifies_payload_contains_embeds() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/"))
        .and(wiremock::matchers::body_partial_json(serde_json::json!({
            "embeds": [{"title": "Test Title"}]
        })))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&mock_server)
        .await;

    let sender = WebhookSender::new(mock_server.uri());
    sender
        .send_discord_embed("Test Title", "Test Description", 0xFF0000)
        .await
        .unwrap();
}

#[tokio::test]
async fn send_json_payload() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&mock_server)
        .await;

    let sender = WebhookSender::new(mock_server.uri());
    let payload = serde_json::json!({
        "content": "Hello from mc-nomad",
        "type": "notification"
    });
    sender.send_json(&payload).await.unwrap();
}

#[tokio::test]
async fn send_discord_embed_non_success_status_does_not_error() {
    // Discord sometimes returns 429 (rate limit) — the sender logs but doesn't error
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(429))
        .mount(&mock_server)
        .await;

    let sender = WebhookSender::new(mock_server.uri());
    // Should not return an error even though status is non-success
    let result = sender
        .send_discord_embed("Rate Limited", "Should still succeed", COLOR_GREEN)
        .await;
    assert!(result.is_ok());
}
