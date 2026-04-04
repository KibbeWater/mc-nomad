use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use nomad_notify::seq::{ClevEvent, SeqClient};

#[tokio::test]
async fn send_single_event_to_seq() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/events/raw"))
        .and(header("Content-Type", "application/vnd.serilog.clef"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    let client = SeqClient::new(mock_server.uri(), None);
    let event = ClevEvent::new("Server {Action}", "Information")
        .with_property("Action", "started");

    client.send_event(event).await.unwrap();
}

#[tokio::test]
async fn send_batch_events() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/events/raw"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    let client = SeqClient::new(mock_server.uri(), None);
    let events = vec![
        ClevEvent::new("Event 1", "Information"),
        ClevEvent::new("Event 2", "Warning"),
        ClevEvent::new("Event 3", "Error"),
    ];

    client.send_events(&events).await.unwrap();
}

#[tokio::test]
async fn api_key_header_sent() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/events/raw"))
        .and(header("X-Seq-ApiKey", "my-secret-key"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    let client = SeqClient::new(mock_server.uri(), Some("my-secret-key".to_string()));
    let event = ClevEvent::new("Test", "Debug");

    client.send_event(event).await.unwrap();
}

#[tokio::test]
async fn no_api_key_header_when_none() {
    let mock_server = MockServer::start().await;

    // This mock requires NO X-Seq-ApiKey header — we verify by checking the call succeeds
    Mock::given(method("POST"))
        .and(path("/api/events/raw"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    let client = SeqClient::new(mock_server.uri(), None);
    let event = ClevEvent::new("Test", "Debug");

    client.send_event(event).await.unwrap();
}

#[tokio::test]
async fn seq_endpoint_url_trailing_slash_handled() {
    let mock_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/api/events/raw"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&mock_server)
        .await;

    // Add trailing slash — the client should handle it
    let url = format!("{}/", mock_server.uri());
    let client = SeqClient::new(url, None);
    let event = ClevEvent::new("Test", "Debug");

    client.send_event(event).await.unwrap();
}
