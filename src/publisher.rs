use crate::protocol::{
    validate_event_id, validate_metadata, validate_queue_id, PublishRequest, PublishResponse,
    QueueStatusResponse, RegisterResponse,
};
use crate::tls::build_client_tls_config;
use anyhow::{Context, Result};
use reqwest::Client;
use std::path::Path;
use std::time::Duration;

pub fn build_http_client(ca_cert: Option<&Path>, insecure: bool) -> Result<Client> {
    let tls = build_client_tls_config(ca_cert, insecure)?;
    Client::builder()
        .use_preconfigured_tls((*tls).clone())
        .timeout(Duration::from_secs(310))
        .build()
        .context("Failed to build HTTP client")
}

pub async fn register_queue(
    client: &Client,
    broker_url: &str,
    registration_key: Option<&str>,
) -> Result<RegisterResponse> {
    let url = format!("{}/v1/queues", broker_url.trim_end_matches('/'));
    let mut req = client.post(&url);
    if let Some(key) = registration_key {
        req = req.header("x-registration-key", key);
    }
    let resp = req.send().await.context("Failed to connect to broker")?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("Register failed ({status}): {}", body.trim());
    }
    resp.json::<RegisterResponse>()
        .await
        .context("Invalid JSON response from broker")
}

#[allow(clippy::too_many_arguments)]
pub async fn publish_event(
    client: &Client,
    broker_url: &str,
    queue_id: &str,
    pub_token: &str,
    event_id: &str,
    metadata: &str,
    wait: bool,
    timeout_ms: Option<u64>,
) -> Result<PublishResponse> {
    validate_queue_id(queue_id)?;
    validate_event_id(event_id)?;
    validate_metadata(metadata)?;

    let url = format!(
        "{}/v1/queues/{}/publish",
        broker_url.trim_end_matches('/'),
        queue_id
    );
    let payload = PublishRequest {
        event_id: event_id.to_string(),
        metadata: metadata.to_string(),
        wait,
        timeout_ms,
    };

    let resp = client
        .post(&url)
        .bearer_auth(pub_token)
        .json(&payload)
        .send()
        .await
        .context("Failed to send publish request")?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("Publish failed ({status}): {}", body.trim());
    }
    resp.json::<PublishResponse>()
        .await
        .context("Invalid JSON response from broker")
}

pub async fn get_status(
    client: &Client,
    broker_url: &str,
    queue_id: &str,
    token: &str,
) -> Result<QueueStatusResponse> {
    validate_queue_id(queue_id)?;
    let url = format!(
        "{}/v1/queues/{}/status",
        broker_url.trim_end_matches('/'),
        queue_id
    );
    let resp = client
        .get(&url)
        .bearer_auth(token)
        .send()
        .await
        .context("Failed to query queue status")?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("Status failed ({status}): {}", body.trim());
    }
    resp.json::<QueueStatusResponse>()
        .await
        .context("Invalid JSON response from broker")
}

pub async fn delete_queue(
    client: &Client,
    broker_url: &str,
    queue_id: &str,
    pub_token: &str,
) -> Result<()> {
    validate_queue_id(queue_id)?;
    let url = format!(
        "{}/v1/queues/{}",
        broker_url.trim_end_matches('/'),
        queue_id
    );
    let resp = client
        .delete(&url)
        .bearer_auth(pub_token)
        .send()
        .await
        .context("Failed to delete queue")?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("Delete failed ({status}): {}", body.trim());
    }
    Ok(())
}
