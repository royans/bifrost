use serde::{Deserialize, Serialize};

pub const MAX_METADATA_BYTES: usize = 1024;
pub const MAX_EVENT_ID_LEN: usize = 64;
pub const MAX_QUEUE_ID_LEN: usize = 64;
pub const MAX_RESPONSE_BYTES: usize = 65_536;
pub const MAX_WS_MESSAGE_BYTES: usize = 131_072;
pub const MAX_HTTP_BODY_BYTES: usize = 4096;
pub const MAX_WAIT_TIMEOUT_MS: u64 = 300_000;
pub const DEFAULT_WAIT_TIMEOUT_MS: u64 = 30_000;

mod thiserror_like {
    use std::fmt;

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ValidationError(pub String);

    impl fmt::Display for ValidationError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.0)
        }
    }

    impl std::error::Error for ValidationError {}
}

pub use thiserror_like::ValidationError;

/// Validate `event_id`: 1..=64 chars of `[a-zA-Z0-9._-]`, cannot start with `.` or `-`.
pub fn validate_event_id(event_id: &str) -> Result<(), ValidationError> {
    if event_id.is_empty() || event_id.len() > MAX_EVENT_ID_LEN {
        return Err(ValidationError(format!(
            "event_id length must be 1..={MAX_EVENT_ID_LEN}"
        )));
    }
    if event_id.starts_with('.') || event_id.starts_with('-') {
        return Err(ValidationError(
            "event_id cannot start with '.' or '-'".into(),
        ));
    }
    if !event_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
    {
        return Err(ValidationError(
            "event_id may only contain ASCII letters, digits, '.', '_', '-'".into(),
        ));
    }
    Ok(())
}

/// Validate `queue_id`: 1..=64 chars of `[a-zA-Z0-9_-]`.
pub fn validate_queue_id(queue_id: &str) -> Result<(), ValidationError> {
    if queue_id.is_empty() || queue_id.len() > MAX_QUEUE_ID_LEN {
        return Err(ValidationError(format!(
            "queue_id length must be 1..={MAX_QUEUE_ID_LEN}"
        )));
    }
    if !queue_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(ValidationError(
            "queue_id may only contain ASCII letters, digits, '_', '-'".into(),
        ));
    }
    Ok(())
}

/// Validate `metadata`: at most 1024 bytes.
pub fn validate_metadata(metadata: &str) -> Result<(), ValidationError> {
    if metadata.len() > MAX_METADATA_BYTES {
        return Err(ValidationError(format!(
            "metadata exceeds {MAX_METADATA_BYTES} bytes (got {} bytes)",
            metadata.len()
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VersionInfo {
    pub version: String,
    pub git_sha: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterResponse {
    pub queue_id: String,
    pub pub_token: String,
    pub sub_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishRequest {
    pub event_id: String,
    #[serde(default)]
    pub metadata: String,
    #[serde(default)]
    pub wait: bool,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishResponse {
    pub accepted: bool,
    pub correlation_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivered_to: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stdout: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stderr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timed_out: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueStatusResponse {
    pub queue_id: String,
    pub online_subscribers: usize,
    pub buffered_events: usize,
    pub inflight_waits: usize,
    pub created_at: u64,
    pub last_active_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsServerMessage {
    Event {
        correlation_id: String,
        event_id: String,
        metadata: String,
        reply_expected: bool,
        published_at: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsClientMessage {
    Response {
        correlation_id: String,
        exit_code: i32,
        stdout: String,
        stderr: String,
        timed_out: bool,
    },
    Ack {
        correlation_id: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_id_validation() {
        assert!(validate_event_id("deploy").is_ok());
        assert!(validate_event_id("build.prod-1_2").is_ok());
        assert!(validate_event_id("").is_err());
        assert!(validate_event_id(".hidden").is_err());
        assert!(validate_event_id("-flag").is_err());
        assert!(validate_event_id("deploy; rm -rf /").is_err());
        assert!(validate_event_id("../etc/passwd").is_err());
        assert!(validate_event_id(&"a".repeat(65)).is_err());
    }

    #[test]
    fn metadata_validation() {
        assert!(validate_metadata("ok").is_ok());
        assert!(validate_metadata(&"x".repeat(1024)).is_ok());
        assert!(validate_metadata(&"x".repeat(1025)).is_err());
    }
}
