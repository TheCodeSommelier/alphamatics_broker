//! The messages exchanged with the backend and the queued form of a command.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize)]
pub struct CommandPayload {
    pub request_id: String,
    pub command: String,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Unix ms after which the command is failed instead of sent. Defaults to
    /// now + `COMMAND_TTL_SECS` (24h).
    #[serde(default)]
    pub expires_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedCommand {
    pub imei: String,
    pub request_id: String,
    pub command: String,
    pub timeout_ms: Option<u64>,
    // Defaulted so commands queued before these fields existed still load;
    // those never expire.
    #[serde(default)]
    pub expires_at_ms: Option<u64>,
    #[serde(default)]
    pub attempts: u32,
}

impl QueuedCommand {
    pub fn is_expired(&self) -> bool {
        self.expires_at_ms
            .is_some_and(|expires_at_ms| now_ms() >= expires_at_ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandError {
    /// The device did not answer within `timeout_ms`.
    Timeout,
    /// `expires_at_ms` passed before the command could be sent.
    Expired,
    /// The command was sent `MAX_COMMAND_ATTEMPTS` times without a result.
    MaxAttempts,
    /// The connection ended before the device confirmed the command, and it
    /// isn't safe to repeat (e.g. a reboot). It may have been executed.
    Unconfirmed,
    /// The device refused the password in the command.
    WrongPassword,
    /// The device refused the command's parameters.
    InvalidParameters,
    /// The device, or its protocol, doesn't have this command.
    Unsupported,
    /// The device refused the command for a reason we don't know.
    Rejected,
}

#[derive(Debug, Clone, Serialize)]
pub struct CommandResponsePayload {
    // The command itself is left out: it can contain the device password.
    pub request_id: String,
    pub imei: String,
    pub response: String,
    pub ok: bool,
    pub error: Option<CommandError>,
}

impl CommandResponsePayload {
    pub fn success(command: &QueuedCommand, response: String) -> Self {
        Self {
            request_id: command.request_id.clone(),
            imei: command.imei.clone(),
            response,
            ok: true,
            error: None,
        }
    }

    pub fn failure(command: &QueuedCommand, error: CommandError) -> Self {
        Self {
            request_id: command.request_id.clone(),
            imei: command.imei.clone(),
            response: String::new(),
            ok: false,
            error: Some(error),
        }
    }
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queued(expires_at_ms: Option<u64>) -> QueuedCommand {
        QueuedCommand {
            imei: "123456789012345".to_string(),
            request_id: "req-1".to_string(),
            command: "getinfo".to_string(),
            timeout_ms: None,
            expires_at_ms,
            attempts: 0,
        }
    }

    #[test]
    fn loads_commands_queued_before_attempts_and_expiry_existed() {
        let command: QueuedCommand = serde_json::from_str(
            r#"{"imei":"123456789012345","request_id":"req-1","command":"getinfo","timeout_ms":null}"#,
        )
        .unwrap();

        assert_eq!(command.attempts, 0);
        assert_eq!(command.expires_at_ms, None);
        assert!(!command.is_expired());
    }

    #[test]
    fn expires_commands_past_their_deadline() {
        assert!(queued(Some(now_ms() - 1)).is_expired());
        assert!(!queued(Some(now_ms() + 60_000)).is_expired());
    }

    #[test]
    fn serializes_failure_responses_with_an_error_code() {
        let payload = CommandResponsePayload::failure(&queued(None), CommandError::MaxAttempts);

        assert_eq!(
            serde_json::to_string(&payload).unwrap(),
            r#"{"request_id":"req-1","imei":"123456789012345","response":"","ok":false,"error":"max_attempts"}"#
        );
    }

    #[test]
    fn serializes_success_responses_with_a_null_error() {
        let payload = CommandResponsePayload::success(&queued(None), "OK".to_string());

        assert_eq!(
            serde_json::to_string(&payload).unwrap(),
            r#"{"request_id":"req-1","imei":"123456789012345","response":"OK","ok":true,"error":null}"#
        );
    }
}
