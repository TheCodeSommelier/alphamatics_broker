//! Protocol-independent half of command delivery: which queued command to
//! send next, and how its result is reported. How a command is written to
//! the device and its response recognised is up to each protocol.
//!
//! A command stays at the front of its queue until it is completed or
//! failed, so one interrupted by a disconnect is retried on reconnect.

use std::{io, time::Duration};

use tracing::warn;

use crate::{
    commands::{CommandError, CommandResponsePayload, QueuedCommand},
    nats::nats_publish_command_response,
    units::Services,
};

/// Sends of a command that ended without a result (e.g. the device
/// disconnected mid-command) before it is failed with `max_attempts`.
const MAX_COMMAND_ATTEMPTS: u32 = 3;
/// Used when a queued command doesn't set its own `timeout_ms`.
const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

impl QueuedCommand {
    /// How long to wait for the device's response.
    pub fn response_timeout(&self) -> Duration {
        self.timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(DEFAULT_COMMAND_TIMEOUT)
    }

    /// Why this command must not be sent (again), if so.
    fn rejection(&self) -> Option<CommandError> {
        if self.is_expired() {
            Some(CommandError::Expired)
        } else if self.attempts >= MAX_COMMAND_ATTEMPTS {
            Some(CommandError::MaxAttempts)
        } else {
            None
        }
    }
}

/// The next command to send to `imei`, with this attempt already recorded.
/// Commands that expired or ran out of attempts are failed on the way.
/// `None` means the queue is empty.
pub async fn next_command(services: &Services, imei: &str) -> io::Result<Option<QueuedCommand>> {
    while let Some(mut command) = services.command_queue.peek(imei).await? {
        if let Some(error) = command.rejection() {
            fail_command(services, &command, error).await?;
            continue;
        }

        command.attempts += 1;
        services.command_queue.record_attempt(&command).await?;
        return Ok(Some(command));
    }

    Ok(None)
}

/// Publishes the device's response and removes the command from the queue.
pub async fn complete_command(
    services: &Services,
    command: &QueuedCommand,
    response: String,
) -> io::Result<()> {
    finish(
        services,
        &CommandResponsePayload::success(command, response),
    )
    .await
}

/// Publishes the failure and removes the command from the queue.
pub async fn fail_command(
    services: &Services,
    command: &QueuedCommand,
    error: CommandError,
) -> io::Result<()> {
    warn!(request_id = %command.request_id, ?error, "command failed");
    finish(services, &CommandResponsePayload::failure(command, error)).await
}

/// Publishes before removing: a crash in between repeats the command rather
/// than losing its result.
async fn finish(services: &Services, result: &CommandResponsePayload) -> io::Result<()> {
    nats_publish_command_response(&services.jetstream, result).await?;
    services.command_queue.remove_front(&result.imei).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queued() -> QueuedCommand {
        QueuedCommand {
            imei: "123456789012345".to_string(),
            request_id: "req-1".to_string(),
            command: "getinfo".to_string(),
            timeout_ms: None,
            expires_at_ms: None,
            attempts: 0,
        }
    }

    #[test]
    fn rejects_only_expired_or_exhausted_commands() {
        let mut command = queued();
        command.attempts = MAX_COMMAND_ATTEMPTS - 1;
        assert_eq!(command.rejection(), None);

        command.attempts = MAX_COMMAND_ATTEMPTS;
        assert_eq!(command.rejection(), Some(CommandError::MaxAttempts));

        command.expires_at_ms = Some(0);
        assert_eq!(command.rejection(), Some(CommandError::Expired));
    }

    #[test]
    fn falls_back_to_the_default_response_timeout() {
        let mut command = queued();
        assert_eq!(command.response_timeout(), DEFAULT_COMMAND_TIMEOUT);

        command.timeout_ms = Some(5_000);
        assert_eq!(command.response_timeout(), Duration::from_secs(5));
    }
}
