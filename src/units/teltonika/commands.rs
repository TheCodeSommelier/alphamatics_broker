//! Delivers queued commands to the device over Codec12, one at a time.

use std::io;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{Duration, timeout},
};
use tracing::{info, warn};

use crate::{
    commands::{CommandError, CommandResponsePayload, MAX_COMMAND_ATTEMPTS, QueuedCommand},
    nats::nats_publish_command_response,
    units::teltonika::{
        Connection,
        codec12::{build_command_frame, parse_response_frame},
        framing::{IncomingFrame, classify_frame, try_extract_frame},
    },
};

/// Used when a queued command doesn't set its own `timeout_ms`.
const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

impl Connection<'_> {
    /// Sends queued commands one at a time until the queue is empty.
    pub(super) async fn deliver_commands(&mut self) -> io::Result<()> {
        let services = self.services;

        while let Some(mut command) = services.command_queue.peek(&self.imei).await? {
            let rejection = if command.is_expired() {
                Some(CommandError::Expired)
            } else if command.attempts >= MAX_COMMAND_ATTEMPTS {
                Some(CommandError::MaxAttempts)
            } else {
                None
            };

            if let Some(error) = rejection {
                self.fail_command(&command, error).await?;
                continue;
            }

            command.attempts += 1;
            services.command_queue.record_attempt(&command).await?;

            match self.execute_command(&command).await {
                Ok(Some(response)) => {
                    nats_publish_command_response(
                        &services.jetstream,
                        &CommandResponsePayload::success(&command, response),
                    )
                    .await?;
                    services.command_queue.remove_front(&self.imei).await?;
                }
                Ok(None) => {
                    self.fail_command(&command, CommandError::Timeout).await?;
                    // Codec12 responses carry no request id, so a late reply
                    // would be taken as the next command's response.
                    // Reconnect to start from a clean stream.
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("timed out waiting for response to {}", command.request_id),
                    ));
                }
                Err(err) => {
                    warn!(
                        request_id = %command.request_id,
                        attempt = command.attempts,
                        error = %err,
                        "command interrupted, left queued for retry"
                    );
                    return Err(err);
                }
            }
        }

        Ok(())
    }

    /// Sends one command and waits for its response. `Ok(None)` means the
    /// device didn't answer in time.
    async fn execute_command(&mut self, command: &QueuedCommand) -> io::Result<Option<String>> {
        let frame = build_command_frame(&command.command);
        self.socket.write_all(&frame).await?;
        self.socket.flush().await?;

        info!(
            request_id = %command.request_id,
            command = %command.command,
            attempt = command.attempts,
            "sent command"
        );

        let response_timeout = command
            .timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(DEFAULT_COMMAND_TIMEOUT);

        match timeout(response_timeout, self.wait_for_command_response()).await {
            Ok(response) => response.map(Some),
            Err(_) => Ok(None),
        }
    }

    /// Reads until a Codec12 response arrives. AVL frames that arrive first
    /// are ingested as usual.
    async fn wait_for_command_response(&mut self) -> io::Result<String> {
        let mut buf = [0u8; 4096];

        loop {
            while let Some(frame) = try_extract_frame(&mut self.acc)? {
                match classify_frame(&frame)? {
                    IncomingFrame::Avl => self.handle_avl_frame(frame).await?,
                    IncomingFrame::CommandResponse => return parse_response_frame(&frame),
                    IncomingFrame::Unsupported(codec_id) => {
                        warn!(
                            codec_id = format!("{codec_id:#x}"),
                            "ignoring unsupported codec"
                        );
                    }
                }
            }

            let n = self.socket.read(&mut buf).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "device disconnected while waiting for command response",
                ));
            }

            self.acc.extend_from_slice(&buf[..n]);
        }
    }

    async fn fail_command(&self, command: &QueuedCommand, error: CommandError) -> io::Result<()> {
        warn!(request_id = %command.request_id, ?error, "command failed");

        nats_publish_command_response(
            &self.services.jetstream,
            &CommandResponsePayload::failure(command, error),
        )
        .await?;
        self.services
            .command_queue
            .remove_front(&command.imei)
            .await?;
        Ok(())
    }
}
