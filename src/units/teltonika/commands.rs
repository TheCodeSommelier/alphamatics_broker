//! Delivers queued commands to the device over Codec12, one at a time.

use std::io;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};
use tracing::{info, warn};

use crate::{
    commands::{
        CommandError, QueuedCommand,
        delivery::{complete_command, fail_command, next_command},
    },
    units::teltonika::{
        Connection,
        codec12::{build_command_frame, parse_response_frame},
        framing::{IncomingFrame, classify_frame, try_extract_frame},
    },
};

impl Connection<'_> {
    /// Sends queued commands one at a time until the queue is empty.
    pub(super) async fn deliver_commands(&mut self) -> io::Result<()> {
        let services = self.services;

        while let Some(command) = next_command(services, &self.imei).await? {
            match self.execute_command(&command).await {
                Ok(Some(response)) => {
                    complete_command(services, &command, response).await?;
                }
                Ok(None) => {
                    fail_command(services, &command, CommandError::Timeout).await?;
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

        match timeout(command.response_timeout(), self.wait_for_command_response()).await {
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
}
