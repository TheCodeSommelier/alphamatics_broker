//! Delivers queued commands to the device, one at a time (ABT110 Tracker
//! Protocol R1.05, sections 2, 3.4 and 3.5).
//!
//! `request` reads what a command asks for, `reply` recognises the answer.
//!
//! The backend builds the whole `AT@...#` text. It contains the device
//! password, so it must never be logged.

use std::io;

use tokio::{
    io::AsyncWriteExt,
    time::{Instant, timeout_at},
};
use tracing::{info, warn};

use crate::{
    commands::{
        CommandError, QueuedCommand,
        delivery::{complete_command, fail_command, next_command},
    },
    units::assistant_telematics::{
        Connection,
        commands::{
            reply::{Outcome, PendingReply},
            request::Request,
        },
        read_frame,
    },
};

mod reply;
mod request;

impl Connection<'_> {
    /// Sends queued commands one at a time until the queue is empty. Returns
    /// false if the device stopped answering: the rest of the queue should
    /// then wait until it is heard from again.
    pub(super) async fn deliver_commands(&mut self) -> io::Result<bool> {
        let services = self.services;

        while let Some(command) = next_command(services, &self.imei).await? {
            let Some(request) = Request::parse(&command.command) else {
                fail_command(services, &command, CommandError::Unsupported).await?;
                continue;
            };

            if command.attempts > 1 && !request.is_repeatable() {
                fail_command(services, &command, CommandError::Unconfirmed).await?;
                continue;
            }

            match self.execute_command(&command, request).await {
                Ok(Ok(response)) => complete_command(services, &command, response).await?,
                Ok(Err(error)) => {
                    fail_command(services, &command, error).await?;
                    if error == CommandError::Timeout {
                        return Ok(false);
                    }
                }
                Err(err) => {
                    warn!(
                        request_id = %command.request_id,
                        attempt = command.attempts,
                        error = %err,
                        "command interrupted, left queued"
                    );
                    return Err(err);
                }
            }
        }

        Ok(true)
    }

    /// Sends one command and waits for its outcome. Other frames that arrive
    /// meanwhile are handled as usual. The outer error means the connection
    /// failed.
    async fn execute_command(
        &mut self,
        command: &QueuedCommand,
        request: Request<'_>,
    ) -> io::Result<Outcome> {
        self.socket.write_all(command.command.as_bytes()).await?;
        self.socket.flush().await?;

        info!(
            request_id = %command.request_id,
            key = request.key,
            sub_command = request.sub_command,
            attempt = command.attempts,
            "sent command"
        );

        let deadline = Instant::now() + command.response_timeout();
        let mut pending = PendingReply::new(request);

        loop {
            // Only the read is timed: cancelling `handle_frame` could cut an
            // acknowledgement short and corrupt the stream.
            let Ok(frame) = timeout_at(deadline, read_frame(&mut self.socket, &mut self.acc)).await
            else {
                return Ok(pending.timed_out());
            };
            let frame = frame?.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "device disconnected while waiting for command response",
                )
            })?;

            self.check_imei(&frame)?;
            if let Some(outcome) = pending.accept(&frame) {
                // The command is settled even if the connection just died;
                // failing here would send it again.
                if let Err(err) = self.reply("SACK", frame.serial_number).await {
                    warn!(error = %err, "failed to acknowledge command reply");
                }
                return Ok(outcome);
            }
            self.handle_frame(frame).await?;
        }
    }
}
