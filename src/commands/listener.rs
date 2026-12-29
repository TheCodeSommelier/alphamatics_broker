//! Moves commands the backend publishes on NATS into the Redis queue.

use std::{
    io,
    time::{Duration, Instant},
};

use async_nats::jetstream::{
    AckKind, Context,
    consumer::{self, AckPolicy},
};
use futures_util::StreamExt;
use tokio::time::sleep;
use tracing::{error, info, warn};

use crate::{
    commands::{
        CommandQueue, QueuedCommand,
        types::{CommandPayload, now_ms},
    },
    config::aws::secrets_manager::var as config_var,
};

const DEFAULT_COMMAND_TTL_SECS: u64 = 24 * 60 * 60;

const LISTENER_MIN_BACKOFF: Duration = Duration::from_secs(1);
const LISTENER_MAX_BACKOFF: Duration = Duration::from_secs(30);
/// A listener that ran this long before failing is considered to have been
/// healthy, so the next restart starts from the minimum backoff again.
const LISTENER_HEALTHY_AFTER: Duration = Duration::from_secs(60);

/// Keeps the command listener running for the life of the process. Without
/// this, a NATS hiccup would silently stop command delivery while telemetry
/// kept flowing.
pub async fn supervise_command_listener(jetstream: Context, command_queue: CommandQueue) {
    let mut backoff = LISTENER_MIN_BACKOFF;

    loop {
        let started = Instant::now();
        let result = run_command_listener(jetstream.clone(), command_queue.clone()).await;

        if started.elapsed() >= LISTENER_HEALTHY_AFTER {
            backoff = LISTENER_MIN_BACKOFF;
        }

        match result {
            Ok(()) => warn!(retry_in = ?backoff, "command listener exited, restarting"),
            Err(err) => {
                error!(error = %err, retry_in = ?backoff, "command listener failed, restarting")
            }
        }

        sleep(backoff).await;
        backoff = (backoff * 2).min(LISTENER_MAX_BACKOFF);
    }
}

async fn run_command_listener(jetstream: Context, command_queue: CommandQueue) -> io::Result<()> {
    let subject = command_subject();
    let stream_name = config_var("NATS_COMMAND_STREAM").unwrap_or("COMMANDS".to_string());
    let consumer_name =
        config_var("NATS_COMMAND_CONSUMER").unwrap_or("broker_commands".to_string());
    let stream = jetstream
        .get_stream(stream_name)
        .await
        .map_err(io::Error::other)?;
    let consumer = stream
        .create_consumer(consumer::pull::Config {
            durable_name: Some(consumer_name.clone()),
            filter_subject: subject.clone(),
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(30),
            max_deliver: 5,
            ..Default::default()
        })
        .await
        .map_err(io::Error::other)?;
    let mut messages = consumer.messages().await.map_err(io::Error::other)?;

    info!(%subject, consumer = %consumer_name, "command listener subscribed");

    while let Some(message) = messages.next().await {
        let message = message.map_err(io::Error::other)?;

        match handle_message(&command_queue, message.subject.as_str(), &message.payload).await {
            Ok(()) => message.ack().await.map_err(io::Error::other)?,
            // A malformed message will never succeed, so don't redeliver it.
            Err(err) if err.kind() == io::ErrorKind::InvalidInput => {
                error!(subject = %message.subject, error = %err, "rejecting invalid command message");
                message
                    .ack_with(AckKind::Term)
                    .await
                    .map_err(io::Error::other)?;
            }
            // Left unacked: JetStream redelivers after ack_wait, up to max_deliver.
            Err(err) => {
                warn!(subject = %message.subject, error = %err, "failed to queue command, will be redelivered")
            }
        }
    }

    Err(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        format!("command consumer closed for {subject}"),
    ))
}

async fn handle_message(
    command_queue: &CommandQueue,
    subject: &str,
    payload: &[u8],
) -> io::Result<()> {
    let imei = parse_subject(subject)?;
    let payload: CommandPayload = serde_json::from_slice(payload)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;

    let expires_at_ms = payload
        .expires_at_ms
        .unwrap_or_else(|| now_ms().saturating_add(command_ttl().as_millis() as u64));

    let queued_command = QueuedCommand {
        imei,
        request_id: payload.request_id,
        command: payload.command,
        timeout_ms: payload.timeout_ms,
        expires_at_ms: Some(expires_at_ms),
        attempts: 0,
    };

    let queue_len = command_queue.enqueue(queued_command.clone()).await?;

    info!(
        request_id = %queued_command.request_id,
        imei = %queued_command.imei,
        queue_len,
        "command queued"
    );

    Ok(())
}

fn parse_subject(subject: &str) -> io::Result<String> {
    let imei = match subject.split('.').collect::<Vec<_>>().as_slice() {
        ["command", imei] => *imei,
        ["units", "command", imei] => *imei,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unexpected command subject: {subject}"),
            ));
        }
    };

    if !imei.chars().all(|c| c.is_ascii_digit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid imei in subject: {imei}"),
        ));
    }

    Ok(imei.to_string())
}

fn command_subject() -> String {
    config_var("NATS_COMMAND_SUBJECT")
        .or_else(|_| config_var("NATS_SUBJECT_COMMANDS"))
        .unwrap_or("units.command.*".to_string())
}

fn command_ttl() -> Duration {
    let secs = config_var("COMMAND_TTL_SECS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(DEFAULT_COMMAND_TTL_SECS);
    Duration::from_secs(secs)
}

#[cfg(test)]
mod tests {
    use super::{command_subject, parse_subject};

    #[test]
    fn parses_command_subject() {
        let imei = parse_subject("units.command.123456789012345").unwrap();

        assert_eq!(imei, "123456789012345");
    }

    #[test]
    fn parses_legacy_units_command_subject() {
        let imei = parse_subject("units.command.123456789012345").unwrap();

        assert_eq!(imei, "123456789012345");
    }

    #[test]
    fn rejects_unknown_subject_prefix() {
        let err = parse_subject("units.avl.123456789012345").unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn falls_back_to_units_command_subject() {
        assert_eq!(command_subject(), "units.command.*");
    }
}
