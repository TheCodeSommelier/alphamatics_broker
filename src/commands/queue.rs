//! The per-device command queue in Redis: a list of request ids per IMEI,
//! and one key per command holding its payload.

use std::{io, sync::Arc};

use redis::AsyncCommands;
use tokio::sync::Notify;

use crate::{
    commands::QueuedCommand,
    redis::{RedisClient, redis_connect},
};

#[derive(Clone)]
pub struct CommandQueue {
    redis: RedisClient,
    notify: Arc<Notify>,
}

impl CommandQueue {
    pub fn connect() -> io::Result<Self> {
        Ok(Self {
            redis: redis_connect()?,
            notify: Arc::new(Notify::new()),
        })
    }

    async fn connection(&self) -> io::Result<redis::aio::MultiplexedConnection> {
        self.redis
            .get_multiplexed_async_connection()
            .await
            .map_err(io::Error::other)
    }

    pub async fn enqueue(&self, command: QueuedCommand) -> io::Result<usize> {
        let mut redis = self.connection().await?;
        let payload_key = command_payload_key(&command.imei, &command.request_id);
        let queue_key = command_queue_key(&command.imei);
        let payload = serde_json::to_string(&command).map_err(io::Error::other)?;
        let _: () = redis::pipe()
            .atomic()
            .cmd("SET")
            .arg(&payload_key)
            .arg(payload)
            .ignore()
            .cmd("RPUSH")
            .arg(&queue_key)
            .arg(&command.request_id)
            .ignore()
            .query_async(&mut redis)
            .await
            .map_err(io::Error::other)?;
        let len: usize = redis.llen(&queue_key).await.map_err(io::Error::other)?;
        self.notify.notify_waiters();
        Ok(len)
    }

    pub async fn peek(&self, imei: &str) -> io::Result<Option<QueuedCommand>> {
        let mut redis = self.connection().await?;
        let queue_key = command_queue_key(imei);
        let req_id: Option<String> = redis
            .lindex(&queue_key, 0)
            .await
            .map_err(io::Error::other)?;
        let Some(req_id) = req_id else {
            return Ok(None);
        };
        let payload_key = command_payload_key(imei, &req_id);
        let payload: Option<String> = redis.get(&payload_key).await.map_err(io::Error::other)?;
        let payload = payload
            .map(|payload| serde_json::from_str(&payload).map_err(io::Error::other))
            .transpose()?;

        Ok(payload)
    }

    pub async fn remove_front(&self, imei: &str) -> io::Result<Option<QueuedCommand>> {
        let Some(command) = self.peek(imei).await? else {
            return Ok(None);
        };
        let mut redis = self.connection().await?;
        let queue_key = command_queue_key(imei);
        let payload_key = command_payload_key(imei, &command.request_id);
        let _: () = redis::pipe()
            .atomic()
            .cmd("LPOP")
            .arg(&queue_key)
            .ignore()
            .cmd("DEL")
            .arg(&payload_key)
            .ignore()
            .query_async(&mut redis)
            .await
            .map_err(io::Error::other)?;
        Ok(Some(command))
    }

    /// Persists an incremented attempt count before the command is sent, so a
    /// crash or disconnect mid-command still counts towards the limit.
    pub async fn record_attempt(&self, command: &QueuedCommand) -> io::Result<()> {
        let mut redis = self.connection().await?;
        let payload_key = command_payload_key(&command.imei, &command.request_id);
        let payload = serde_json::to_string(command).map_err(io::Error::other)?;
        // XX: don't resurrect a command that was removed in the meantime.
        let _: Option<String> = redis::cmd("SET")
            .arg(&payload_key)
            .arg(payload)
            .arg("XX")
            .query_async(&mut redis)
            .await
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub async fn has_pending(&self, imei: &str) -> io::Result<bool> {
        let mut redis = self.connection().await?;
        let len: usize = redis
            .llen(command_queue_key(imei))
            .await
            .map_err(io::Error::other)?;
        Ok(len > 0)
    }

    pub async fn wait_for_command(&self, imei: &str) -> io::Result<()> {
        while !self.has_pending(imei).await? {
            self.notify.notified().await;
        }

        Ok(())
    }
}

fn command_payload_key(imei: &str, req_id: &str) -> String {
    format!("command.{imei}.{req_id}")
}

fn command_queue_key(imei: &str) -> String {
    format!("command.queue.{imei}")
}
