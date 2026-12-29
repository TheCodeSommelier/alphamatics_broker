//! Assistant Telematics trackers (ABT110), per "ABT110 Tracker Protocol"
//! R1.05, section 3.
//!
//! There is no login message: every frame carries the IMEI, so the first
//! frame identifies the device. There is also no rejection message, so an
//! unknown device is simply disconnected.

use std::io;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tracing::{Span, debug, error, info, warn};

use crate::{
    db::UnitMake,
    nats::nats_publish,
    units::{
        HANDSHAKE_TIMEOUT, Services, UnitRecheck,
        assistant_telematics::{
            framing::{Frame, try_extract_frame},
            report::{Envelope, parse_report},
        },
    },
};

mod commands;
mod framing;
mod record;
mod report;

/// Serves one connection: identifies the device from its first frame, then
/// acknowledges and publishes its reports and delivers queued commands.
pub async fn listen(mut socket: TcpStream, services: &Services) -> io::Result<()> {
    let mut acc = Vec::with_capacity(4096);

    let first = timeout(HANDSHAKE_TIMEOUT, read_frame(&mut socket, &mut acc))
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "timed out waiting for first frame")
        })??;
    
    let Some(first) = first else {
        debug!("device disconnected before sending a frame");
        return Ok(());
    };

    let imei = first.imei.clone();
    Span::current().record("imei", imei.as_str());

    // A lookup error closes the connection; the device reconnects and is
    // checked again.
    let make = match services.units.get_unit_make(&imei).await {
        Ok(Some(make)) => make,
        Err(err) => {
            // Error, not warn: this blocks new units from connecting.
            error!(error = %err, "unit lookup failed, closing connection");
            return Ok(());
        }
        Ok(None) => {
            info!("unknown IMEI, closing connection");
            return Ok(());
        }
    };

    debug!(?make, "device connected");

    let mut connection = Connection {
        socket,
        acc,
        imei,
        make,
        services,
        recheck: UnitRecheck::new(),
    };
    connection.handle_frame(first).await?;
    connection.run().await
}

/// An identified Assistant Telematics connection.
struct Connection<'a> {
    socket: TcpStream,
    /// Bytes read but not yet extracted as a complete frame.
    acc: Vec<u8>,
    imei: String,
    make: UnitMake,
    services: &'a Services,
    recheck: UnitRecheck,
}

impl Connection<'_> {
    /// Handles frames until the device disconnects. Queued commands are sent
    /// as soon as they arrive, except after one timed out: then the next
    /// waits until the device is heard from again.
    async fn run(mut self) -> io::Result<()> {
        let services = self.services;
        let mut ready_for_commands = true;

        loop {
            if ready_for_commands {
                ready_for_commands = self.deliver_commands().await?;
            }

            // `read_frame` keeps partial frames in `acc`, so it is safe to
            // cancel when a command arrives.
            let frame = tokio::select! {
                frame = read_frame(&mut self.socket, &mut self.acc) => frame?,
                wait = services.command_queue.wait_for_command(&self.imei), if ready_for_commands => {
                    wait?;
                    continue;
                }
            };
            let Some(frame) = frame else {
                debug!("device disconnected");
                return Ok(());
            };

            if !self
                .recheck
                .still_registered(&self.services.units, &self.imei)
                .await
            {
                info!("unit no longer registered, closing connection");
                return Ok(());
            }

            self.handle_frame(frame).await?;
            ready_for_commands = true;
        }
    }

    fn check_imei(&self, frame: &Frame) -> io::Result<()> {
        if frame.imei != self.imei {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("frame from IMEI {} on this connection", frame.imei),
            ));
        }
        Ok(())
    }

    async fn handle_frame(&mut self, frame: Frame) -> io::Result<()> {
        self.check_imei(&frame)?;

        match frame.kind() {
            b"RPT" => self.handle_report(frame).await,
            b"HBD" => {
                debug!(serial_number = frame.serial_number, "heartbeat");
                self.reply("SHBD", frame.serial_number).await
            }
            // Device management data for the vendor's own server. Acked so
            // the device doesn't keep it buffered and resend it.
            b"BMR" => {
                debug!(
                    serial_number = frame.serial_number,
                    "ignoring device management report"
                );
                self.reply("SACK", frame.serial_number).await
            }
            // Command replies that don't settle a command: one part of
            // several, or late or resent. Acked, or the device sends them
            // again. Their data can contain credentials, so it isn't logged.
            kind => {
                debug!(
                    kind = %String::from_utf8_lossy(kind),
                    serial_number = frame.serial_number,
                    "acknowledging command reply"
                );
                self.reply("SACK", frame.serial_number).await
            }
        }
    }

    /// Publishes a report's positions and acks it. A report that fails to
    /// parse is not acked, so the device keeps it buffered and resends it.
    /// One without a usable position is acked but not published, because AVL
    /// records can't be stored without coordinates.
    async fn handle_report(&mut self, frame: Frame) -> io::Result<()> {
        let envelope = Envelope {
            imei: &frame.imei,
            historical: frame.is_historical(),
            serial_number: frame.serial_number,
            generated_at: frame.generated_at,
            device_id: frame.device_id,
        };

        let report = match parse_report(envelope, &frame.data) {
            Ok(report) => report,
            Err(err) => {
                error!(error = %err, frame = %hex::encode(&frame.raw), "failed to parse report");
                return Ok(());
            }
        };

        let record_frame = report.to_record_frame();
        if record_frame.records.is_empty() {
            info!(
                serial_number = report.serial_number,
                fixes = report.gnss.len(),
                "report has no usable position, not publishing"
            );
            return self.reply("SACK", report.serial_number).await;
        }

        nats_publish(
            &self.services.jetstream,
            &record_frame,
            &self.imei,
            self.make,
        )
        .await?;
        debug!(
            serial_number = report.serial_number,
            fixes = report.gnss.len(),
            records = record_frame.record_count,
            historical = report.historical,
            "report ingested"
        );

        self.reply("SACK", report.serial_number).await
    }

    /// Sends `+SACK:01F7#`-style replies.
    async fn reply(&mut self, head: &str, serial_number: u16) -> io::Result<()> {
        let reply = format!("+{head}:{serial_number:04X}#");
        self.socket.write_all(reply.as_bytes()).await?;
        self.socket.flush().await
    }
}

/// Reads until a complete frame is available. `None` means the device
/// disconnected.
async fn read_frame(socket: &mut TcpStream, acc: &mut Vec<u8>) -> io::Result<Option<Frame>> {
    loop {
        if let Some(frame) = try_extract_frame(acc)? {
            return Ok(Some(frame));
        }

        if socket.read_buf(acc).await? == 0 {
            if !acc.is_empty() {
                warn!(bytes = acc.len(), "device disconnected mid-frame");
            }

            return Ok(None);
        }
    }
}