use std::io;

use tokio::{io::AsyncReadExt, net::TcpStream, time::timeout};
use tracing::{Span, debug, error, info};

use crate::{
    db::UnitMake,
    units::{
        HANDSHAKE_TIMEOUT, Services, UnitRecheck,
        teltonika::{
            framing::try_extract_frame,
            utils::{read_imei, write_imei_handshake},
        },
    },
};

pub mod codec12;
mod commands;
pub mod data_parser;
pub mod errors;
mod framing;
mod ingest;
pub mod types;
pub mod utils;
pub mod validations;

/// Serves one Teltonika connection: reads the IMEI, accepts or rejects the
/// unit, then streams AVL data and delivers queued commands.
pub async fn listen(mut socket: TcpStream, services: &Services) -> io::Result<()> {
    let imei = timeout(HANDSHAKE_TIMEOUT, read_imei(&mut socket))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "timed out waiting for IMEI"))??;

    Span::current().record("imei", imei.as_str());

    // A lookup error closes the connection without accepting or rejecting the
    // device; it will reconnect and be checked again.
    let make = match services.units.get_unit_make(&imei).await {
        Ok(Some(make)) => make,
        Err(err) => {
            // Error, not warn: this blocks new units from connecting.
            error!(error = %err, "unit lookup failed, closing connection");
            return Ok(());
        }
        Ok(None) => {
            // Explicit protocol rejection; the device still retries later, so
            // a unit registered afterwards gets in on its next attempt.
            info!("unknown IMEI, rejecting");
            write_imei_handshake(&mut socket, false).await?;
            return Ok(());
        }
    };

    debug!(?make, "device connected");
    write_imei_handshake(&mut socket, true).await?;

    Connection {
        socket,
        acc: Vec::with_capacity(8192),
        imei,
        make,
        services,
        recheck: UnitRecheck::new(),
    }
    .run()
    .await
}

/// An accepted Teltonika connection.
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
    /// Reads frames until the device disconnects. Queued commands are sent
    /// once the device has delivered its first AVL frame, and whenever a new
    /// one is queued after that.
    async fn run(mut self) -> io::Result<()> {
        let services = self.services;
        let mut ready_for_commands = false;
        let mut buf = [0u8; 4096];

        loop {
            if ready_for_commands {
                self.deliver_commands().await?;
            }

            let n = tokio::select! {
                read = self.socket.read(&mut buf) => read?,
                wait = services.command_queue.wait_for_command(&self.imei), if ready_for_commands => {
                    wait?;
                    continue;
                }
            };

            if n == 0 {
                debug!("device disconnected");
                return Ok(());
            }

            if !self
                .recheck
                .still_registered(&services.units, &self.imei)
                .await
            {
                info!("unit no longer registered, closing connection");
                return Ok(());
            }

            self.acc.extend_from_slice(&buf[..n]);

            while let Some(frame) = try_extract_frame(&mut self.acc)? {
                if self.handle_unsolicited_frame(frame).await? {
                    ready_for_commands = true;
                }
            }
        }
    }
}
