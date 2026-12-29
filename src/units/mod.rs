use std::{fmt, io, time::Duration};

use async_nats::jetstream::Context;
use tokio::{net::TcpStream, time::Instant};
use tracing::warn;

use crate::{commands::CommandQueue, db::UnitCache, rfid::RfidEnrollmentPublisher};

pub mod assistant_telematics;
pub mod teltonika;
pub mod utils;

/// A device must identify itself this soon after connecting. Also bounds NLB
/// health checks and port scanners that connect and never speak.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How often an open connection checks that its unit still exists. Devices
/// can stay connected for days, so without this a deleted unit would keep
/// streaming until it happened to reconnect.
const UNIT_RECHECK_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Rate-limits the "is this unit still registered" check on a connection.
/// Between checks it costs one clock read per socket read.
pub struct UnitRecheck {
    last: Instant,
}

impl UnitRecheck {
    pub fn new() -> Self {
        Self {
            last: Instant::now(),
        }
    }

    /// False only when the unit is confirmed gone. A cache miss is confirmed
    /// against the database, so a unit added since the last refresh isn't
    /// cut off. If the database can't be reached the connection is kept.
    pub async fn still_registered(&mut self, units: &UnitCache, imei: &str) -> bool {
        if self.last.elapsed() < UNIT_RECHECK_INTERVAL {
            return true;
        }
        self.last = Instant::now();

        match units.get_unit_make(imei).await {
            Ok(make) => make.is_some(),
            Err(err) => {
                warn!(error = %err, "unit recheck failed, keeping connection");
                true
            }
        }
    }
}

/// Shared handles every protocol handler needs. Cheap to clone: each field
/// is a handle to a shared pool or client.
#[derive(Clone)]
pub struct Services {
    pub units: UnitCache,
    pub jetstream: Context,
    pub command_queue: CommandQueue,
    pub rfid_publisher: RfidEnrollmentPublisher,
}

/// A wire protocol the broker serves, each on its own listener. The protocol
/// has to be known before the first byte is read, because identifying the
/// device (reading its IMEI) is itself protocol-specific.
#[derive(Debug, Clone, Copy)]
pub enum Protocol {
    Teltonika,
    AssistantTelematics,
}

impl Protocol {
    /// Runs the whole connection: handshake, unit check and data loop.
    pub async fn serve(self, socket: TcpStream, services: &Services) -> io::Result<()> {
        match self {
            Protocol::Teltonika => teltonika::listen(socket, services).await,
            Protocol::AssistantTelematics => assistant_telematics::listen(socket, services).await,
        }
    }
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Protocol::Teltonika => "teltonika",
            Protocol::AssistantTelematics => "assistant_telematics",
        })
    }
}
