//! Commands from the backend to a device, whatever its protocol:
//!
//! 1. `listener` takes them from NATS and puts them in the queue.
//! 2. `queue` keeps them in Redis, in order, per device.
//! 3. `delivery` gives a connection its next command and reports the result.
//!
//! Writing a command to the socket and recognising the reply is done by each
//! protocol, in `units::<protocol>::commands`.

pub mod delivery;
mod listener;
mod queue;
mod types;

pub use listener::supervise_command_listener;
pub use queue::CommandQueue;
pub use types::{CommandError, CommandResponsePayload, QueuedCommand};
