//! Handles frames the device sends on its own: AVL data is parsed,
//! published and acked.

use std::io;

use tracing::{debug, error, warn};

use crate::{
    nats::nats_publish,
    units::teltonika::{
        Connection,
        codec12::parse_response_frame,
        data_parser::parse_avl_frame,
        errors::TeltonikaFrameError,
        framing::{IncomingFrame, classify_frame},
        utils::write_frame_ack,
    },
};

impl Connection<'_> {
    /// Handles a frame that arrived while no command was waiting for a
    /// response. Returns true for an AVL frame.
    pub(super) async fn handle_unsolicited_frame(&mut self, frame: Vec<u8>) -> io::Result<bool> {
        match classify_frame(&frame)? {
            IncomingFrame::Avl => {
                self.handle_avl_frame(frame).await?;
                Ok(true)
            }
            IncomingFrame::CommandResponse => {
                let response = parse_response_frame(&frame)?;
                debug!(%response, "ignoring unsolicited Codec12 response");
                Ok(false)
            }
            IncomingFrame::Unsupported(codec_id) => {
                warn!(
                    codec_id = format!("{codec_id:#x}"),
                    "ignoring unsupported codec"
                );
                Ok(false)
            }
        }
    }

    /// Parses, publishes and acks an AVL frame.
    pub(super) async fn handle_avl_frame(&mut self, frame: Vec<u8>) -> io::Result<()> {
        let data = match parse_avl_frame(&frame, &self.imei) {
            Ok(data) => data,
            Err(
                err @ TeltonikaFrameError::Discarded {
                    ack_record_count, ..
                },
            ) => {
                warn!(error = %err, "discarded frame");
                return write_frame_ack(&mut self.socket, ack_record_count).await;
            }
            Err(TeltonikaFrameError::Parse(err)) => {
                // Not acked, so the device will keep resending this frame.
                error!(error = %err, frame = %hex::encode(&frame), "failed to parse AVL frame");
                return Ok(());
            }
        };

        nats_publish(&self.services.jetstream, &data, &self.imei, self.make).await?;

        if let Err(err) = self.services.rfid_publisher.publish_scan(&data).await {
            error!(error = %err, "failed to publish RFID scan");
        }

        debug!(records = data.record_count, "frame ingested");

        write_frame_ack(&mut self.socket, data.record_count).await
    }
}
