use std::io;

use tracing::warn;

use crate::units::teltonika::utils::crc16_ibm;

/// Upper bound for a frame's data field. Real AVL packets are ~1-2 KB and
/// Codec12 responses are small; this only stops a bogus length header from
/// making us buffer gigabytes.
const MAX_FRAME_DATA_LEN: usize = 64 * 1024;

/// Pulls the next complete, CRC-valid frame out of `acc`. Frames failing the
/// CRC are dropped without an ack so the device retransmits them. A length
/// header over `MAX_FRAME_DATA_LEN` is an error that closes the connection.
pub(super) fn try_extract_frame(acc: &mut Vec<u8>) -> io::Result<Option<Vec<u8>>> {
    loop {
        if acc.len() < 8 {
            return Ok(None);
        }

        if acc[0..4] != [0, 0, 0, 0] {
            if let Some(pos) = acc.windows(4).position(|w| w == [0, 0, 0, 0]) {
                acc.drain(..pos);
            } else {
                acc.clear();
                return Ok(None);
            }
        }

        if acc.len() < 8 {
            return Ok(None);
        }

        let data_len = u32::from_be_bytes(acc[4..8].try_into().unwrap()) as usize;
        if data_len > MAX_FRAME_DATA_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("frame data length {data_len} exceeds {MAX_FRAME_DATA_LEN}"),
            ));
        }

        let frame_len = 8 + data_len + 4;
        if acc.len() < frame_len {
            return Ok(None);
        }

        let frame: Vec<u8> = acc.drain(..frame_len).collect();
        let expected_crc = u32::from_be_bytes(frame[8 + data_len..].try_into().unwrap());
        let actual_crc = crc16_ibm(&frame[8..8 + data_len]) as u32;

        if expected_crc == actual_crc {
            return Ok(Some(frame));
        }

        warn!(
            expected = format!("{expected_crc:#x}"),
            actual = format!("{actual_crc:#x}"),
            "dropping frame with CRC mismatch"
        );
    }
}

pub(super) fn classify_frame(frame: &[u8]) -> io::Result<IncomingFrame> {
    if frame.len() < 9 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "frame too short to classify",
        ));
    }

    Ok(match frame[8] {
        0x8E => IncomingFrame::Avl,
        0x0C => IncomingFrame::CommandResponse,
        codec_id => IncomingFrame::Unsupported(codec_id),
    })
}

/// What a frame carries, from its codec id.
pub(super) enum IncomingFrame {
    Avl,
    CommandResponse,
    Unsupported(u8),
}

#[cfg(test)]
mod tests {
    use super::{MAX_FRAME_DATA_LEN, try_extract_frame};

    // Codec12 getio response with a valid CRC.
    const VALID_FRAME: &str = "00000000000000370c01060000002f4449313a31204449323a30204449333a302041494e313a302041494e323a313639323420444f313a3020444f323a3101000066e3";

    fn valid_frame() -> Vec<u8> {
        hex::decode(VALID_FRAME).unwrap()
    }

    #[test]
    fn extracts_a_valid_frame_and_leaves_the_rest() {
        let mut acc = valid_frame();
        acc.extend_from_slice(&[0, 0]);

        assert_eq!(try_extract_frame(&mut acc).unwrap(), Some(valid_frame()));
        assert_eq!(acc, vec![0, 0]);
    }

    #[test]
    fn waits_for_a_partial_frame() {
        let frame = valid_frame();
        let mut acc = frame[..frame.len() - 1].to_vec();

        assert_eq!(try_extract_frame(&mut acc).unwrap(), None);
        assert_eq!(acc.len(), frame.len() - 1);
    }

    #[test]
    fn drops_a_frame_with_a_bad_crc_and_returns_the_next_one() {
        let mut corrupted = valid_frame();
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0xFF;

        let mut acc = corrupted;
        acc.extend_from_slice(&valid_frame());

        assert_eq!(try_extract_frame(&mut acc).unwrap(), Some(valid_frame()));
        assert!(acc.is_empty());
    }

    #[test]
    fn rejects_an_oversized_length_header() {
        let mut acc = vec![0, 0, 0, 0];
        acc.extend_from_slice(&((MAX_FRAME_DATA_LEN + 1) as u32).to_be_bytes());

        let err = try_extract_frame(&mut acc).unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}
