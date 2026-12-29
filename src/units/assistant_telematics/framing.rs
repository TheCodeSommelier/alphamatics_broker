//! Splits the byte stream into frames (ABT110 Tracker Protocol R1.05,
//! section 3.1). Every upstream frame has the same envelope:
//!
//! | head | length | IMEI | device ID | data     | generated time | SN | tail |
//! | 5    | 2      | 8    | 1         | variable | 7              | 2  | `#`  |
//!
//! `length` counts the whole frame, head to tail. The data zone of binary
//! frames can contain `#`, so frames are cut by length, never by the tail.

use std::io;

use tracing::warn;

use crate::units::utils::Cur;

const HEAD_LEN: usize = 5;
/// Envelope bytes around the data zone.
const ENVELOPE_LEN: usize = HEAD_LEN + 2 + 8 + 1 + 7 + 2 + 1;
const TAIL: u8 = b'#';

/// One upstream frame, envelope parsed, data zone left raw.
#[derive(Debug)]
pub(super) struct Frame {
    /// E.g. `+RPT:`; `-` instead of `+` marks a report replayed from the
    /// device's buffer.
    pub head: [u8; HEAD_LEN],
    pub imei: String,
    pub device_id: u8,
    pub data: Vec<u8>,
    /// When the device generated the frame, epoch ms (UTC).
    pub generated_at: u64,
    pub serial_number: u16,
    /// The whole frame, for logging frames that fail to parse.
    pub raw: Vec<u8>,
}

impl Frame {
    /// The head without its `+`/`-` sign and `:`, e.g. `RPT`.
    pub fn kind(&self) -> &[u8] {
        &self.head[1..HEAD_LEN - 1]
    }

    /// True for `-RPT`/`-BMR`: sent from the buffer, not real time.
    pub fn is_historical(&self) -> bool {
        self.head[0] == b'-'
    }

    fn parse(raw: Vec<u8>) -> io::Result<Self> {
        let mut cur = Cur::new(&raw);
        let head = cur.take(HEAD_LEN)?.try_into().unwrap();
        cur.u16()?; // length, already checked by the caller
        let imei = decode_imei(cur.take(8)?)?;
        let device_id = cur.u8()?;
        let data = cur.take(raw.len() - ENVELOPE_LEN)?.to_vec();
        let generated_at = read_datetime(&mut cur)?;
        let serial_number = cur.u16()?;

        Ok(Self {
            head,
            imei,
            device_id,
            data,
            generated_at,
            serial_number,
            raw,
        })
    }
}

/// Pulls the next complete frame out of `acc`. Bytes that can't start a
/// frame are skipped, so the stream resynchronises after garbage.
pub(super) fn try_extract_frame(acc: &mut Vec<u8>) -> io::Result<Option<Frame>> {
    loop {
        match acc.iter().position(|&b| b == b'+' || b == b'-') {
            Some(start) => {
                acc.drain(..start);
            }
            None => {
                acc.clear();
                return Ok(None);
            }
        }

        if acc.len() < HEAD_LEN + 2 {
            return Ok(None);
        }

        if !is_head(&acc[..HEAD_LEN]) {
            acc.drain(..1);
            continue;
        }

        let len = u16::from_be_bytes([acc[HEAD_LEN], acc[HEAD_LEN + 1]]) as usize;
        if len < ENVELOPE_LEN {
            warn!(len, "skipping frame with impossible length");
            acc.drain(..1);
            continue;
        }

        if acc.len() < len {
            return Ok(None);
        }

        if acc[len - 1] != TAIL {
            warn!(len, "skipping frame without its tail");
            acc.drain(..1);
            continue;
        }

        let raw: Vec<u8> = acc.drain(..len).collect();
        match Frame::parse(raw) {
            Ok(frame) => return Ok(Some(frame)),
            Err(err) => warn!(error = %err, "skipping frame with invalid envelope"),
        }
    }
}

/// `+XXX:` or `-XXX:` with an uppercase command name.
fn is_head(bytes: &[u8]) -> bool {
    matches!(bytes[0], b'+' | b'-')
        && bytes[1..HEAD_LEN - 1].iter().all(u8::is_ascii_uppercase)
        && bytes[HEAD_LEN - 1] == b':'
}

/// The 15-digit IMEI is packed two digits per byte, each pair as a binary
/// integer; the last byte holds the 15th digit alone.
/// E.g. `0D 39 5A 18 44 0B 16 05` is `135790246811225`.
fn decode_imei(bytes: &[u8]) -> io::Result<String> {
    let (last, pairs) = bytes.split_last().expect("IMEI is 8 bytes");
    if pairs.iter().any(|&b| b > 99) || *last > 9 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid IMEI bytes {}", hex::encode(bytes)),
        ));
    }

    let mut imei: String = pairs.iter().map(|b| format!("{b:02}")).collect();
    imei.push(char::from(b'0' + last));
    Ok(imei)
}

/// Reads a 7-byte UTC date-time (year as u16, then month, day, hour,
/// minute, second) and returns epoch ms.
pub(super) fn read_datetime(cur: &mut Cur) -> io::Result<u64> {
    let year = cur.u16()?;
    let [month, day, hour, minute, second] = cur.take(5)?.try_into().unwrap();

    if !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid date-time {year}-{month}-{day} {hour}:{minute}:{second}"),
        ));
    }

    let days = days_from_civil(year.into(), month.into(), day.into());
    let seconds =
        days * 86_400 + u64::from(hour) * 3_600 + u64::from(minute) * 60 + u64::from(second);
    Ok(seconds * 1_000)
}

/// Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's
/// `days_from_civil`), for years from 1970.
fn days_from_civil(year: u64, month: u64, day: u64) -> u64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year / 400;
    let year_of_era = year - era * 400;
    let month_from_march = (month + 9) % 12;
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `+ACK` example from section 3.4.1 of the protocol document.
    const ACK_EXAMPLE: &str = "2b41434b3a002656142c063237510110\
                               4343532c303130312c2c302c07e70818090d0e050123";

    fn ack_example() -> Vec<u8> {
        hex::decode(ACK_EXAMPLE).unwrap()
    }

    #[test]
    fn parses_the_documented_ack_frame() {
        let mut acc = ack_example();

        let frame = try_extract_frame(&mut acc).unwrap().unwrap();

        assert_eq!(&frame.head, b"+ACK:");
        assert_eq!(frame.kind(), b"ACK");
        assert!(!frame.is_historical());
        assert_eq!(frame.imei, "862044065055811");
        assert_eq!(frame.device_id, 0x10);
        assert_eq!(frame.data, b"CCS,0101,,0,");
        // 2023-08-24 09:13:14 UTC
        assert_eq!(frame.generated_at, 1_692_868_394_000);
        assert_eq!(frame.serial_number, 0x0501);
        assert!(acc.is_empty());
    }

    #[test]
    fn waits_for_a_partial_frame() {
        let frame = ack_example();
        let mut acc = frame[..frame.len() - 1].to_vec();

        assert!(try_extract_frame(&mut acc).unwrap().is_none());
        assert_eq!(acc.len(), frame.len() - 1);
    }

    #[test]
    fn skips_garbage_before_a_frame() {
        let mut acc = b"+-garbage+X".to_vec();
        acc.extend_from_slice(&ack_example());

        let frame = try_extract_frame(&mut acc).unwrap().unwrap();

        assert_eq!(frame.serial_number, 0x0501);
        assert!(acc.is_empty());
    }

    #[test]
    fn a_hash_inside_the_data_does_not_end_the_frame() {
        let mut frame = ack_example();
        frame[16] = TAIL;
        let mut acc = frame.clone();

        let parsed = try_extract_frame(&mut acc).unwrap().unwrap();

        assert_eq!(parsed.data[0], TAIL);
        assert!(acc.is_empty());
    }

    #[test]
    fn decodes_the_documented_imei_example() {
        let bytes = [0x0D, 0x39, 0x5A, 0x18, 0x44, 0x0B, 0x16, 0x05];

        assert_eq!(decode_imei(&bytes).unwrap(), "135790246811225");
    }

    #[test]
    fn decodes_the_documented_utc_time_example() {
        let bytes = [0x07, 0xDB, 0x07, 0x0E, 0x08, 0x18, 0x0D];

        // 2011-07-14 08:24:13 UTC
        assert_eq!(
            read_datetime(&mut Cur::new(&bytes)).unwrap(),
            1_310_631_853_000
        );
    }
}
