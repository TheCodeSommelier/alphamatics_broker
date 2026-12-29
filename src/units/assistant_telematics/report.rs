//! Parses the data zone of `+RPT`/`-RPT` reports (ABT110 Tracker Protocol
//! R1.05, section 3.2.1). All integers are big-endian.
//!
//! The data zone is a fixed header followed by optional sections, each
//! present only when its bit is set in a mask. Sections appear in ascending
//! bit order. A set bit the protocol marks as reserved has no known length,
//! so the frame can't be parsed past it and is rejected.

use std::{collections::BTreeMap, io};

use serde::Serialize;

use crate::units::{assistant_telematics::framing::read_datetime, utils::Cur};

/// `<Data Mask>` bits (`AT@GCS`).
mod data {
    pub const MULTI_PACKET: u32 = 1 << 0;
    pub const NETWORK_TYPE: u32 = 1 << 1;
    pub const BATTERY: u32 = 1 << 2;
    pub const GNSS: u32 = 1 << 3;
    pub const CELL: u32 = 1 << 4;
    pub const NEIGHBOR_CELLS: u32 = 1 << 5;
    pub const UPGRADE: u32 = 1 << 7;
    pub const EVENT_DATA: u32 = 1 << 8;
    pub const BLE: u32 = 1 << 19;
    pub const UPGRADE_CONFIG: u32 = 1 << 22;

    pub const KNOWN: u32 = MULTI_PACKET
        | NETWORK_TYPE
        | BATTERY
        | GNSS
        | CELL
        | NEIGHBOR_CELLS
        | UPGRADE
        | EVENT_DATA
        | BLE
        | UPGRADE_CONFIG;
}

/// `<Event Data Mask>` bits (`AT@GCS`).
mod event {
    pub const IGNITION_MOTION: u32 = 1 << 2;
    pub const MILEAGE: u32 = 1 << 5;
    pub const GEO_STATUS: u32 = 1 << 7;
    pub const HOUR_METER: u32 = 1 << 10;
    pub const CERTIFICATE_DOWNLOAD: u32 = 1 << 14;
    pub const RF433: u32 = 1 << 16;
    pub const TEMPERATURE: u32 = 1 << 18;
    pub const FRONT_LIGHT: u32 = 1 << 19;
    pub const REAR_LIGHT: u32 = 1 << 20;

    pub const KNOWN: u32 = IGNITION_MOTION
        | MILEAGE
        | GEO_STATUS
        | HOUR_METER
        | CERTIFICATE_DOWNLOAD
        | RF433
        | TEMPERATURE
        | FRONT_LIGHT
        | REAR_LIGHT;
}

/// `<GNSS Info Mask>` bits; bits 0-8 are defined, in field order.
mod gnss {
    pub const FIX_TYPE: u16 = 1 << 0;
    pub const HDOP: u16 = 1 << 1;
    pub const SPEED: u16 = 1 << 2;
    pub const AZIMUTH: u16 = 1 << 3;
    pub const ALTITUDE: u16 = 1 << 4;
    pub const LATITUDE: u16 = 1 << 5;
    pub const LONGITUDE: u16 = 1 << 6;
    pub const UTC_TIME: u16 = 1 << 7;
    pub const SATELLITES: u16 = 1 << 8;

    pub const KNOWN: u16 = (1 << 9) - 1;
}

/// `<BLE Info Mask>` bits; bits 0-13 are defined, in field order.
mod ble {
    pub const BATTERY_VOLTAGE: u16 = 1 << 0;
    pub const TEMPERATURE: u16 = 1 << 1;
    pub const HUMIDITY: u16 = 1 << 2;
    pub const DOOR_STATE: u16 = 1 << 3;
    pub const LUMINOUS: u16 = 1 << 4;
    pub const FUEL: u16 = 1 << 5;
    pub const FUEL_FREQUENCY: u16 = 1 << 6;
    /// Custom1 to Custom6 are bits 7 to 12.
    pub const FIRST_CUSTOM_BIT: u16 = 7;
    pub const CUSTOM_COUNT: u16 = 6;
    pub const DISTANCE: u16 = 1 << 13;

    pub const KNOWN: u16 = (1 << 14) - 1;
}

/// A parsed report. Serialized as the `vendor_data` of its newest record,
/// which already carries the IMEI and the fix.
#[derive(Debug, Serialize)]
pub struct Report {
    #[serde(skip_serializing)]
    pub imei: String,
    /// True for `-RPT`: replayed from the device's buffer.
    pub historical: bool,
    pub serial_number: u16,
    /// When the device generated the report, epoch ms.
    pub generated_at: u64,
    pub device_id: u8,
    /// Major version in the high byte, minor in the low byte.
    pub protocol_version: u16,
    pub event_type: u8,
    pub event_state: u8,
    pub data_mask: u32,
    pub multi_packet: Option<MultiPacket>,
    /// 0 EGPRS, 3 CAT-1, 8 unknown.
    pub network_type: Option<u8>,
    pub battery: Option<Battery>,
    #[serde(skip_serializing)]
    pub gnss: Vec<GnssFix>,
    pub cell: Option<Cell>,
    pub neighbor_cells: Vec<Cell>,
    pub upgrade_code: Option<u8>,
    pub event_data: Option<EventData>,
    pub ble_sensors: Vec<BleSensor>,
    pub upgrade_config: Option<UpgradeConfig>,
}

#[derive(Debug, Serialize)]
pub struct MultiPacket {
    pub frame_count: u8,
    pub frame_id: u8,
}

#[derive(Debug, Serialize)]
pub struct Battery {
    pub voltage_mv: u16,
    pub level_percent: u8,
}

/// One GNSS fix; a report carries several when ignition is on.
#[derive(Debug, Default, Serialize)]
pub struct GnssFix {
    /// High nibble: how the fix was generated; low nibble: 0 none, 2 2D, 3 3D.
    pub fix_type: Option<u8>,
    pub hdop: Option<u8>,
    pub speed_kmh: Option<u16>,
    pub azimuth: Option<u16>,
    pub altitude_m: Option<i16>,
    /// Degrees × 10⁶.
    pub latitude: Option<i32>,
    /// Degrees × 10⁶.
    pub longitude: Option<i32>,
    /// Fix time, epoch ms.
    pub timestamp: Option<u64>,
    pub satellites: Option<Satellites>,
}

#[derive(Debug, Default, Serialize)]
pub struct Satellites {
    pub gps: Option<u8>,
    pub beidou: Option<u8>,
    pub galileo: Option<u8>,
    pub glonass: Option<u8>,
}

#[derive(Debug, Serialize)]
pub struct Cell {
    pub mcc: u16,
    pub mnc: u16,
    pub lac: u16,
    pub cell_id: u32,
    /// 0-31, 99 unknown.
    pub csq: u8,
}

#[derive(Debug, Default, Serialize)]
pub struct EventData {
    pub mask: u32,
    /// 0x11 off/rest, 0x12 off/motion, 0x13 tow, 0x21 on/rest, 0x22 on/motion.
    pub ignition_motion: Option<u8>,
    /// Hectometres.
    pub current_mileage_hm: Option<u16>,
    /// Hectometres.
    pub total_mileage_hm: Option<u32>,
    /// Bit n set: geofence n triggered.
    pub geo_status: Option<u32>,
    pub current_hour_meter: Option<HourMeter>,
    pub total_hour_meter: Option<HourMeter>,
    pub certificate_download: Option<CertificateDownload>,
    pub rf433: Option<Rf433>,
    /// 0.1 °C.
    pub temperature_decidegrees: Option<i16>,
    /// 0.1 lux.
    pub front_light_decilux: Option<u16>,
    /// 0.1 lux.
    pub rear_light_decilux: Option<u16>,
}

#[derive(Debug, Serialize)]
pub struct HourMeter {
    pub hours: u32,
    pub minutes: u8,
    pub seconds: u8,
}

#[derive(Debug, Serialize)]
pub struct CertificateDownload {
    pub server_protocol_type: u8,
    pub file_type: u8,
    pub download_code: u8,
}

#[derive(Debug, Serialize)]
pub struct Rf433 {
    pub on: bool,
    pub channel: u8,
}

#[derive(Debug, Default, Serialize)]
pub struct BleSensor {
    /// Hex, as sent.
    pub mac: String,
    pub rssi: i8,
    pub info_mask: u16,
    pub battery_voltage_mv: Option<u16>,
    /// 0.01 °C.
    pub temperature_centidegrees: Option<u16>,
    /// 0.01 %.
    pub humidity_centipercent: Option<u16>,
    pub door_open: Option<u8>,
    pub luminous: Option<u16>,
    pub fuel: Option<u16>,
    pub fuel_frequency: Option<u32>,
    /// Custom1-Custom6 by number, hex-encoded.
    pub custom: BTreeMap<u8, String>,
    pub distance_mm: Option<u16>,
}

#[derive(Debug, Serialize)]
pub struct UpgradeConfig {
    pub command_id: u16,
    pub code: u8,
    pub download_url: String,
}

/// The envelope fields a report carries alongside its data zone.
pub struct Envelope<'a> {
    pub imei: &'a str,
    pub historical: bool,
    pub serial_number: u16,
    pub generated_at: u64,
    pub device_id: u8,
}

pub fn parse_report(envelope: Envelope, data: &[u8]) -> io::Result<Report> {
    let mut cur = Cur::new(data);

    let protocol_version = cur.u16()?;
    let event_type = cur.u8()?;
    let event_state = cur.u8()?;
    let data_mask = cur.u32()?;
    check_known("data mask", data_mask.into(), data::KNOWN.into())?;

    let has = |bit: u32| data_mask & bit != 0;

    let multi_packet = has(data::MULTI_PACKET)
        .then(|| {
            Ok::<_, io::Error>(MultiPacket {
                frame_count: cur.u8()?,
                frame_id: cur.u8()?,
            })
        })
        .transpose()?;

    let network_type = has(data::NETWORK_TYPE).then(|| cur.u8()).transpose()?;

    let battery = has(data::BATTERY)
        .then(|| {
            Ok::<_, io::Error>(Battery {
                voltage_mv: cur.u16()?,
                level_percent: cur.u8()?,
            })
        })
        .transpose()?;

    let gnss = if has(data::GNSS) {
        read_gnss(&mut cur)?
    } else {
        Vec::new()
    };

    let cell = has(data::CELL).then(|| read_cell(&mut cur)).transpose()?;

    let neighbor_cells = if has(data::NEIGHBOR_CELLS) {
        let count = cur.u8()?;
        (0..count)
            .map(|_| read_cell(&mut cur))
            .collect::<io::Result<_>>()?
    } else {
        Vec::new()
    };

    let upgrade_code = has(data::UPGRADE)
        .then(|| {
            let code = cur.u8()?;
            cur.take(2)?; // reserved
            Ok::<_, io::Error>(code)
        })
        .transpose()?;

    let event_data = has(data::EVENT_DATA)
        .then(|| read_event_data(&mut cur))
        .transpose()?;

    let ble_sensors = if has(data::BLE) {
        let count = cur.u8()?;
        (0..count)
            .map(|_| read_ble_sensor(&mut cur))
            .collect::<io::Result<_>>()?
    } else {
        Vec::new()
    };

    let upgrade_config = has(data::UPGRADE_CONFIG)
        .then(|| read_upgrade_config(&mut cur))
        .transpose()?;

    if cur.remaining() != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} unparsed bytes after the last section", cur.remaining()),
        ));
    }

    Ok(Report {
        imei: envelope.imei.to_string(),
        historical: envelope.historical,
        serial_number: envelope.serial_number,
        generated_at: envelope.generated_at,
        device_id: envelope.device_id,
        protocol_version,
        event_type,
        event_state,
        data_mask,
        multi_packet,
        network_type,
        battery,
        gnss,
        cell,
        neighbor_cells,
        upgrade_code,
        event_data,
        ble_sensors,
        upgrade_config,
    })
}

/// Rejects mask bits the protocol reserves: their sections' lengths are
/// unknown, so nothing after them could be parsed.
fn check_known(name: &str, mask: u64, known: u64) -> io::Result<()> {
    let unknown = mask & !known;
    if unknown != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{name} has reserved bits set: {unknown:#x}"),
        ));
    }
    Ok(())
}

fn read_gnss(cur: &mut Cur) -> io::Result<Vec<GnssFix>> {
    let mask = cur.u16()?;
    check_known("GNSS info mask", mask.into(), gnss::KNOWN.into())?;
    let count = cur.u8()?;
    let has = |bit: u16| mask & bit != 0;

    (0..count)
        .map(|_| {
            Ok(GnssFix {
                fix_type: has(gnss::FIX_TYPE).then(|| cur.u8()).transpose()?,
                hdop: has(gnss::HDOP).then(|| cur.u8()).transpose()?,
                speed_kmh: has(gnss::SPEED).then(|| cur.u16()).transpose()?,
                azimuth: has(gnss::AZIMUTH).then(|| cur.u16()).transpose()?,
                altitude_m: has(gnss::ALTITUDE).then(|| cur.i16()).transpose()?,
                latitude: has(gnss::LATITUDE).then(|| cur.i32()).transpose()?,
                longitude: has(gnss::LONGITUDE).then(|| cur.i32()).transpose()?,
                timestamp: has(gnss::UTC_TIME)
                    .then(|| read_datetime(cur))
                    .transpose()?,
                satellites: has(gnss::SATELLITES)
                    .then(|| read_satellites(cur))
                    .transpose()?,
            })
        })
        .collect()
}

/// A mask (bit 0 GPS, 1 BeiDou, 2 Galileo, 3 GLONASS) followed by one count
/// per set bit.
fn read_satellites(cur: &mut Cur) -> io::Result<Satellites> {
    let mask = cur.u8()?;
    check_known("satellites number mask", mask.into(), 0x0F)?;
    let mut read = |bit: u8| (mask & (1 << bit) != 0).then(|| cur.u8()).transpose();

    Ok(Satellites {
        gps: read(0)?,
        beidou: read(1)?,
        galileo: read(2)?,
        glonass: read(3)?,
    })
}

fn read_cell(cur: &mut Cur) -> io::Result<Cell> {
    Ok(Cell {
        mcc: cur.u16()?,
        mnc: cur.u16()?,
        lac: cur.u16()?,
        cell_id: cur.u32()?,
        csq: cur.u8()?,
    })
}

fn read_event_data(cur: &mut Cur) -> io::Result<EventData> {
    let mask = cur.u32()?;
    check_known("event data mask", mask.into(), event::KNOWN.into())?;
    let has = |bit: u32| mask & bit != 0;

    let mut data = EventData {
        mask,
        ..Default::default()
    };

    if has(event::IGNITION_MOTION) {
        data.ignition_motion = Some(cur.u8()?);
    }
    if has(event::MILEAGE) {
        data.current_mileage_hm = Some(cur.u16()?);
        data.total_mileage_hm = Some(cur.u32()?);
    }
    if has(event::GEO_STATUS) {
        data.geo_status = Some(cur.u32()?);
    }
    if has(event::HOUR_METER) {
        // Current is HHMMSS in 3 bytes, total HHHHHHMMSS in 5: the hours
        // take the extra bytes.
        data.current_hour_meter = Some(read_hour_meter(cur, 1)?);
        data.total_hour_meter = Some(read_hour_meter(cur, 3)?);
    }
    if has(event::CERTIFICATE_DOWNLOAD) {
        data.certificate_download = Some(CertificateDownload {
            server_protocol_type: cur.u8()?,
            file_type: cur.u8()?,
            download_code: cur.u8()?,
        });
    }
    if has(event::RF433) {
        data.rf433 = Some(Rf433 {
            on: cur.u8()? != 0,
            channel: cur.u8()?,
        });
    }
    if has(event::TEMPERATURE) {
        data.temperature_decidegrees = Some(cur.i16()?);
    }
    if has(event::FRONT_LIGHT) {
        data.front_light_decilux = Some(cur.u16()?);
    }
    if has(event::REAR_LIGHT) {
        data.rear_light_decilux = Some(cur.u16()?);
    }

    Ok(data)
}

fn read_hour_meter(cur: &mut Cur, hour_bytes: usize) -> io::Result<HourMeter> {
    let hours = cur
        .take(hour_bytes)?
        .iter()
        .fold(0u32, |acc, &b| (acc << 8) | u32::from(b));

    Ok(HourMeter {
        hours,
        minutes: cur.u8()?,
        seconds: cur.u8()?,
    })
}

fn read_ble_sensor(cur: &mut Cur) -> io::Result<BleSensor> {
    let mac = hex::encode(cur.take(6)?);
    let rssi = cur.u8()? as i8;
    let mask = cur.u16()?;
    check_known("BLE info mask", mask.into(), ble::KNOWN.into())?;
    let has = |bit: u16| mask & bit != 0;

    let mut sensor = BleSensor {
        mac,
        rssi,
        info_mask: mask,
        ..Default::default()
    };

    if has(ble::BATTERY_VOLTAGE) {
        sensor.battery_voltage_mv = Some(cur.u16()?);
    }
    if has(ble::TEMPERATURE) {
        sensor.temperature_centidegrees = Some(cur.u16()?);
    }
    if has(ble::HUMIDITY) {
        sensor.humidity_centipercent = Some(cur.u16()?);
    }
    if has(ble::DOOR_STATE) {
        sensor.door_open = Some(cur.u8()?);
    }
    if has(ble::LUMINOUS) {
        sensor.luminous = Some(cur.u16()?);
    }
    if has(ble::FUEL) {
        sensor.fuel = Some(cur.u16()?);
    }
    if has(ble::FUEL_FREQUENCY) {
        sensor.fuel_frequency = Some(cur.u32()?);
    }
    for n in 0..ble::CUSTOM_COUNT {
        if has(1 << (ble::FIRST_CUSTOM_BIT + n)) {
            let len = cur.u8()?.into();
            sensor
                .custom
                .insert(n as u8 + 1, hex::encode(cur.take(len)?));
        }
    }
    if has(ble::DISTANCE) {
        sensor.distance_mm = Some(cur.u16()?);
    }

    Ok(sensor)
}

fn read_upgrade_config(cur: &mut Cur) -> io::Result<UpgradeConfig> {
    let command_id = cur.u16()?;
    let code = cur.u8()?;
    let url_len = cur.u8()?.into();
    let download_url = String::from_utf8_lossy(cur.take(url_len)?).into_owned();
    cur.take(4)?; // reserved

    Ok(UpgradeConfig {
        command_id,
        code,
        download_url,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope() -> Envelope<'static> {
        Envelope {
            imei: "862044065055811",
            historical: false,
            serial_number: 0x01F7,
            generated_at: 0,
            device_id: 0x30,
        }
    }

    /// Header for a regular report (event type 1, state 0) with `data_mask`.
    fn header(data_mask: u32) -> Vec<u8> {
        let mut data = vec![0x0B, 0x01, 0x01, 0x00];
        data.extend_from_slice(&data_mask.to_be_bytes());
        data
    }

    #[test]
    fn parses_battery_and_a_gnss_fix_using_the_documented_values() {
        let mut data = header(data::BATTERY | data::GNSS);
        data.extend_from_slice(&[0x10, 0x68, 87]); // 4200 mV, 87 %
        // Latitude, longitude and UTC time, one fix.
        data.extend_from_slice(&(gnss::LATITUDE | gnss::LONGITUDE | gnss::UTC_TIME).to_be_bytes());
        data.push(1);
        data.extend_from_slice(&[0x01, 0xDB, 0x88, 0x57]); // 31.164503
        data.extend_from_slice(&[0x07, 0x3C, 0x46, 0xFF]); // 121.390847
        data.extend_from_slice(&[0x07, 0xDB, 0x07, 0x0E, 0x08, 0x18, 0x0D]); // 2011-07-14 08:24:13

        let report = parse_report(envelope(), &data).unwrap();

        assert_eq!(report.protocol_version, 0x0B01);
        assert_eq!(report.event_type, 1);
        let battery = report.battery.unwrap();
        assert_eq!((battery.voltage_mv, battery.level_percent), (4200, 87));
        assert_eq!(report.gnss.len(), 1);
        let fix = &report.gnss[0];
        assert_eq!(fix.latitude, Some(31_164_503));
        assert_eq!(fix.longitude, Some(121_390_847));
        assert_eq!(fix.timestamp, Some(1_310_631_853_000));
        assert_eq!(fix.speed_kmh, None);
    }

    #[test]
    fn parses_event_data_and_a_ble_sensor() {
        let mut data = header(data::EVENT_DATA | data::BLE);
        data.extend_from_slice(&(event::IGNITION_MOTION | event::TEMPERATURE).to_be_bytes());
        data.push(0x22);
        data.extend_from_slice(&(-55i16).to_be_bytes()); // -5.5 °C
        data.push(1); // one sensor
        data.extend_from_slice(&[0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF]);
        data.push(0xC4); // -60 dBm
        data.extend_from_slice(&(ble::BATTERY_VOLTAGE | 1 << ble::FIRST_CUSTOM_BIT).to_be_bytes());
        data.extend_from_slice(&3000u16.to_be_bytes());
        data.extend_from_slice(&[2, 0xCA, 0xFE]); // Custom1

        let report = parse_report(envelope(), &data).unwrap();

        let event_data = report.event_data.unwrap();
        assert_eq!(event_data.ignition_motion, Some(0x22));
        assert_eq!(event_data.temperature_decidegrees, Some(-55));
        let sensor = &report.ble_sensors[0];
        assert_eq!(sensor.mac, "aabbccddeeff");
        assert_eq!(sensor.rssi, -60);
        assert_eq!(sensor.battery_voltage_mv, Some(3000));
        assert_eq!(sensor.custom.get(&1).map(String::as_str), Some("cafe"));
    }

    #[test]
    fn rejects_a_reserved_data_mask_bit() {
        let data = header(1 << 6);

        let err = parse_report(envelope(), &data).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn rejects_bytes_left_after_the_last_section() {
        let mut data = header(data::NETWORK_TYPE);
        data.extend_from_slice(&[3, 0xFF]);

        assert!(parse_report(envelope(), &data).is_err());
    }
}
