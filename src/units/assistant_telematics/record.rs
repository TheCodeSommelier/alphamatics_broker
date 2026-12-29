//! Converts a report into the record format every unit is published in: the
//! same `records` structure Teltonika frames use, one record per GNSS fix.
//! Whatever has no field there is kept in `vendor_data`.

use serde::Serialize;

use crate::units::{
    assistant_telematics::report::{GnssFix, Report, Satellites},
    teltonika::types::{GpsElementBlock, IoElementBlock},
};

/// Reports use degrees × 10⁶, records degrees × 10⁷.
const COORDINATE_FACTOR: i32 = 10;
const MAX_LATITUDE: i32 = 90_000_000;
const MAX_LONGITUDE: i32 = 180_000_000;

#[derive(Debug, Serialize)]
pub struct RecordFrame<'a> {
    pub imei: &'a str,
    pub record_count: usize,
    pub records: Vec<Record<'a>>,
}

#[derive(Debug, Serialize)]
pub struct Record<'a> {
    pub timestamp: u64, // epoch ms
    /// Always 0: these reports have no priority.
    pub priority: u8,
    pub gps_element: GpsElementBlock,
    /// Always empty: these reports have no AVL IDs.
    pub io_element: IoElementBlock,
    /// `None` when the device didn't report it.
    pub ignition: Option<bool>,
    pub movement: Option<bool>,
    pub vendor_data: VendorData<'a>,
}

#[derive(Debug, Serialize)]
pub struct VendorData<'a> {
    /// The fix as reported, including fields that were missing.
    pub fix: &'a GnssFix,
    /// Everything else in the report. Only on its newest record, so mileage
    /// and events aren't duplicated across fixes.
    pub report: Option<&'a Report>,
}

impl Report {
    /// Fixes without a usable position are left out, so a report can end up
    /// with no records at all.
    pub fn to_record_frame(&self) -> RecordFrame<'_> {
        let (ignition, movement) = self
            .event_data
            .as_ref()
            .and_then(|event| event.ignition_motion)
            .map_or((None, None), decode_ignition_motion);

        let mut records: Vec<_> = self
            .gnss
            .iter()
            .filter_map(|fix| {
                let (latitude, longitude) = position(fix)?;
                Some(Record {
                    timestamp: fix.timestamp.unwrap_or(self.generated_at),
                    priority: 0,
                    gps_element: GpsElementBlock {
                        longitude,
                        latitude,
                        altitude: fix.altitude_m.unwrap_or(0),
                        angle: fix.azimuth.unwrap_or(0),
                        satellites: fix.satellites.as_ref().map_or(0, total_satellites),
                        speed: fix.speed_kmh.unwrap_or(0),
                    },
                    io_element: IoElementBlock::default(),
                    ignition,
                    movement,
                    vendor_data: VendorData { fix, report: None },
                })
            })
            .collect();

        if let Some(newest) = records.iter_mut().max_by_key(|record| record.timestamp) {
            newest.vendor_data.report = Some(self);
        }

        RecordFrame {
            imei: &self.imei,
            record_count: records.len(),
            records,
        }
    }
}

/// Latitude and longitude in degrees × 10⁷, or `None` if the fix has no
/// valid position.
fn position(fix: &GnssFix) -> Option<(i32, i32)> {
    // The low nibble is 0 when there was no fix.
    if fix.fix_type.is_some_and(|fix_type| fix_type & 0x0F == 0) {
        return None;
    }

    let (latitude, longitude) = (fix.latitude?, fix.longitude?);
    let valid = (-MAX_LATITUDE..=MAX_LATITUDE).contains(&latitude)
        && (-MAX_LONGITUDE..=MAX_LONGITUDE).contains(&longitude)
        && (latitude, longitude) != (0, 0);

    valid.then(|| (latitude * COORDINATE_FACTOR, longitude * COORDINATE_FACTOR))
}

fn total_satellites(satellites: &Satellites) -> u8 {
    [
        satellites.gps,
        satellites.beidou,
        satellites.galileo,
        satellites.glonass,
    ]
    .into_iter()
    .flatten()
    .fold(0, u8::saturating_add)
}

/// `(ignition, movement)` for an ignition/motion state.
fn decode_ignition_motion(state: u8) -> (Option<bool>, Option<bool>) {
    match state {
        0x11 => (Some(false), Some(false)),
        // 0x13 is towing: moving with the ignition off.
        0x12 | 0x13 => (Some(false), Some(true)),
        0x21 => (Some(true), Some(false)),
        0x22 => (Some(true), Some(true)),
        _ => (None, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::units::assistant_telematics::report::{Envelope, EventData, parse_report};

    const GENERATED_AT: u64 = 1_798_540_000_000;

    fn report(gnss: Vec<GnssFix>, ignition_motion: Option<u8>) -> Report {
        let envelope = Envelope {
            imei: "862044065055811",
            historical: false,
            serial_number: 0x01F7,
            generated_at: GENERATED_AT,
            device_id: 0x30,
        };
        // A header with an empty data mask.
        let mut report = parse_report(envelope, &[0x0B, 0x01, 0x01, 0, 0, 0, 0, 0]).unwrap();
        report.gnss = gnss;
        report.event_data = Some(EventData {
            ignition_motion,
            ..Default::default()
        });
        report
    }

    fn fix(timestamp: u64) -> GnssFix {
        GnssFix {
            latitude: Some(50_087_500),
            longitude: Some(-14_421_300),
            timestamp: Some(timestamp),
            ..Default::default()
        }
    }

    #[test]
    fn serializes_the_structure_the_backend_reads() {
        let report = report(
            vec![GnssFix {
                fix_type: Some(0x03),
                speed_kmh: Some(50),
                azimuth: Some(90),
                altitude_m: Some(200),
                satellites: Some(Satellites {
                    gps: Some(6),
                    beidou: Some(3),
                    ..Default::default()
                }),
                ..fix(1_798_539_998_000)
            }],
            Some(0x22),
        );

        let json = serde_json::to_value(report.to_record_frame()).unwrap();

        assert_eq!(json["imei"], "862044065055811");
        assert_eq!(json["record_count"], 1);
        let record = &json["records"][0];
        assert_eq!(record["timestamp"], 1_798_539_998_000u64);
        assert_eq!(record["priority"], 0);
        assert_eq!(
            record["gps_element"],
            serde_json::json!({
                "longitude": -144_213_000,
                "latitude": 500_875_000,
                "altitude": 200,
                "angle": 90,
                "satellites": 9,
                "speed": 50,
            })
        );
        assert_eq!(
            record["io_element"],
            serde_json::json!({
                "event_io_id": 0,
                "n_total": 0,
                "one_byte": {},
                "two_bytes": {},
                "four_bytes": {},
                "eight_bytes": {},
                "x_bytes": {},
            })
        );
        assert_eq!(record["ignition"], true);
        assert_eq!(record["movement"], true);
        assert_eq!(record["vendor_data"]["fix"]["fix_type"], 3);
        assert_eq!(record["vendor_data"]["report"]["serial_number"], 0x01F7);
    }

    #[test]
    fn puts_report_data_on_the_newest_record_only() {
        let report = report(vec![fix(3_000), fix(1_000)], None);

        let frame = report.to_record_frame();

        assert_eq!(frame.records.len(), 2);
        assert!(frame.records[0].vendor_data.report.is_some());
        assert!(frame.records[1].vendor_data.report.is_none());
    }

    #[test]
    fn leaves_out_fixes_without_a_usable_position() {
        let report = report(
            vec![
                GnssFix {
                    latitude: None,
                    ..fix(1)
                },
                GnssFix {
                    latitude: Some(0),
                    longitude: Some(0),
                    ..fix(2)
                },
                GnssFix {
                    longitude: Some(i32::MAX),
                    ..fix(3)
                },
                GnssFix {
                    fix_type: Some(0x10),
                    ..fix(4)
                },
            ],
            None,
        );

        assert!(report.to_record_frame().records.is_empty());
    }

    #[test]
    fn falls_back_to_the_report_time() {
        let report = report(
            vec![GnssFix {
                timestamp: None,
                ..fix(0)
            }],
            None,
        );

        assert_eq!(report.to_record_frame().records[0].timestamp, GENERATED_AT);
    }

    #[test]
    fn decodes_ignition_and_movement() {
        assert_eq!(decode_ignition_motion(0x11), (Some(false), Some(false)));
        assert_eq!(decode_ignition_motion(0x12), (Some(false), Some(true)));
        assert_eq!(decode_ignition_motion(0x13), (Some(false), Some(true)));
        assert_eq!(decode_ignition_motion(0x21), (Some(true), Some(false)));
        assert_eq!(decode_ignition_motion(0x22), (Some(true), Some(true)));
        assert_eq!(decode_ignition_motion(0x00), (None, None));
    }
}
