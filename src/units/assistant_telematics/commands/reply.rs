//! Recognises the frames that answer a command.

use crate::{
    commands::CommandError,
    units::assistant_telematics::{commands::request::Request, framing::Frame},
};

/// The device's response text, or why there is none.
pub(super) type Outcome = Result<String, CommandError>;

/// Collects the frames that answer one command.
///
/// They are matched by command, not serial number: the protocol doesn't say
/// that replies repeat the command's serial number, and in its examples they
/// carry the device's own running one.
pub(super) struct PendingReply<'a> {
    request: Request<'a>,
    received: Vec<(&'static str, String)>,
}

impl<'a> PendingReply<'a> {
    pub fn new(request: Request<'a>) -> Self {
        Self {
            request,
            received: Vec::new(),
        }
    }

    /// Looks at one frame from the device. Returns the command's outcome if
    /// this frame settles it, `None` if we have to keep waiting.
    pub fn accept(&mut self, frame: &Frame) -> Option<Outcome> {
        let data = String::from_utf8_lossy(&frame.data);

        if frame.kind() == b"ACK" {
            self.accept_ack(&data)
        } else {
            self.accept_data(frame.kind(), &data)
        }
    }

    /// An ACK settles a refused command, or one that returns no data.
    fn accept_ack(&self, data: &str) -> Option<Outcome> {
        let error = match self.ack_result(data)? {
            0 if self.request.replies.is_empty() => return Some(Ok(format!("ACK:{data}"))),
            0 => return None, // the data follows in its own frame
            1 => CommandError::WrongPassword,
            2 => CommandError::InvalidParameters,
            3 => CommandError::Unsupported,
            _ => CommandError::Rejected,
        };
        Some(Err(error))
    }

    /// Keeps a frame with requested data; the last one settles the command.
    fn accept_data(&mut self, frame_kind: &[u8], data: &str) -> Option<Outcome> {
        let replies = self.request.replies;
        let kind = *replies.iter().find(|kind| kind.as_bytes() == frame_kind)?;

        // Every settings query is answered with `+QRY`, so check which one.
        if kind == "QRY" && !self.names_command(data) {
            return None;
        }

        let text = match kind {
            "QNI" => redact_apn_password(data),
            _ => data.to_string(),
        };
        self.received.push((kind, text));

        // `+ALL` spans several frames; the field after the protocol version
        // marks the last one.
        let more_to_come = kind == "ALL" && data.split(',').nth(1) == Some("0");
        let complete = !more_to_come && replies.iter().all(|kind| self.has_received(kind));
        complete.then(|| Ok(self.response()))
    }

    fn has_received(&self, kind: &str) -> bool {
        self.received.iter().any(|(received, _)| *received == kind)
    }

    /// A partial answer is still an answer: not every device reports every
    /// satellite system.
    pub fn timed_out(&self) -> Outcome {
        if self.received.is_empty() {
            Err(CommandError::Timeout)
        } else {
            Ok(self.response())
        }
    }

    fn response(&self) -> String {
        self.received
            .iter()
            .map(|(kind, data)| format!("{kind}:{data}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The result code of an ACK for this command, `None` if it is for
    /// another one. Data is `CCS,0101,<sub command>,<result>,`.
    fn ack_result(&self, data: &str) -> Option<u8> {
        if !self.names_command(data) {
            return None;
        }

        let mut fields = data.split(',').skip(2);
        let sub_command = fields.next()?;
        let same_sub_command = match self.request.sub_command {
            Some(expected) => sub_command.is_empty() || sub_command == expected,
            None => true,
        };
        if !same_sub_command {
            return None;
        }

        fields.next()?.parse().ok()
    }

    /// The document's tables put the protocol version before the command
    /// key, its ACK example the other way round. Accepts both.
    fn names_command(&self, data: &str) -> bool {
        data.split(',')
            .take(2)
            .any(|field| field == self.request.key)
    }
}

/// `+QNI` data is `<version>,<APN>,<APN user>,<APN password>,...`. Responses
/// are stored and shown to users, so the password is masked.
fn redact_apn_password(data: &str) -> String {
    data.split(',')
        .enumerate()
        .map(|(i, field)| {
            if i == 3 && !field.is_empty() {
                "***"
            } else {
                field
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::units::assistant_telematics::framing::try_extract_frame;

    fn pending(command: &str) -> PendingReply<'_> {
        PendingReply::new(Request::parse(command).unwrap())
    }

    fn frame(kind: &str, data: &str) -> Frame {
        Frame {
            head: format!("+{kind}:").into_bytes().try_into().unwrap(),
            imei: "862044065055811".to_string(),
            device_id: 0x30,
            data: data.as_bytes().to_vec(),
            generated_at: 0,
            serial_number: 0x0501,
            raw: Vec::new(),
        }
    }

    #[test]
    fn answers_a_version_query_with_the_documented_ver_frame() {
        let mut acc = hex::decode(
            "2b5645523a002f56142c063237510110303130312c3031303131302c30312c2c\
             2c2c2c2c2c07e7081806393304b623",
        )
        .unwrap();
        let ver = try_extract_frame(&mut acc).unwrap().unwrap();
        let mut pending = pending("AT@RTO=at,6,,,A1B2#");

        assert_eq!(pending.accept(&frame("ACK", "RTO,0101,6,0,")), None);
        assert_eq!(
            pending.accept(&ver),
            Some(Ok("VER:0101,010110,01,,,,,,,".to_string()))
        );
    }

    #[test]
    fn completes_an_action_on_its_own_ack_only() {
        let mut pending = pending("AT@RTO=at,10,,,A1B2#");

        assert_eq!(pending.accept(&frame("ACK", "RTO,0101,6,0,")), None);
        assert_eq!(pending.accept(&frame("ACK", "SIS,0101,,0,")), None);
        assert_eq!(pending.accept(&frame("RPT", "")), None);
        assert_eq!(
            pending.accept(&frame("ACK", "RTO,0101,10,0,")),
            Some(Ok("ACK:RTO,0101,10,0,".to_string()))
        );
    }

    #[test]
    fn accepts_the_field_order_of_the_ack_table() {
        assert_eq!(
            pending("AT@RTO=at,2,,,A1B2#").accept(&frame("ACK", "0101,RTO,2,0,")),
            Some(Ok("ACK:0101,RTO,2,0,".to_string()))
        );
    }

    #[test]
    fn maps_ack_result_codes_to_errors() {
        for (code, error) in [
            (1, CommandError::WrongPassword),
            (2, CommandError::InvalidParameters),
            (3, CommandError::Unsupported),
            (42, CommandError::Rejected),
        ] {
            assert_eq!(
                pending("AT@SIS?at,,A1B2#").accept(&frame("ACK", &format!("SIS,0101,,{code},"))),
                Some(Err(error))
            );
        }
    }

    #[test]
    fn matches_a_settings_reply_to_the_section_asked_for() {
        let mut pending = pending("AT@SIS?at,,A1B2#");

        assert_eq!(pending.accept(&frame("QRY", "0101,GMT,+,0,0,0")), None);
        assert_eq!(
            pending.accept(&frame("QRY", "0101,SIS,0,1")),
            Some(Ok("QRY:0101,SIS,0,1".to_string()))
        );
    }

    #[test]
    fn collects_all_satellite_frames_or_what_arrived_in_time() {
        let mut pending = pending("AT@RTO=at,11,,,A1B2#");
        assert_eq!(pending.timed_out(), Err(CommandError::Timeout));

        assert_eq!(pending.accept(&frame("GSV", "0101,1,3,40,,")), None);
        assert_eq!(pending.accept(&frame("LSV", "0101,0,,")), None);
        assert_eq!(pending.accept(&frame("BSV", "0101,0,,")), None);
        assert_eq!(
            pending.timed_out(),
            Ok("GSV:0101,1,3,40,,\nLSV:0101,0,,\nBSV:0101,0,,".to_string())
        );
        assert!(pending.accept(&frame("GAV", "0101,0,,")).is_some());
    }

    #[test]
    fn masks_the_apn_password() {
        assert_eq!(
            pending("AT@RTO=at,5,,,A1B2#").accept(&frame("QNI", "0101,internet,user,hunter2,,,")),
            Some(Ok("QNI:0101,internet,user,***,,,".to_string()))
        );
    }
}
