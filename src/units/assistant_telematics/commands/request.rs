//! Reads the backend's `AT@...#` text to know what reply to expect.

/// The parts of a command needed to recognise its reply.
#[derive(Debug, Clone, Copy)]
pub(super) struct Request<'a> {
    /// E.g. `RTO` or `SIS`.
    pub key: &'a str,
    /// `AT@RTO` only.
    pub sub_command: Option<&'a str>,
    /// Frames that carry the requested data. Empty if the command is only
    /// acknowledged.
    pub replies: &'static [&'static str],
}

impl<'a> Request<'a> {
    /// `None` if `text` isn't exactly one command for this protocol.
    pub fn parse(text: &'a str) -> Option<Self> {
        let body = text.strip_prefix("AT@")?.strip_suffix('#')?;
        if body.contains('#') || !body.bytes().all(|b| (b' '..=b'~').contains(&b)) {
            return None;
        }

        let (key, parameters) = body.split_at(body.find(['=', '?'])?);
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_uppercase()) {
            return None;
        }

        if parameters.starts_with('?') {
            return Some(Self {
                key,
                sub_command: None,
                replies: &["QRY"],
            });
        }

        // Field 0 is the password.
        let sub_command = (key == "RTO")
            .then(|| parameters.split(',').nth(1))
            .flatten();
        let replies: &[&str] = match sub_command {
            Some("1") => &["ALL"],
            Some("5") => &["QNI"],
            Some("6") => &["VER"],
            Some("11") => &["GSV", "LSV", "BSV", "GAV"],
            Some("18") => &["BCD"],
            _ => &[],
        };

        Some(Self {
            key,
            sub_command,
            replies,
        })
    }

    /// False for reboot, power off and factory reset. These can drop the
    /// connection before they are acknowledged, so a retry could run them
    /// again.
    pub fn is_repeatable(&self) -> bool {
        !matches!(self.sub_command, Some("2" | "3" | "4"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_text_that_is_not_exactly_one_command() {
        for text in [
            "getinfo",
            "AT@RTO=at,6,,,0001",
            "AT@RTO=at,6,,,0001#AT@RTO=at,4,,,0002#",
            "AT@RTO=at,6,,,\r\n0001#",
            "AT@#",
        ] {
            assert!(Request::parse(text).is_none(), "{text}");
        }
    }

    #[test]
    fn does_not_repeat_commands_that_drop_the_connection() {
        assert!(
            !Request::parse("AT@RTO=at,2,,,A1B2#")
                .unwrap()
                .is_repeatable()
        );
        assert!(
            Request::parse("AT@RTO=at,6,,,A1B2#")
                .unwrap()
                .is_repeatable()
        );
        assert!(Request::parse("AT@SIS?at,,A1B2#").unwrap().is_repeatable());
    }
}
