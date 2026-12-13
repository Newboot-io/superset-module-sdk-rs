//! Image frames: what a module receives from the modules that forward their frames to it
//! (`configuration.frameInputs`), and the rules a frame must follow to reach its handlers.
use crate::telemetry::MAX_TIMESTAMP_MS;
use crate::topics::valid_segment;
use bytes::Bytes;
use std::fmt;

/// The largest frame, in bytes: the Superset broker's 2 MiB packet limit.
pub const MAX_FRAME_BYTES: usize = 2 * 1024 * 1024;
/// The user property that carries a frame's id.
pub const FRAME_ID_PROPERTY: &str = "frameId";
/// The user property that carries a frame's capture time, in epoch milliseconds.
pub const FRAME_TIMESTAMP_PROPERTY: &str = "timestamp";
/// The longest content type, in bytes.
pub const MAX_CONTENT_TYPE_BYTES: usize = 127;
/// 2^53 - 1, the largest timestamp, has 16 digits: longer text is refused before it is parsed.
const MAX_TIMESTAMP_DIGITS: usize = 16;

/// An image frame from a module that forwards its frames to this one.
#[derive(Clone, PartialEq, Eq)]
pub struct Frame {
    /// The frame topic it came on, one of `configuration.frameInputs`.
    pub topic: String,
    /// The module that sent it: the last level of its topic.
    pub module_id: String,
    /// The image bytes as sent. Cheap to clone; never in `Debug`, so logging a frame never
    /// dumps it.
    pub data: Bytes,
    /// Its MQTT v5 content type, such as `image/jpeg`, when it has one.
    pub content_type: Option<String>,
    /// Its `frameId` user property, when it has one.
    pub frame_id: Option<String>,
    /// Its `timestamp` user property, the capture time in epoch milliseconds, when it has one.
    pub timestamp: Option<u64>,
}

impl fmt::Debug for Frame {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Frame")
            .field("topic", &self.topic)
            .field("module_id", &self.module_id)
            .field("bytes", &self.data.len())
            .field("content_type", &self.content_type)
            .field("frame_id", &self.frame_id)
            .field("timestamp", &self.timestamp)
            .finish()
    }
}

/// A plain `type/subtype` media type, such as `image/jpeg`: no parameters, at most 127 bytes,
/// each part a letter or digit then letters, digits and ``!#$&^_.+-``.
pub fn valid_content_type(value: &str) -> bool {
    let part = |text: &str| {
        let mut bytes = text.bytes();
        bytes
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
            && bytes.all(|byte| {
                byte.is_ascii_alphanumeric()
                    || matches!(
                        byte,
                        b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
                    )
            })
    };
    value.len() <= MAX_CONTENT_TYPE_BYTES
        && value
            .split_once('/')
            .is_some_and(|(kind, subtype)| part(kind) && part(subtype))
}

/// A frame's timestamp: 1 to 16 ASCII decimal digits worth at most 2^53 - 1.
fn frame_timestamp(text: &str) -> Option<u64> {
    let digits = !text.is_empty()
        && text.len() <= MAX_TIMESTAMP_DIGITS
        && text.bytes().all(|byte| byte.is_ascii_digit());
    digits
        .then(|| text.parse::<u64>().ok())
        .flatten()
        .filter(|stamp| *stamp <= MAX_TIMESTAMP_MS)
}

/// A forwarded frame, or `None`: retained, empty and oversized frames are dropped, as are
/// frames whose content type, `frameId` or `timestamp` is invalid or given twice. Other user
/// properties are ignored.
pub fn parse_frame(
    topic: &str,
    payload: Bytes,
    retain: bool,
    content_type: Option<&str>,
    user_properties: &[(String, String)],
) -> Option<Frame> {
    if retain || payload.is_empty() || payload.len() > MAX_FRAME_BYTES {
        return None;
    }
    if content_type.is_some_and(|value| !valid_content_type(value)) {
        return None;
    }
    let only = |name: &str| -> Result<Option<&str>, ()> {
        let mut values = user_properties
            .iter()
            .filter(|(key, _)| key == name)
            .map(|(_, value)| value.as_str());
        match (values.next(), values.next()) {
            (value, None) => Ok(value),
            (Some(_), Some(_)) | (None, Some(_)) => Err(()),
        }
    };
    let frame_id = only(FRAME_ID_PROPERTY).ok()?;
    if frame_id.is_some_and(|id| !valid_segment(id)) {
        return None;
    }
    let timestamp = match only(FRAME_TIMESTAMP_PROPERTY).ok()? {
        Some(text) => Some(frame_timestamp(text)?),
        None => None,
    };
    Some(Frame {
        topic: topic.to_owned(),
        module_id: topic.rsplit('/').next().unwrap_or_default().to_owned(),
        data: payload,
        content_type: content_type.map(str::to_owned),
        frame_id: frame_id.map(str::to_owned),
        timestamp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOPIC: &str = "output/frames/tenant-a/node-b/camera";

    fn properties(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn frame(content_type: Option<&str>, pairs: &[(&str, &str)]) -> Option<Frame> {
        parse_frame(
            TOPIC,
            Bytes::from_static(b"\xff\xd8"),
            false,
            content_type,
            &properties(pairs),
        )
    }

    #[test]
    fn reads_a_frame_and_its_metadata() {
        let frame = frame(
            Some("image/jpeg"),
            &[
                ("frameId", "f-1"),
                ("timestamp", "1700000000000"),
                ("other", "x"),
            ],
        )
        .unwrap();
        assert_eq!(frame.module_id, "camera");
        assert_eq!(frame.topic, TOPIC);
        assert_eq!(&frame.data[..], b"\xff\xd8");
        assert_eq!(frame.content_type.as_deref(), Some("image/jpeg"));
        assert_eq!(frame.frame_id.as_deref(), Some("f-1"));
        assert_eq!(frame.timestamp, Some(1_700_000_000_000));
    }

    #[test]
    fn metadata_is_optional() {
        let frame = frame(None, &[]).unwrap();
        assert_eq!(frame.content_type, None);
        assert_eq!(frame.frame_id, None);
        assert_eq!(frame.timestamp, None);
    }

    #[test]
    fn drops_retained_empty_and_oversized_frames() {
        let parse = |payload: Bytes, retain: bool| parse_frame(TOPIC, payload, retain, None, &[]);
        assert!(parse(Bytes::from_static(b"x"), true).is_none());
        assert!(parse(Bytes::new(), false).is_none());
        assert!(parse(Bytes::from(vec![0; MAX_FRAME_BYTES]), false).is_some());
        assert!(parse(Bytes::from(vec![0; MAX_FRAME_BYTES + 1]), false).is_none());
    }

    #[test]
    fn drops_frames_with_invalid_or_repeated_metadata() {
        assert!(frame(Some("image/jpeg; q=1"), &[]).is_none());
        assert!(frame(Some("jpeg"), &[]).is_none());
        assert!(frame(Some("image/"), &[]).is_none());
        assert!(frame(Some(&format!("image/{}", "x".repeat(122))), &[]).is_none());
        assert!(frame(None, &[("frameId", "a/b")]).is_none());
        assert!(frame(None, &[("frameId", "")]).is_none());
        assert!(frame(None, &[("frameId", "a"), ("frameId", "b")]).is_none());
        for stamp in [
            "",
            "-1",
            "+1",
            "1e3",
            " 1",
            "12345678901234567",
            "9007199254740992",
        ] {
            assert!(frame(None, &[("timestamp", stamp)]).is_none(), "{stamp:?}");
        }
        assert!(frame(None, &[("timestamp", "1"), ("timestamp", "2")]).is_none());
        assert_eq!(
            frame(None, &[("timestamp", "9007199254740991")])
                .unwrap()
                .timestamp,
            Some(MAX_TIMESTAMP_MS)
        );
    }

    #[test]
    fn content_types_are_plain_media_types() {
        for good in [
            "image/jpeg",
            "image/png",
            "application/vnd.newboot+json",
            "a/b",
        ] {
            assert!(valid_content_type(good), "{good}");
        }
        assert!(valid_content_type(&format!("image/{}", "x".repeat(121))));
        for bad in [
            "",
            "/",
            "image",
            "image/",
            "/jpeg",
            "image/jp eg",
            "-image/jpeg",
            "a/b/c",
        ] {
            assert!(!valid_content_type(bad), "{bad:?}");
        }
    }

    #[test]
    fn debug_never_shows_the_bytes() {
        let frame = frame(None, &[]).unwrap();
        let shown = format!("{frame:?}");
        assert!(shown.contains("bytes: 2"), "{shown}");
        assert!(!shown.contains("255"), "{shown}");
    }
}
