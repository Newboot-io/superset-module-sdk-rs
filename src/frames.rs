//! Image frames: what a module receives from the modules that forward their frames to it
//! (`configuration.frameInputs`), what it sends on its own frame topic, and the rules a frame
//! must follow either way.
use crate::telemetry::{now_ms, MAX_TIMESTAMP_MS};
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
/// The most frames handed to the MQTT client and not yet written to the connection: past it,
/// `send_frame` drops the next one, so a stalled connection never piles frames up in memory.
pub const MAX_FRAMES_IN_FLIGHT: usize = 2;

/// An image frame to send on the module's frame topic.
#[derive(Clone, PartialEq, Eq)]
pub struct OutputFrame {
    /// The image bytes. Never in `Debug`.
    pub data: Bytes,
    /// Its MQTT v5 content type, a plain `type/subtype` such as `image/jpeg`.
    pub content_type: String,
    /// Its `frameId` user property, a valid id, when set.
    pub frame_id: Option<String>,
    /// Its capture time in epoch milliseconds, at most 2^53 - 1; the time it is sent when unset.
    pub timestamp: Option<u64>,
}

impl OutputFrame {
    /// A frame without an id, timestamped when sent.
    pub fn new(data: impl Into<Bytes>, content_type: impl Into<String>) -> Self {
        Self {
            data: data.into(),
            content_type: content_type.into(),
            frame_id: None,
            timestamp: None,
        }
    }

    /// Sets the `frameId` user property: a valid id, such as a counter.
    #[must_use]
    pub fn with_frame_id(mut self, frame_id: impl Into<String>) -> Self {
        self.frame_id = Some(frame_id.into());
        self
    }

    /// Sets the capture time, in epoch milliseconds.
    #[must_use]
    pub fn with_timestamp(mut self, timestamp: u64) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// The first rule the frame breaks, if any, naming the field, never its value.
    pub(crate) fn invalid(&self) -> Option<&'static str> {
        if self.data.is_empty() {
            return Some("frame data is empty");
        }
        if !valid_content_type(&self.content_type) {
            return Some("frame content type is not a type/subtype media type");
        }
        if self
            .frame_id
            .as_deref()
            .is_some_and(|id| !valid_segment(id))
        {
            return Some("frame id is not valid");
        }
        if self.timestamp.is_some_and(|stamp| stamp > MAX_TIMESTAMP_MS) {
            return Some("frame timestamp is not an integer from 0 to 2^53-1");
        }
        None
    }

    /// The user properties sent: `frameId` when set, then `timestamp`, now when unset.
    pub(crate) fn user_properties(&self) -> Vec<(String, String)> {
        let mut properties = Vec::with_capacity(2);
        if let Some(id) = &self.frame_id {
            properties.push((FRAME_ID_PROPERTY.to_owned(), id.clone()));
        }
        properties.push((
            FRAME_TIMESTAMP_PROPERTY.to_owned(),
            self.timestamp.unwrap_or_else(now_ms).to_string(),
        ));
        properties
    }
}

impl fmt::Debug for OutputFrame {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OutputFrame")
            .field("bytes", &self.data.len())
            .field("content_type", &self.content_type)
            .field("frame_id", &self.frame_id)
            .field("timestamp", &self.timestamp)
            .finish()
    }
}

/// The size of a frame's QoS 0 PUBLISH packet on `topic`: fixed header, topic, properties
/// (content type and user properties) and payload.
pub(crate) fn packet_bytes(
    topic: &str,
    content_type: &str,
    user_properties: &[(String, String)],
    data: usize,
) -> usize {
    let properties = 1
        + 2
        + content_type.len()
        + user_properties
            .iter()
            .map(|(name, value)| 1 + 2 + name.len() + 2 + value.len())
            .sum::<usize>();
    let remaining = 2 + topic.len() + varint_bytes(properties) + properties + data;
    1 + varint_bytes(remaining) + remaining
}

fn varint_bytes(value: usize) -> usize {
    match value {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        _ => 4,
    }
}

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
    fn output_frames_follow_the_rules_a_receiver_checks() {
        let frame = || OutputFrame::new(vec![0xff, 0xd8], "image/jpeg");
        assert_eq!(frame().invalid(), None);
        assert_eq!(
            frame()
                .with_frame_id("f-1")
                .with_timestamp(MAX_TIMESTAMP_MS)
                .invalid(),
            None
        );
        assert_eq!(
            OutputFrame::new(Vec::new(), "image/jpeg").invalid(),
            Some("frame data is empty")
        );
        for bad in ["jpeg", "image/jpeg; q=1", ""] {
            assert_eq!(
                OutputFrame::new(vec![1], bad).invalid(),
                Some("frame content type is not a type/subtype media type"),
                "{bad:?}"
            );
        }
        for bad in ["", "a/b", "a+b", "a#b"] {
            assert_eq!(
                frame().with_frame_id(bad).invalid(),
                Some("frame id is not valid"),
                "{bad:?}"
            );
        }
        assert_eq!(
            frame().with_timestamp(MAX_TIMESTAMP_MS + 1).invalid(),
            Some("frame timestamp is not an integer from 0 to 2^53-1")
        );
    }

    #[test]
    fn a_sent_frame_reads_back_as_it_was_sent() {
        let sent = OutputFrame::new(vec![0xff, 0xd8], "image/png")
            .with_frame_id("41")
            .with_timestamp(1_765_584_000_000);
        let read = parse_frame(
            TOPIC,
            sent.data.clone(),
            false,
            Some(&sent.content_type),
            &sent.user_properties(),
        )
        .unwrap();
        assert_eq!(read.frame_id.as_deref(), Some("41"));
        assert_eq!(read.timestamp, Some(1_765_584_000_000));
        assert_eq!(read.content_type.as_deref(), Some("image/png"));
    }

    #[test]
    fn an_unset_timestamp_is_the_time_it_is_sent() {
        let before = now_ms();
        let properties = OutputFrame::new(vec![1], "image/jpeg").user_properties();
        assert_eq!(properties.len(), 1);
        assert_eq!(properties[0].0, FRAME_TIMESTAMP_PROPERTY);
        let stamp: u64 = properties[0].1.parse().unwrap();
        assert!(stamp >= before && stamp <= now_ms());
    }

    #[test]
    fn packet_size_counts_every_byte_of_a_qos_0_publish() {
        let properties = vec![("frameId".to_owned(), "1".to_owned())];
        // 1 type, 1 length; 2 + 3 topic; 1 properties length; 1 + 2 + 10 content type;
        // 1 + 2 + 7 + 2 + 1 user property; 4 payload.
        assert_eq!(packet_bytes("a/b", "image/jpeg", &properties, 4), 38);
        let big = packet_bytes("a/b", "image/jpeg", &properties, MAX_FRAME_BYTES);
        assert!(big > MAX_FRAME_BYTES + 3);
    }

    #[test]
    fn output_frame_debug_never_shows_the_bytes() {
        let shown = format!("{:?}", OutputFrame::new(vec![255, 216], "image/jpeg"));
        assert!(shown.contains("bytes: 2"), "{shown}");
        assert!(!shown.contains("255"), "{shown}");
    }

    #[test]
    fn debug_never_shows_the_bytes() {
        let frame = frame(None, &[]).unwrap();
        let shown = format!("{frame:?}");
        assert!(shown.contains("bytes: 2"), "{shown}");
        assert!(!shown.contains("255"), "{shown}");
    }
}
