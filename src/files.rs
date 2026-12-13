//! Files: what a module publishes on its file topics, `output/files/<tenant>/<node>/<module>/…`,
//! for the Azure Blob sinks and routes of its cluster. The broker uploads each message, byte for
//! byte, as one object of the sink's container, with the user properties as `mqtt_<name>`
//! metadata. Files never cross the MQTT bridge to the cloud.
use crate::frames::{valid_content_type, MAX_FRAME_BYTES};
use crate::topics::valid_segment;
use bytes::Bytes;
use rumqttc::v5::mqttbytes::v5::PubAckReason;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::oneshot;

/// The largest MQTT packet a file may take, topic and properties included: the Superset
/// broker's 2 MiB limit.
pub const MAX_FILE_PACKET_BYTES: usize = MAX_FRAME_BYTES;
/// The most files waiting for the broker's answer: past it, `send_file` refuses the next one, so
/// a stalled connection never piles files up in memory.
pub const MAX_FILES_IN_FLIGHT: usize = 4;
/// How long a [`FileReceipt`] waits for the broker's answer.
pub const FILE_ACK_TIMEOUT: Duration = Duration::from_secs(30);
/// The most levels of a file's path.
pub const MAX_PATH_LEVELS: usize = 16;
/// The longest path, in bytes.
pub const MAX_PATH_BYTES: usize = 512;
/// The most user properties of a file.
pub const MAX_FILE_PROPERTIES: usize = 16;
/// The longest property name, in bytes.
pub const MAX_PROPERTY_NAME_BYTES: usize = 64;
/// The longest property value, in bytes.
pub const MAX_PROPERTY_VALUE_BYTES: usize = 1024;

/// A file to publish.
#[derive(Clone, PartialEq, Eq)]
pub struct OutputFile {
    /// Where it goes under the module's file topic: `/`-separated topic levels, none of them
    /// `.` or `..`.
    pub path: String,
    /// Its bytes. Never in `Debug`.
    pub data: Bytes,
    /// Its MQTT v5 content type, a plain `type/subtype` such as `image/jpeg`, from which the
    /// broker takes the object's extension.
    pub content_type: String,
    /// Its user properties, kept as `mqtt_<name>` metadata on the object.
    pub properties: Vec<(String, String)>,
}

impl OutputFile {
    /// A file without properties.
    pub fn new(
        path: impl Into<String>,
        data: impl Into<Bytes>,
        content_type: impl Into<String>,
    ) -> Self {
        Self {
            path: path.into(),
            data: data.into(),
            content_type: content_type.into(),
            properties: Vec::new(),
        }
    }

    /// Adds a user property: a name of ASCII letters, digits and `_` starting with a letter, and
    /// a printable ASCII value without leading or trailing space, as Blob metadata requires.
    #[must_use]
    pub fn with_property(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.push((name.into(), value.into()));
        self
    }

    /// The first rule the file breaks, if any, naming the field, never its value.
    pub(crate) fn invalid(&self) -> Option<&'static str> {
        if self.data.is_empty() {
            return Some("file data is empty");
        }
        if !valid_path(&self.path) {
            return Some("file path is not a path of topic levels");
        }
        if !valid_content_type(&self.content_type) {
            return Some("file content type is not a type/subtype media type");
        }
        if self.properties.len() > MAX_FILE_PROPERTIES {
            return Some("file has too many properties");
        }
        if !self
            .properties
            .iter()
            .all(|(name, value)| valid_property_name(name) && valid_property_value(value))
        {
            return Some("file property is not valid as Blob metadata");
        }
        let mut names: Vec<String> = self
            .properties
            .iter()
            .map(|(name, _)| name.to_ascii_lowercase())
            .collect();
        names.sort_unstable();
        names.dedup();
        if names.len() != self.properties.len() {
            return Some("file property is given twice");
        }
        None
    }
}

impl fmt::Debug for OutputFile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OutputFile")
            .field("path", &self.path)
            .field("bytes", &self.data.len())
            .field("content_type", &self.content_type)
            .field("properties", &self.properties)
            .finish()
    }
}

fn valid_path(path: &str) -> bool {
    path.len() <= MAX_PATH_BYTES
        && path.split('/').count() <= MAX_PATH_LEVELS
        && path
            .split('/')
            .all(|level| valid_segment(level) && !matches!(level, "." | ".."))
}

fn valid_property_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= MAX_PROPERTY_NAME_BYTES
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn valid_property_value(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_PROPERTY_VALUE_BYTES
        && value
            .bytes()
            .all(|byte| byte == b' ' || byte.is_ascii_graphic())
        && !value.starts_with(' ')
        && !value.ends_with(' ')
}

/// The size of the file's QoS 1 PUBLISH packet on `topic`: fixed header, topic, packet id,
/// properties (content type and user properties) and payload.
pub(crate) fn packet_bytes(topic: &str, file: &OutputFile) -> usize {
    let properties = 1
        + 2
        + file.content_type.len()
        + file
            .properties
            .iter()
            .map(|(name, value)| 1 + 2 + name.len() + 2 + value.len())
            .sum::<usize>();
    let remaining = 2 + topic.len() + 2 + varint_bytes(properties) + properties + file.data.len();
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

/// What became of a file the client handed to the broker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileOutcome {
    /// The broker took it for the cluster's Blob sinks. Not a proof that the object is
    /// stored yet.
    Accepted,
    /// The broker refused it.
    Refused(FileRefusal),
    /// No answer within [`FILE_ACK_TIMEOUT`], or the connection dropped or the client closed
    /// first: the broker may or may not have taken it.
    Unacknowledged,
}

/// Why the broker refused a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileRefusal {
    /// The module may not publish there: on a Superset, the cluster has no Blob sink or route
    /// for the module's files.
    NotAuthorized,
    /// A broker quota is exceeded.
    QuotaExceeded,
    /// The broker refused the topic.
    TopicNameInvalid,
    /// The broker refused the payload for its content type.
    PayloadFormatInvalid,
    /// Any other reason the broker gave.
    Other,
}

impl FileOutcome {
    pub(crate) fn of(reason: &PubAckReason) -> Self {
        match reason {
            PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Self::Accepted,
            PubAckReason::NotAuthorized => Self::Refused(FileRefusal::NotAuthorized),
            PubAckReason::QuotaExceeded => Self::Refused(FileRefusal::QuotaExceeded),
            PubAckReason::TopicNameInvalid => Self::Refused(FileRefusal::TopicNameInvalid),
            PubAckReason::PayloadFormatInvalid => Self::Refused(FileRefusal::PayloadFormatInvalid),
            PubAckReason::UnspecifiedError
            | PubAckReason::ImplementationSpecificError
            | PubAckReason::PacketIdentifierInUse => Self::Refused(FileRefusal::Other),
        }
    }
}

/// Resolves to the broker's answer to one file, [`FileOutcome::Unacknowledged`] after
/// [`FILE_ACK_TIMEOUT`]. Dropping it does not cancel the file.
#[must_use = "the receipt tells whether the broker took the file"]
pub struct FileReceipt {
    answer: Pin<Box<dyn Future<Output = FileOutcome> + Send>>,
}

impl FileReceipt {
    pub(crate) fn new(answer: oneshot::Receiver<FileOutcome>) -> Self {
        Self {
            answer: Box::pin(async move {
                match tokio::time::timeout(FILE_ACK_TIMEOUT, answer).await {
                    Ok(Ok(outcome)) => outcome,
                    Ok(Err(_)) | Err(_) => FileOutcome::Unacknowledged,
                }
            }),
        }
    }
}

impl Future for FileReceipt {
    type Output = FileOutcome;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<FileOutcome> {
        self.answer.as_mut().poll(context)
    }
}

impl fmt::Debug for FileReceipt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("FileReceipt")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file() -> OutputFile {
        OutputFile::new(
            "camera/2026/12/13/22/id/image.jpg",
            vec![0xff, 0xd8],
            "image/jpeg",
        )
        .with_property("captureId", "0193-7f1c")
        .with_property("camera", "camera-1")
    }

    #[test]
    fn a_valid_file_breaks_no_rule() {
        assert_eq!(file().invalid(), None);
        assert_eq!(OutputFile::new("a", vec![1], "a/b").invalid(), None);
    }

    #[test]
    fn refuses_empty_data_and_bad_paths() {
        assert_eq!(
            OutputFile::new("a", Vec::new(), "a/b").invalid(),
            Some("file data is empty")
        );
        let too_deep = vec!["a"; MAX_PATH_LEVELS + 1].join("/");
        let too_long = "a".repeat(MAX_PATH_BYTES + 1);
        for path in [
            "", "a//b", "/a", "a/", "a/../b", ".", "a/+/b", "a/#", "a\nb", &too_deep, &too_long,
        ] {
            assert_eq!(
                OutputFile::new(path, vec![1], "a/b").invalid(),
                Some("file path is not a path of topic levels"),
                "{path:?}"
            );
        }
        let deepest = vec!["a"; MAX_PATH_LEVELS].join("/");
        assert_eq!(OutputFile::new(deepest, vec![1], "a/b").invalid(), None);
    }

    #[test]
    fn refuses_a_content_type_with_parameters() {
        assert_eq!(
            OutputFile::new("a", vec![1], "image/jpeg; q=1").invalid(),
            Some("file content type is not a type/subtype media type")
        );
    }

    #[test]
    fn properties_must_be_valid_blob_metadata() {
        let with = |name: &str, value: &str| file().with_property(name, value).invalid();
        assert_eq!(with("frameId", "a b"), None);
        assert_eq!(with("part_2", "x"), None);
        for (name, value) in [
            ("", "x"),
            ("2part", "x"),
            ("_part", "x"),
            ("frame-id", "x"),
            ("caméra", "x"),
            ("frameId", ""),
            ("frameId", " x"),
            ("frameId", "x "),
            ("frameId", "é"),
            ("frameId", "a\tb"),
        ] {
            assert_eq!(
                with(name, value),
                Some("file property is not valid as Blob metadata"),
                "{name:?} = {value:?}"
            );
        }
        assert!(with(&"n".repeat(MAX_PROPERTY_NAME_BYTES), "x").is_none());
        assert!(with(&"n".repeat(MAX_PROPERTY_NAME_BYTES + 1), "x").is_some());
        assert!(with("big", &"v".repeat(MAX_PROPERTY_VALUE_BYTES)).is_none());
        assert!(with("big", &"v".repeat(MAX_PROPERTY_VALUE_BYTES + 1)).is_some());
    }

    #[test]
    fn refuses_a_property_given_twice_whatever_its_case() {
        assert_eq!(
            file().with_property("CAMERA", "x").invalid(),
            Some("file property is given twice")
        );
    }

    #[test]
    fn refuses_too_many_properties() {
        let mut file = OutputFile::new("a", vec![1], "a/b");
        for index in 0..=MAX_FILE_PROPERTIES {
            file = file.with_property(format!("p{index}"), "x");
        }
        assert_eq!(file.invalid(), Some("file has too many properties"));
    }

    #[test]
    fn measures_the_publish_packet() {
        let file = OutputFile::new("p", vec![7; 3], "a/b").with_property("k", "v");
        let topic = "t/p";
        let properties = (1 + 2 + 3) + (1 + 2 + 1 + 2 + 1);
        let remaining = 2 + topic.len() + 2 + 1 + properties + 3;
        assert_eq!(packet_bytes(topic, &file), 1 + 1 + remaining);
        let big = OutputFile::new("p", vec![0; MAX_FILE_PACKET_BYTES], "a/b");
        assert!(packet_bytes(topic, &big) > MAX_FILE_PACKET_BYTES);
        assert_eq!(varint_bytes(127), 1);
        assert_eq!(varint_bytes(128), 2);
        assert_eq!(varint_bytes(16_384), 3);
        assert_eq!(varint_bytes(2_097_152), 4);
    }

    #[test]
    fn maps_every_broker_answer() {
        assert_eq!(
            FileOutcome::of(&PubAckReason::Success),
            FileOutcome::Accepted
        );
        assert_eq!(
            FileOutcome::of(&PubAckReason::NoMatchingSubscribers),
            FileOutcome::Accepted
        );
        assert_eq!(
            FileOutcome::of(&PubAckReason::NotAuthorized),
            FileOutcome::Refused(FileRefusal::NotAuthorized)
        );
        assert_eq!(
            FileOutcome::of(&PubAckReason::QuotaExceeded),
            FileOutcome::Refused(FileRefusal::QuotaExceeded)
        );
        assert_eq!(
            FileOutcome::of(&PubAckReason::UnspecifiedError),
            FileOutcome::Refused(FileRefusal::Other)
        );
    }

    #[tokio::test]
    async fn a_receipt_resolves_to_the_answer_or_unacknowledged() {
        let (answer, receiver) = oneshot::channel();
        answer.send(FileOutcome::Accepted).unwrap();
        assert_eq!(FileReceipt::new(receiver).await, FileOutcome::Accepted);
        let (answer, receiver) = oneshot::channel::<FileOutcome>();
        drop(answer);
        assert_eq!(
            FileReceipt::new(receiver).await,
            FileOutcome::Unacknowledged
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_receipt_gives_up_after_the_timeout() {
        let (_answer, receiver) = oneshot::channel::<FileOutcome>();
        assert_eq!(
            FileReceipt::new(receiver).await,
            FileOutcome::Unacknowledged
        );
    }

    #[test]
    fn debug_never_shows_the_bytes() {
        let shown = format!("{:?}", file());
        assert!(shown.contains("bytes: 2"), "{shown}");
        assert!(!shown.contains("216"), "{shown}");
    }
}
