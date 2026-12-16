pub mod metrics;
pub mod time;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::time::Duration;

use anyhow::anyhow;
use uuid::Uuid;

use crate::domain::time::DateTime;
use crate::errors::{Error, Result};

#[derive(Clone, Debug, Default)]
pub struct Bridges {
    bridges: Vec<Bridge>,
}

impl Bridges {
    pub fn new(bridges: Vec<Bridge>) -> Result<Self> {
        let mut names = HashSet::new();
        let mut owners: HashMap<Channel, &BridgeName> = HashMap::new();
        for bridge in &bridges {
            if !names.insert(&bridge.name) {
                return Err(Error::DuplicateBridgeName {
                    name: bridge.name.clone(),
                });
            }
            let channels = [
                Channel::Matrix(bridge.matrix.clone()),
                Channel::Irc(bridge.irc.clone()),
            ];
            for channel in channels {
                if let Some(first) = owners.insert(channel.clone(), &bridge.name) {
                    return Err(Error::ChannelInTwoBridges {
                        channel,
                        first: first.clone(),
                        second: bridge.name.clone(),
                    });
                }
            }
        }
        Ok(Self { bridges })
    }

    pub fn iter(&self) -> impl Iterator<Item = &Bridge> {
        self.bridges.iter()
    }

    pub fn destination(&self, source: &Channel) -> Option<Channel> {
        match source {
            Channel::Matrix(room) => self
                .bridges
                .iter()
                .find(|bridge| &bridge.matrix == room)
                .map(|bridge| Channel::Irc(bridge.irc.clone())),
            Channel::Irc(channel) => self
                .bridges
                .iter()
                .find(|bridge| &bridge.irc == channel)
                .map(|bridge| Channel::Matrix(bridge.matrix.clone())),
        }
    }

    pub fn matrix_rooms(&self) -> impl Iterator<Item = &MatrixRoom> {
        self.bridges.iter().map(|bridge| &bridge.matrix)
    }

    pub fn irc_channels(&self, network: &IrcNetworkName) -> impl Iterator<Item = &IrcChannel> {
        self.bridges
            .iter()
            .map(|bridge| &bridge.irc)
            .filter(move |channel| channel.network() == network)
    }
}

#[derive(Clone, Debug)]
pub struct Bridge {
    name: BridgeName,
    matrix: MatrixRoom,
    irc: IrcChannel,
}

impl Bridge {
    pub fn new(name: BridgeName, matrix: MatrixRoom, irc: IrcChannel) -> Self {
        Self { name, matrix, irc }
    }

    pub fn name(&self) -> &BridgeName {
        &self.name
    }

    pub fn matrix(&self) -> &MatrixRoom {
        &self.matrix
    }

    pub fn irc(&self) -> &IrcChannel {
        &self.irc
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BridgeName {
    name: String,
}

impl BridgeName {
    pub fn new(name: &str) -> Result<Self> {
        if name.is_empty() {
            return Err(Error::Unknown(anyhow!("bridge name is empty")));
        }
        Ok(Self {
            name: name.to_owned(),
        })
    }
}

impl fmt::Display for BridgeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

#[derive(Clone, Debug)]
pub struct Delivery {
    id: MessageId,
    message: ReceivedMessage,
    destination: Channel,
    attempts: u32,
    next_attempt_at: DateTime,
}

impl Delivery {
    pub fn new(
        id: MessageId,
        message: ReceivedMessage,
        destination: Channel,
        attempts: u32,
        next_attempt_at: DateTime,
    ) -> Self {
        Self {
            id,
            message,
            destination,
            attempts,
            next_attempt_at,
        }
    }

    pub fn id(&self) -> MessageId {
        self.id
    }

    pub fn message(&self) -> &ReceivedMessage {
        &self.message
    }

    pub fn destination(&self) -> &Channel {
        &self.destination
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    pub fn next_attempt_at(&self) -> DateTime {
        self.next_attempt_at
    }
}

#[derive(Clone, Debug)]
pub struct PendingDecryption {
    id: MessageId,
    message: EncryptedMessage,
    destination: Channel,
    attempts: u32,
}

impl PendingDecryption {
    pub fn new(
        id: MessageId,
        message: EncryptedMessage,
        destination: Channel,
        attempts: u32,
    ) -> Self {
        Self {
            id,
            message,
            destination,
            attempts,
        }
    }

    pub fn id(&self) -> MessageId {
        self.id
    }

    pub fn message(&self) -> &EncryptedMessage {
        &self.message
    }

    pub fn destination(&self) -> &Channel {
        &self.destination
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MessageId {
    uuid: Uuid,
}

impl MessageId {
    pub fn new(uuid: Uuid) -> Self {
        Self { uuid }
    }

    pub fn generate() -> Self {
        Self {
            uuid: Uuid::new_v4(),
        }
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.uuid.fmt(f)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct RetryPolicy {
    base_delay: Duration,
    max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(10 * 60),
        }
    }
}

impl RetryPolicy {
    pub fn new(base_delay: Duration, max_delay: Duration) -> Self {
        Self {
            base_delay,
            max_delay,
        }
    }

    pub fn delay_after(&self, failed_attempts: u32) -> Duration {
        let exp = failed_attempts.saturating_sub(1).min(30);
        self.base_delay.saturating_mul(1 << exp).min(self.max_delay)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceivedMessage {
    Readable(Message),
    Encrypted(EncryptedMessage),
    Attachment(AttachmentMessage),
}

impl ReceivedMessage {
    pub fn source(&self) -> Channel {
        match self {
            Self::Readable(message) => message.source.clone(),
            Self::Encrypted(message) => Channel::Matrix(message.room.clone()),
            Self::Attachment(message) => Channel::Matrix(message.room.clone()),
        }
    }

    pub fn matrix_event_id(&self) -> Option<&MatrixEventId> {
        match self {
            Self::Readable(message) => message.matrix_event_id.as_ref(),
            Self::Encrypted(message) => Some(&message.event_id),
            Self::Attachment(message) => Some(&message.event_id),
        }
    }

    pub fn sender(&self) -> &SenderName {
        match self {
            Self::Readable(message) => &message.sender,
            Self::Encrypted(message) => &message.sender,
            Self::Attachment(message) => &message.sender,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    source: Channel,
    matrix_event_id: Option<MatrixEventId>,
    sender: SenderName,
    kind: MessageKind,
    body: MessageBody,
}

impl Message {
    pub fn new(
        source: Channel,
        matrix_event_id: Option<MatrixEventId>,
        sender: SenderName,
        kind: MessageKind,
        body: MessageBody,
    ) -> Self {
        Self {
            source,
            matrix_event_id,
            sender,
            kind,
            body,
        }
    }

    pub fn membership_changed(
        source: Channel,
        matrix_event_id: Option<MatrixEventId>,
        sender: SenderName,
        change: MembershipChange,
    ) -> Self {
        let text = match change {
            MembershipChange::Joined => "joined the matrix room".to_owned(),
            MembershipChange::Left => "left the matrix room".to_owned(),
            MembershipChange::Kicked { by } => format!("was kicked from the matrix room by {by}"),
            MembershipChange::Banned { by } => format!("was banned from the matrix room by {by}"),
            MembershipChange::KickedAndBanned { by } => {
                format!("was kicked and banned from the matrix room by {by}")
            }
        };
        Self::new(
            source,
            matrix_event_id,
            sender,
            MessageKind::Action,
            MessageBody { text },
        )
    }

    pub fn source(&self) -> &Channel {
        &self.source
    }

    pub fn matrix_event_id(&self) -> Option<&MatrixEventId> {
        self.matrix_event_id.as_ref()
    }

    pub fn sender(&self) -> &SenderName {
        &self.sender
    }

    pub fn kind(&self) -> MessageKind {
        self.kind
    }

    pub fn body(&self) -> &MessageBody {
        &self.body
    }

    pub fn relay_line(&self, text: &str) -> String {
        match self.kind {
            MessageKind::Normal => format!("<{}> {}", self.sender, text),
            MessageKind::Action => format!("* {} {}", self.sender, text),
        }
    }

    pub fn relay_text(&self) -> String {
        self.relay_line(self.body.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MembershipChange {
    Joined,
    Left,
    Kicked { by: SenderName },
    Banned { by: SenderName },
    KickedAndBanned { by: SenderName },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncryptedMessage {
    room: MatrixRoom,
    event_id: MatrixEventId,
    sender: SenderName,
    event: EncryptedMatrixEvent,
}

impl EncryptedMessage {
    pub fn new(
        room: MatrixRoom,
        event_id: MatrixEventId,
        sender: SenderName,
        event: EncryptedMatrixEvent,
    ) -> Self {
        Self {
            room,
            event_id,
            sender,
            event,
        }
    }

    pub fn room(&self) -> &MatrixRoom {
        &self.room
    }

    pub fn event_id(&self) -> &MatrixEventId {
        &self.event_id
    }

    pub fn sender(&self) -> &SenderName {
        &self.sender
    }

    pub fn event(&self) -> &EncryptedMatrixEvent {
        &self.event
    }

    pub fn decrypted(&self, kind: MessageKind, body: MessageBody) -> Message {
        Message::new(
            Channel::Matrix(self.room.clone()),
            Some(self.event_id.clone()),
            self.sender.clone(),
            kind,
            body,
        )
    }

    pub fn undecryptable(&self) -> Message {
        self.decrypted(
            MessageKind::Normal,
            MessageBody {
                text: "[unable to decrypt]".to_owned(),
            },
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncryptedMatrixEvent {
    json: String,
}

impl EncryptedMatrixEvent {
    pub fn new(json: &str) -> Result<Self> {
        if json.trim().is_empty() {
            return Err(Error::Unknown(anyhow!("encrypted matrix event is empty")));
        }
        Ok(Self {
            json: json.to_owned(),
        })
    }

    pub fn as_str(&self) -> &str {
        &self.json
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachmentMessage {
    room: MatrixRoom,
    event_id: MatrixEventId,
    sender: SenderName,
    attachment: MatrixAttachment,
}

impl AttachmentMessage {
    pub fn new(
        room: MatrixRoom,
        event_id: MatrixEventId,
        sender: SenderName,
        attachment: MatrixAttachment,
    ) -> Self {
        Self {
            room,
            event_id,
            sender,
            attachment,
        }
    }

    pub fn room(&self) -> &MatrixRoom {
        &self.room
    }

    pub fn event_id(&self) -> &MatrixEventId {
        &self.event_id
    }

    pub fn sender(&self) -> &SenderName {
        &self.sender
    }

    pub fn attachment(&self) -> &MatrixAttachment {
        &self.attachment
    }

    pub fn uploaded(&self, url: &UploadUrl) -> Message {
        self.announce(format!("posted {}: {url}", self.attachment.kind.noun()))
    }

    pub fn too_large(&self) -> Message {
        self.announce(format!(
            "posted {} larger than {ATTACHMENT_SIZE_LIMIT}",
            self.attachment.kind.noun()
        ))
    }

    fn announce(&self, text: String) -> Message {
        Message::new(
            Channel::Matrix(self.room.clone()),
            Some(self.event_id.clone()),
            self.sender.clone(),
            MessageKind::Action,
            MessageBody { text },
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MatrixAttachment {
    kind: AttachmentKind,
    content: String,
}

impl MatrixAttachment {
    pub fn new(kind: AttachmentKind, content: &str) -> Result<Self> {
        if content.trim().is_empty() {
            return Err(Error::Unknown(anyhow!("matrix attachment is empty")));
        }
        Ok(Self {
            kind,
            content: content.to_owned(),
        })
    }

    pub fn kind(&self) -> AttachmentKind {
        self.kind
    }

    pub fn content(&self) -> &str {
        &self.content
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentKind {
    Image,
    Video,
    Audio,
    File,
}

impl AttachmentKind {
    fn noun(self) -> &'static str {
        match self {
            Self::Image => "an image",
            Self::Video => "a video",
            Self::Audio => "an audio file",
            Self::File => "a file",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachmentDownload {
    Downloaded(AttachmentFile),
    TooLarge,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachmentFile {
    name: String,
    mime_type: String,
    data: Vec<u8>,
}

impl AttachmentFile {
    pub fn new(name: &str, mime_type: &str, data: Vec<u8>) -> Result<Self> {
        if name.trim().is_empty() {
            return Err(Error::Unknown(anyhow!("attachment file name is empty")));
        }
        if !mime_type.contains('/') {
            return Err(Error::Unknown(anyhow!(
                "attachment mime type `{mime_type}` is invalid"
            )));
        }
        Ok(Self {
            name: name.to_owned(),
            mime_type: mime_type.to_owned(),
            data,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn mime_type(&self) -> &str {
        &self.mime_type
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn size(&self) -> FileSize {
        FileSize::bytes(self.data.len() as u64)
    }
}

pub const ATTACHMENT_SIZE_LIMIT: FileSize = FileSize::megabytes(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileSize {
    bytes: u64,
}

impl FileSize {
    pub const fn bytes(bytes: u64) -> Self {
        Self { bytes }
    }

    pub const fn megabytes(megabytes: u64) -> Self {
        Self::bytes(megabytes * 1024 * 1024)
    }

    pub fn as_bytes(&self) -> u64 {
        self.bytes
    }
}

impl fmt::Display for FileSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} MB", self.bytes / (1024 * 1024))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadUrl {
    url: String,
}

impl UploadUrl {
    pub fn new(url: &str) -> Result<Self> {
        if !url.starts_with("https://") && !url.starts_with("http://") {
            return Err(Error::Unknown(anyhow!("upload url `{url}` isn't http")));
        }
        Ok(Self {
            url: url.to_owned(),
        })
    }

    pub fn as_str(&self) -> &str {
        &self.url
    }
}

impl fmt::Display for UploadUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.url)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MatrixEventId {
    id: String,
}

impl MatrixEventId {
    pub fn new(id: &str) -> Result<Self> {
        if !id.starts_with('$') {
            return Err(Error::Unknown(anyhow!(
                "matrix event id `{id}` must start with `$`"
            )));
        }
        if id.len() > 255 {
            return Err(Error::Unknown(anyhow!(
                "matrix event id `{id}` is longer than 255 bytes"
            )));
        }
        Ok(Self { id: id.to_owned() })
    }

    pub fn as_str(&self) -> &str {
        &self.id
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SenderName {
    name: String,
}

impl SenderName {
    pub fn new(name: &str) -> Result<Self> {
        if name.trim().is_empty() {
            return Err(Error::Unknown(anyhow!("sender name is empty")));
        }
        Ok(Self {
            name: name.to_owned(),
        })
    }

    pub fn as_str(&self) -> &str {
        &self.name
    }
}

impl fmt::Display for SenderName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageKind {
    Normal,
    Action,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageBody {
    text: String,
}

impl MessageBody {
    pub fn new(text: &str) -> Result<Self> {
        if text.trim().is_empty() {
            return Err(Error::Unknown(anyhow!("message body is empty")));
        }
        Ok(Self {
            text: text.to_owned(),
        })
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Channel {
    Matrix(MatrixRoom),
    Irc(IrcChannel),
}

impl Channel {
    pub fn network(&self) -> Network {
        match self {
            Self::Matrix(_) => Network::Matrix,
            Self::Irc(channel) => Network::Irc(channel.network.clone()),
        }
    }
}

impl fmt::Display for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Matrix(room) => write!(f, "{}/{}", self.network(), room.id),
            Self::Irc(channel) => write!(f, "{}/{}", self.network(), channel.name),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Network {
    Matrix,
    Irc(IrcNetworkName),
}

impl fmt::Display for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Matrix => f.write_str("matrix"),
            Self::Irc(name) => write!(f, "irc:{name}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MatrixRoom {
    id: String,
}

impl MatrixRoom {
    pub fn new(id: &str) -> Result<Self> {
        if !id.starts_with('!') {
            return Err(Error::Unknown(anyhow!(
                "matrix room id `{id}` must start with `!`"
            )));
        }
        if id.len() > 255 {
            return Err(Error::Unknown(anyhow!(
                "matrix room id `{id}` is longer than 255 bytes"
            )));
        }
        Ok(Self { id: id.to_owned() })
    }

    pub fn id(&self) -> &str {
        &self.id
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IrcChannel {
    network: IrcNetworkName,
    name: IrcChannelName,
}

impl IrcChannel {
    pub fn new(network: IrcNetworkName, name: IrcChannelName) -> Self {
        Self { network, name }
    }

    pub fn network(&self) -> &IrcNetworkName {
        &self.network
    }

    pub fn name(&self) -> &IrcChannelName {
        &self.name
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IrcNetworkName {
    name: String,
}

impl IrcNetworkName {
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}

impl fmt::Display for IrcNetworkName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IrcChannelName {
    name: String,
}

impl IrcChannelName {
    pub fn new(name: &str) -> Result<Self> {
        if name.is_empty() {
            return Err(Error::Unknown(anyhow!("irc channel name is empty")));
        }
        if !name.starts_with(['#', '&']) {
            return Err(Error::Unknown(anyhow!(
                "irc channel name `{name}` must start with `#` or `&`"
            )));
        }
        Ok(Self {
            name: name.to_lowercase(),
        })
    }

    pub fn as_str(&self) -> &str {
        &self.name
    }
}

impl fmt::Display for IrcChannelName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matrix(room: &str) -> Channel {
        Channel::Matrix(MatrixRoom::new(room).unwrap())
    }

    fn irc_channel(name: &str) -> IrcChannel {
        IrcChannel::new(
            IrcNetworkName::new("libera"),
            IrcChannelName::new(name).unwrap(),
        )
    }

    fn irc(channel: &str) -> Channel {
        Channel::Irc(irc_channel(channel))
    }

    fn bridge(name: &str, room: &str, channel: &str) -> Bridge {
        Bridge::new(
            BridgeName::new(name).unwrap(),
            MatrixRoom::new(room).unwrap(),
            irc_channel(channel),
        )
    }

    fn message(kind: MessageKind) -> Message {
        Message::new(
            irc("#channel"),
            None,
            SenderName::new("alice").unwrap(),
            kind,
            MessageBody::new("hello").unwrap(),
        )
    }

    #[test]
    fn relays_to_the_other_end_of_the_bridge() {
        let bridges = Bridges::new(vec![bridge("a", "!a", "#a"), bridge("b", "!b", "#b")]).unwrap();

        assert_eq!(bridges.destination(&irc("#a")), Some(matrix("!a")));
        assert_eq!(bridges.destination(&matrix("!b")), Some(irc("#b")));
        assert_eq!(bridges.destination(&irc("#unbridged")), None);
    }

    #[test]
    fn rejects_channel_used_by_two_bridges() {
        let result = Bridges::new(vec![
            bridge("a", "!a", "#shared"),
            bridge("b", "!b", "#shared"),
        ]);
        assert!(matches!(result, Err(Error::ChannelInTwoBridges { .. })));
    }

    #[test]
    fn rejects_duplicate_bridge_names() {
        let result = Bridges::new(vec![bridge("a", "!a", "#a"), bridge("a", "!b", "#b")]);
        assert!(matches!(result, Err(Error::DuplicateBridgeName { .. })));
    }

    #[test]
    fn validates_bridge_names() {
        let cases = [("bridge", true), ("", false)];
        for (name, valid) in cases {
            assert_eq!(BridgeName::new(name).is_ok(), valid, "{name:?}");
        }
    }

    #[test]
    fn backs_off_exponentially_up_to_the_max_delay_forever() {
        let policy = RetryPolicy::new(Duration::from_millis(100), Duration::from_millis(500));
        let cases = [
            (1, 100),
            (2, 200),
            (3, 400),
            (4, 500),
            (5, 500),
            (1_000, 500),
            (u32::MAX, 500),
        ];
        for (failed_attempts, millis) in cases {
            assert_eq!(
                policy.delay_after(failed_attempts),
                Duration::from_millis(millis),
                "{failed_attempts}"
            );
        }
    }

    #[test]
    fn prepends_sender_nick() {
        assert_eq!(message(MessageKind::Normal).relay_text(), "<alice> hello");
        assert_eq!(message(MessageKind::Action).relay_text(), "* alice hello");
    }

    #[test]
    fn announces_uploaded_and_too_large_attachments() {
        let attachment = |kind| {
            AttachmentMessage::new(
                MatrixRoom::new("!room").unwrap(),
                MatrixEventId::new("$event").unwrap(),
                SenderName::new("alice").unwrap(),
                MatrixAttachment::new(kind, "{}").unwrap(),
            )
        };
        let url = UploadUrl::new("https://nya.example.org/f/abc.jpg").unwrap();

        assert_eq!(
            attachment(AttachmentKind::Image)
                .uploaded(&url)
                .relay_text(),
            "* alice posted an image: https://nya.example.org/f/abc.jpg"
        );
        assert_eq!(
            attachment(AttachmentKind::Video).too_large().relay_text(),
            "* alice posted a video larger than 10 MB"
        );
        assert_eq!(
            attachment(AttachmentKind::Audio)
                .uploaded(&url)
                .relay_text(),
            "* alice posted an audio file: https://nya.example.org/f/abc.jpg"
        );
        assert_eq!(
            attachment(AttachmentKind::File).too_large().relay_text(),
            "* alice posted a file larger than 10 MB"
        );
        assert_eq!(ATTACHMENT_SIZE_LIMIT.as_bytes(), 10 * 1024 * 1024);
    }

    #[test]
    fn announces_who_joined_and_left() {
        let announce = |change| {
            Message::membership_changed(
                matrix("!room"),
                None,
                SenderName::new("@alice:example.org").unwrap(),
                change,
            )
            .relay_text()
        };

        assert_eq!(
            announce(MembershipChange::Joined),
            "* @alice:example.org joined the matrix room"
        );
        assert_eq!(
            announce(MembershipChange::Left),
            "* @alice:example.org left the matrix room"
        );
        assert_eq!(
            announce(MembershipChange::Kicked {
                by: SenderName::new("@mod:example.org").unwrap()
            }),
            "* @alice:example.org was kicked from the matrix room by @mod:example.org"
        );
        assert_eq!(
            announce(MembershipChange::Banned {
                by: SenderName::new("@mod:example.org").unwrap()
            }),
            "* @alice:example.org was banned from the matrix room by @mod:example.org"
        );
        assert_eq!(
            announce(MembershipChange::KickedAndBanned {
                by: SenderName::new("@mod:example.org").unwrap()
            }),
            "* @alice:example.org was kicked and banned from the matrix room by @mod:example.org"
        );
    }

    #[test]
    fn decrypted_message_keeps_where_and_who_it_came_from() {
        let encrypted = EncryptedMessage::new(
            MatrixRoom::new("!room").unwrap(),
            MatrixEventId::new("$event").unwrap(),
            SenderName::new("alice").unwrap(),
            EncryptedMatrixEvent::new("{}").unwrap(),
        );
        let received = ReceivedMessage::Encrypted(encrypted.clone());

        let decrypted =
            encrypted.decrypted(MessageKind::Action, MessageBody::new("waves").unwrap());

        assert_eq!(decrypted.source(), &received.source());
        assert_eq!(decrypted.matrix_event_id(), received.matrix_event_id());
        assert_eq!(decrypted.sender(), received.sender());
        assert_eq!(decrypted.relay_text(), "* alice waves");
        assert_eq!(
            encrypted.undecryptable().relay_text(),
            "<alice> [unable to decrypt]"
        );
    }

    #[test]
    fn sender_name_must_not_be_blank() {
        let cases = [("alice", true), ("", false), (" \n", false)];
        for (name, valid) in cases {
            assert_eq!(SenderName::new(name).is_ok(), valid, "{name:?}");
        }
    }

    #[test]
    fn encrypted_matrix_event_must_not_be_blank() {
        let cases = [("{}", true), ("", false), (" \n", false)];
        for (json, valid) in cases {
            assert_eq!(EncryptedMatrixEvent::new(json).is_ok(), valid, "{json:?}");
        }
    }

    #[test]
    fn matrix_event_id_must_start_with_a_dollar_and_fit_255_bytes() {
        let too_long = format!("${}", "a".repeat(255));
        let cases = [
            ("$event", true),
            ("", false),
            ("event", false),
            (too_long.as_str(), false),
        ];
        for (id, valid) in cases {
            assert_eq!(MatrixEventId::new(id).is_ok(), valid, "{id:?}");
        }
    }

    #[test]
    fn message_body_must_not_be_blank() {
        let cases = [("hello", true), ("", false), (" \n", false)];
        for (text, valid) in cases {
            assert_eq!(MessageBody::new(text).is_ok(), valid, "{text:?}");
        }
    }

    #[test]
    fn matrix_room_id_must_start_with_a_bang_and_fit_255_bytes() {
        let too_long = format!("!{}", "a".repeat(255));
        let cases = [
            ("!room:example.org", true),
            ("!r0oJFfidHsLY6yUNkH6HePF-FTUo6a2MfuLuOvRtra8", true),
            ("", false),
            ("#room:example.org", false),
            (too_long.as_str(), false),
        ];
        for (id, valid) in cases {
            assert_eq!(MatrixRoom::new(id).is_ok(), valid, "{id:?}");
        }
    }

    #[test]
    fn irc_channel_name_must_be_non_empty_and_start_with_a_channel_prefix() {
        let cases = [
            ("#channel", true),
            ("&channel", true),
            ("", false),
            ("channel", false),
        ];
        for (name, valid) in cases {
            assert_eq!(IrcChannelName::new(name).is_ok(), valid, "{name:?}");
        }
    }

    #[test]
    fn irc_channel_name_ignores_case() {
        assert_eq!(
            IrcChannelName::new("#Channel").unwrap(),
            IrcChannelName::new("#channel").unwrap()
        );
    }
}
