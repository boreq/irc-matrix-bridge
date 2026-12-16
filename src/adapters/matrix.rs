use std::path::Path;

use anyhow::{Context, bail};
use async_trait::async_trait;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::deserialized_responses::TimelineEventKind;
use matrix_sdk::media::{MediaFormat, MediaRequestParameters};
use matrix_sdk::ruma::api::client::session::login;
use matrix_sdk::ruma::events::room::MediaSource;
use matrix_sdk::ruma::events::room::encrypted::OriginalSyncRoomEncryptedEvent;
use matrix_sdk::ruma::events::room::message::{MessageType, RoomMessageEventContent};
use matrix_sdk::ruma::events::{
    AnySyncMessageLikeEvent, AnySyncTimelineEvent, SyncMessageLikeEvent,
};
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{OwnedTransactionId, RoomId, UInt};
use matrix_sdk::store::RoomLoadSettings;
use matrix_sdk::utils::UrlOrQuery;
use matrix_sdk::{Client, Room, RoomState};
use serde::Deserialize;

use crate::application::ports::{AttachmentDownloader, MessageDecryptor, MessageSender};
use crate::config::MatrixConfig;
use crate::domain::{
    AttachmentDownload, AttachmentFile, AttachmentKind, AttachmentMessage, Channel,
    EncryptedMessage, FileSize, MatrixAttachment, MatrixEventId, MatrixRoom, Message, MessageBody,
    MessageId, MessageKind, ReceivedMessage, SenderName,
};

pub struct MatrixConnection {
    pub client: Client,
    pub fresh_login: bool,
}

pub async fn connect(config: &MatrixConfig) -> anyhow::Result<MatrixConnection> {
    std::fs::create_dir_all(config.data_dir())?;
    let session_path = config.data_dir().join("session.json");

    let client = Client::builder()
        .homeserver_url(config.homeserver())
        .sqlite_store(config.data_dir().join("store"), config.store_passphrase())
        .build()
        .await?;

    let fresh_login = if session_path.exists() {
        let session: MatrixSession = serde_json::from_str(&std::fs::read_to_string(&session_path)?)
            .context("reading saved matrix session")?;
        client
            .matrix_auth()
            .restore_session(session, RoomLoadSettings::default())
            .await?;
        tracing::info!(device = ?client.device_id(), "restored matrix session");
        false
    } else {
        let response = login(&client, config).await.context("matrix login")?;
        save_session(&session_path, &MatrixSession::from(&response))?;
        tracing::info!(device = %response.device_id, "logged in to matrix");
        true
    };

    setup_encryption(&client, config).await?;
    Ok(MatrixConnection {
        client,
        fresh_login,
    })
}

/// The page never loads; the user copies the address into `bootstrap_link`.
const SSO_REDIRECT_URL: &str = "http://localhost/";

async fn login(client: &Client, config: &MatrixConfig) -> anyhow::Result<login::v3::Response> {
    let auth = client.matrix_auth();
    if let Some(link) = config.bootstrap_link() {
        let query = link.split_once('?').map_or(link, |(_, query)| query);
        let result = auth
            .login_with_sso_callback(UrlOrQuery::Query(query.to_owned()))?
            .initial_device_display_name(config.device_name())
            .send()
            .await;
        match result {
            Ok(response) => return Ok(response),
            Err(error) => tracing::warn!(
                "bootstrap_link didn't work, it works once and expires 2 minutes after login: {error}"
            ),
        }
    }

    let url = auth.get_sso_login_url(SSO_REDIRECT_URL, None).await?;
    tracing::info!("open this link to log in to matrix: {url}");
    tracing::info!(
        "then copy the address the browser ends up on (the page won't load) into `bootstrap_link` under [matrix] and restart within 2 minutes"
    );
    bail!("not logged in to matrix");
}

fn save_session(path: &Path, session: &MatrixSession) -> anyhow::Result<()> {
    std::fs::write(path, serde_json::to_string(session)?)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

async fn setup_encryption(client: &Client, config: &MatrixConfig) -> anyhow::Result<()> {
    let encryption = client.encryption();

    if let Some(key) = config.recovery_key() {
        encryption
            .recovery()
            .recover(key)
            .await
            .context("recovering secrets with recovery key")?;
        tracing::info!("imported cross-signing secrets from recovery key");
        return Ok(());
    }

    encryption
        .bootstrap_cross_signing_if_needed(None)
        .await
        .context("bootstrapping cross-signing, set recovery_key if the account already has it")?;
    Ok(())
}

pub struct MatrixMessageSender {
    client: Client,
}

impl MatrixMessageSender {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl MessageSender for MatrixMessageSender {
    async fn send(
        &self,
        id: MessageId,
        message: &Message,
        destination: &Channel,
    ) -> anyhow::Result<()> {
        let Channel::Matrix(room) = destination else {
            bail!("{destination} is not a matrix room");
        };
        let room = known_room(&self.client, room)?;
        if room.state() != RoomState::Joined {
            bail!("not joined to {}", room.room_id());
        }

        let txn_id = OwnedTransactionId::from(format!("irc-bridge-{id}"));
        room.send(RoomMessageEventContent::text_plain(message.relay_text()))
            .with_transaction_id(txn_id)
            .await?;
        Ok(())
    }
}

pub struct MatrixMessageDecryptor {
    client: Client,
}

impl MatrixMessageDecryptor {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl MessageDecryptor for MatrixMessageDecryptor {
    async fn decrypt(&self, message: &EncryptedMessage) -> anyhow::Result<Option<ReceivedMessage>> {
        let room = known_room(&self.client, message.room())?;
        let event = Raw::<OriginalSyncRoomEncryptedEvent>::from_json_string(
            message.event().as_str().to_owned(),
        )?;
        let event = room.decrypt_event(&event, None).await?;
        if let TimelineEventKind::UnableToDecrypt { utd_info, .. } = &event.kind {
            bail!("unable to decrypt: {:?}", utd_info.reason);
        }
        let Ok(AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
            SyncMessageLikeEvent::Original(event),
        ))) = event.raw().deserialize()
        else {
            return Ok(None);
        };
        Ok(message_content(&event.content.msgtype).map(|content| {
            content.into_message(
                message.room().clone(),
                message.event_id().clone(),
                message.sender().clone(),
            )
        }))
    }
}

pub struct MatrixAttachmentDownloader {
    client: Client,
}

impl MatrixAttachmentDownloader {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl AttachmentDownloader for MatrixAttachmentDownloader {
    async fn download(
        &self,
        attachment: &MatrixAttachment,
        limit: FileSize,
    ) -> anyhow::Result<AttachmentDownload> {
        let stored: StoredAttachment = serde_json::from_str(attachment.content())
            .context("reading stored matrix attachment")?;
        let info = stored.info.unwrap_or_default();
        if info
            .size
            .is_some_and(|size| FileSize::bytes(size.into()) > limit)
        {
            return Ok(AttachmentDownload::TooLarge);
        }

        let request = MediaRequestParameters {
            source: stored.source,
            format: MediaFormat::File,
        };
        let data = self
            .client
            .media()
            .get_media_content(&request, false)
            .await?;
        let name = stored
            .filename
            .filter(|name| !name.trim().is_empty())
            .or(Some(stored.body).filter(|body| !body.trim().is_empty()))
            .unwrap_or_else(|| "file".to_owned());
        let mime_type = info
            .mimetype
            .filter(|mime_type| mime_type.contains('/'))
            .unwrap_or_else(|| "application/octet-stream".to_owned());
        Ok(AttachmentDownload::Downloaded(AttachmentFile::new(
            &name, &mime_type, data,
        )?))
    }
}

#[derive(Deserialize)]
struct StoredAttachment {
    body: String,
    filename: Option<String>,
    #[serde(flatten)]
    source: MediaSource,
    info: Option<StoredAttachmentInfo>,
}

#[derive(Default, Deserialize)]
struct StoredAttachmentInfo {
    mimetype: Option<String>,
    size: Option<UInt>,
}

pub enum MatrixContent {
    Text {
        kind: MessageKind,
        body: MessageBody,
    },
    Attachment {
        attachment: MatrixAttachment,
    },
}

impl MatrixContent {
    pub fn into_message(
        self,
        room: MatrixRoom,
        event_id: MatrixEventId,
        sender: SenderName,
    ) -> ReceivedMessage {
        match self {
            Self::Text { kind, body } => ReceivedMessage::Readable(Message::new(
                Channel::Matrix(room),
                Some(event_id),
                sender,
                kind,
                body,
            )),
            Self::Attachment { attachment } => ReceivedMessage::Attachment(AttachmentMessage::new(
                room, event_id, sender, attachment,
            )),
        }
    }
}

pub fn message_content(msgtype: &MessageType) -> Option<MatrixContent> {
    let attachment_kind = match msgtype {
        MessageType::Image(_) => Some(AttachmentKind::Image),
        MessageType::Video(_) => Some(AttachmentKind::Video),
        MessageType::Audio(_) => Some(AttachmentKind::Audio),
        MessageType::File(_) => Some(AttachmentKind::File),
        _ => None,
    };
    if let Some(kind) = attachment_kind {
        let content = serde_json::to_string(msgtype).ok()?;
        return Some(MatrixContent::Attachment {
            attachment: MatrixAttachment::new(kind, &content).ok()?,
        });
    }
    let (kind, body) = match msgtype {
        MessageType::Emote(emote) => (MessageKind::Action, emote.body.clone()),
        msgtype => (MessageKind::Normal, msgtype.body().to_owned()),
    };
    Some(MatrixContent::Text {
        kind,
        body: MessageBody::new(&body).ok()?,
    })
}

fn known_room(client: &Client, room: &MatrixRoom) -> anyhow::Result<Room> {
    let room_id = RoomId::parse(room.id())?;
    client
        .get_room(&room_id)
        .with_context(|| format!("unknown room {room_id}"))
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::events::room::ImageInfo;
    use matrix_sdk::ruma::events::room::message::ImageMessageEventContent;
    use matrix_sdk::ruma::{owned_mxc_uri, uint};

    use super::*;

    #[test]
    fn reads_back_the_attachment_it_stored() {
        let mut info = ImageInfo::new();
        info.mimetype = Some("image/png".to_owned());
        info.size = Some(uint!(2048));
        let mut image = ImageMessageEventContent::plain(
            "look at this".to_owned(),
            owned_mxc_uri!("mxc://example.org/abc"),
        )
        .info(Some(Box::new(info)));
        image.filename = Some("cat.png".to_owned());

        let Some(MatrixContent::Attachment { attachment }) =
            message_content(&MessageType::Image(image))
        else {
            panic!("an image is an attachment");
        };
        assert_eq!(attachment.kind(), AttachmentKind::Image);

        let stored: StoredAttachment = serde_json::from_str(attachment.content()).unwrap();
        let info = stored.info.unwrap();
        assert_eq!(stored.filename.as_deref(), Some("cat.png"));
        assert_eq!(stored.body, "look at this");
        assert_eq!(info.mimetype.as_deref(), Some("image/png"));
        assert_eq!(info.size, Some(uint!(2048)));
        let MediaSource::Plain(uri) = stored.source else {
            panic!("the image isn't encrypted");
        };
        assert_eq!(uri, owned_mxc_uri!("mxc://example.org/abc"));
    }
}
