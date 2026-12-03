use std::path::Path;

use anyhow::{Context, bail};
use async_trait::async_trait;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::ruma::api::client::session::login;
use matrix_sdk::ruma::events::room::encrypted::OriginalSyncRoomEncryptedEvent;
use matrix_sdk::ruma::events::room::message::{
    MessageType, OriginalSyncRoomMessageEvent, RoomMessageEventContent,
};
use matrix_sdk::ruma::events::{
    AnySyncMessageLikeEvent, AnySyncTimelineEvent, SyncMessageLikeEvent,
};
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{OwnedTransactionId, RoomId};
use matrix_sdk::store::RoomLoadSettings;
use matrix_sdk::utils::UrlOrQuery;
use matrix_sdk::{Client, Room, RoomState};

use crate::application::ports::{MatrixEventReader, MessageSender, ReadMatrixEvent};
use crate::config::MatrixConfig;
use crate::domain::{
    Channel, Delivery, MatrixEventId, MatrixRoom, Message, MessageBody, MessageKind,
    ReceivedMatrixEvent,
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
    async fn send(&self, delivery: &Delivery) -> anyhow::Result<()> {
        let Channel::Matrix(room) = delivery.destination() else {
            bail!("{} is not a matrix room", delivery.destination());
        };
        let room_id = RoomId::parse(room.id())?;
        let Some(room) = self.client.get_room(&room_id) else {
            bail!("unknown room {room_id}");
        };
        if room.state() != RoomState::Joined {
            bail!("not joined to {room_id}");
        }

        let txn_id = OwnedTransactionId::from(format!("irc-bridge-{}", delivery.id()));
        room.send(RoomMessageEventContent::text_plain(
            delivery.message().relay_text(),
        ))
        .with_transaction_id(txn_id)
        .await?;
        Ok(())
    }
}

pub struct MatrixClientEventReader {
    client: Client,
}

impl MatrixClientEventReader {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    async fn read_event(&self, event: &ReceivedMatrixEvent) -> anyhow::Result<ReadMatrixEvent> {
        let room_id = RoomId::parse(event.room().id())?;
        let room = self
            .client
            .get_room(&room_id)
            .with_context(|| format!("unknown room {room_id}"))?;

        let raw: Raw<AnySyncTimelineEvent> = match event.session_id() {
            None => Raw::from_json_string(event.payload().to_owned())?,
            Some(_) => {
                let encrypted = Raw::<OriginalSyncRoomEncryptedEvent>::from_json_string(
                    event.payload().to_owned(),
                )?;
                let decrypted = room.decrypt_event(&encrypted, None).await?;
                if decrypted.kind.is_utd() {
                    return Ok(ReadMatrixEvent::Undecryptable);
                }
                decrypted.into_raw()
            }
        };

        let Ok(AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
            SyncMessageLikeEvent::Original(message),
        ))) = raw.deserialize()
        else {
            return Ok(ReadMatrixEvent::NotRelayed);
        };
        Ok(match relayed_message(&message, &room).await? {
            Some(message) => ReadMatrixEvent::Message(message),
            None => ReadMatrixEvent::NotRelayed,
        })
    }
}

#[async_trait]
impl MatrixEventReader for MatrixClientEventReader {
    async fn read(&self, event: &ReceivedMatrixEvent) -> crate::errors::Result<ReadMatrixEvent> {
        Ok(self.read_event(event).await?)
    }
}

async fn relayed_message(
    event: &OriginalSyncRoomMessageEvent,
    room: &Room,
) -> anyhow::Result<Option<Message>> {
    let (kind, body) = match &event.content.msgtype {
        MessageType::Emote(emote) => (MessageKind::Action, emote.body.clone()),
        msgtype @ (MessageType::Image(_)
        | MessageType::File(_)
        | MessageType::Video(_)
        | MessageType::Audio(_)) => (
            MessageKind::Normal,
            format!(
                "[{}] {}",
                msgtype.msgtype().trim_start_matches("m."),
                msgtype.body()
            ),
        ),
        msgtype => (MessageKind::Normal, msgtype.body().to_owned()),
    };
    let Ok(body) = MessageBody::new(&body) else {
        return Ok(None);
    };

    let sender = match room.get_member_no_sync(&event.sender).await {
        Ok(Some(member)) => member.name().to_owned(),
        _ => event.sender.localpart().to_owned(),
    };

    Ok(Some(Message::new(
        Channel::Matrix(MatrixRoom::new(room.room_id().as_str())?),
        Some(MatrixEventId::new(event.event_id.as_str())?),
        sender,
        kind,
        body,
    )))
}
