use std::collections::HashSet;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::event_handler::RawEvent;
use matrix_sdk::ruma::events::room::encrypted::OriginalSyncRoomEncryptedEvent;
use matrix_sdk::ruma::events::room::member::{
    MembershipChange as MatrixMembershipChange, OriginalSyncRoomMemberEvent,
    StrippedRoomMemberEvent,
};
use matrix_sdk::ruma::events::room::message::OriginalSyncRoomMessageEvent;
use matrix_sdk::ruma::events::{AnySyncStateEvent, AnySyncTimelineEvent, SyncStateEvent};
use matrix_sdk::ruma::{EventId, OwnedRoomId, RoomId, UserId};
use matrix_sdk::{Client, LoopCtrl, Room, RoomState};
use tokio::time::MissedTickBehavior;

use crate::adapters::matrix::message_content;
use crate::application::commands::decrypt_stored_messages::{
    DecryptStoredMessages, DecryptStoredMessagesHandler,
};
use crate::application::commands::store_received_message::{
    StoreReceivedMessage, StoreReceivedMessageHandler,
};
use crate::application::ports::{ConnectionHealth, DeliveryWaker};
use crate::domain::{
    Channel, EncryptedMatrixEvent, EncryptedMessage, MatrixEventId, MatrixRoom, MembershipChange,
    Message, Network, ReceivedMessage, SenderName,
};
use crate::errors::Result;

const DECRYPTION_RETRY_INTERVAL: Duration = Duration::from_secs(60);

pub struct MatrixEntrypoint {
    pub client: Client,
    pub rooms: Vec<OwnedRoomId>,
    pub skip_backlog: bool,
    pub store_received_message: Arc<StoreReceivedMessageHandler>,
    pub decrypt_stored_messages: Arc<DecryptStoredMessagesHandler>,
    pub waker: Arc<dyn DeliveryWaker>,
    pub health: Arc<dyn ConnectionHealth>,
}

impl MatrixEntrypoint {
    pub async fn run(self) {
        if self.skip_backlog {
            match self.client.sync_once(SyncSettings::default()).await {
                Ok(_) => self.health.record_healthy(&Network::Matrix),
                Err(error) => tracing::warn!("initial matrix sync failed: {error}"),
            }
        }

        self.join_rooms().await;
        self.register_handlers();
        tokio::join!(self.decrypt_stored_messages(), self.sync());
    }

    async fn decrypt_stored_messages(&self) {
        let room_keys = self.client.encryption().room_keys_received_stream().await;
        if room_keys.is_none() {
            tracing::warn!(
                "no room key stream, stored encrypted messages are only retried with backoff"
            );
        }
        let mut room_keys = pin!(futures::stream::iter(room_keys).flatten());
        let mut retries = tokio::time::interval(DECRYPTION_RETRY_INTERVAL);
        retries.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                Some(keys) = room_keys.next() => {
                    let rooms: HashSet<OwnedRoomId> = match keys {
                        Ok(keys) => keys.into_iter().map(|key| key.room_id).collect(),
                        Err(error) => {
                            tracing::debug!("missed room key notifications, retrying every room: {error}");
                            self.rooms.iter().cloned().collect()
                        }
                    };
                    for room in rooms {
                        self.room_keys_arrived(&room).await;
                    }
                }
                _ = retries.tick() => self.decrypt(DecryptStoredMessages::RetryDue).await,
            }
        }
    }

    async fn room_keys_arrived(&self, room_id: &RoomId) {
        match MatrixRoom::new(room_id.as_str()) {
            Ok(room) => {
                self.decrypt(DecryptStoredMessages::RoomKeysArrived { room })
                    .await
            }
            Err(error) => tracing::error!(%room_id, "{error:#}"),
        }
    }

    async fn decrypt(&self, command: DecryptStoredMessages) {
        if let Err(error) = self.decrypt_stored_messages.handle(command).await {
            tracing::error!("decrypting stored messages failed: {error:#}");
        }
    }

    async fn sync(&self) {
        loop {
            if let Err(error) = self
                .client
                .sync_with_callback(SyncSettings::default(), |_| async {
                    self.health.record_healthy(&Network::Matrix);
                    LoopCtrl::Continue
                })
                .await
            {
                tracing::warn!("matrix sync stopped: {error}, restarting");
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn join_rooms(&self) {
        for room_id in &self.rooms {
            let joined = self
                .client
                .get_room(room_id)
                .is_some_and(|room| room.state() == RoomState::Joined);
            if joined {
                continue;
            }
            match self.client.join_room_by_id(room_id).await {
                Ok(_) => tracing::info!(%room_id, "joined matrix room"),
                Err(error) => tracing::warn!(
                    %room_id,
                    "can't join matrix room yet, invite the bot: {error}"
                ),
            }
        }
        self.waker.wake(&Network::Matrix);
    }

    fn register_handlers(&self) {
        let rooms: Arc<HashSet<OwnedRoomId>> = Arc::new(self.rooms.iter().cloned().collect());

        let handler = self.store_received_message.clone();
        let bridged = rooms.clone();
        self.client.add_event_handler(
            move |event: OriginalSyncRoomMessageEvent, room: Room, client: Client| {
                let handler = handler.clone();
                let bridged = bridged.clone();
                async move {
                    if !bridged.contains(room.room_id()) || client.user_id() == Some(&event.sender)
                    {
                        return;
                    }
                    on_room_message(event, room, &handler).await;
                }
            },
        );

        let handler = self.store_received_message.clone();
        let bridged = rooms.clone();
        self.client.add_event_handler(
            move |event: OriginalSyncRoomEncryptedEvent,
                  raw: RawEvent,
                  room: Room,
                  client: Client| {
                let handler = handler.clone();
                let bridged = bridged.clone();
                async move {
                    if !bridged.contains(room.room_id()) || client.user_id() == Some(&event.sender)
                    {
                        return;
                    }
                    on_encrypted_message(event, raw, room, &handler).await;
                }
            },
        );

        for room_id in &self.rooms {
            let handler = self.store_received_message.clone();
            self.client.add_room_event_handler(
                room_id,
                move |event: AnySyncTimelineEvent, room: Room, client: Client| {
                    let handler = handler.clone();
                    async move {
                        let AnySyncTimelineEvent::State(AnySyncStateEvent::RoomMember(
                            SyncStateEvent::Original(event),
                        )) = event
                        else {
                            return;
                        };
                        if client.user_id() == Some(&event.state_key) {
                            return;
                        }
                        on_membership_change(event, room, &handler).await;
                    }
                },
            );
        }

        let waker = self.waker.clone();
        self.client.add_event_handler(
            move |event: StrippedRoomMemberEvent, room: Room, client: Client| {
                let waker = waker.clone();
                let bridged = rooms.clone();
                async move {
                    if Some(event.state_key.as_ref()) != client.user_id()
                        || !bridged.contains(room.room_id())
                    {
                        return;
                    }
                    match room.join().await {
                        Ok(()) => {
                            tracing::info!(room_id = %room.room_id(), "accepted invite");
                            waker.wake(&Network::Matrix);
                        }
                        Err(error) => {
                            tracing::warn!(room_id = %room.room_id(), "joining failed: {error}")
                        }
                    }
                }
            },
        );
    }
}

async fn on_room_message(
    event: OriginalSyncRoomMessageEvent,
    room: Room,
    handler: &StoreReceivedMessageHandler,
) {
    let Some((kind, body)) = message_content(&event.content.msgtype) else {
        return;
    };
    let sender = sender_name(&room, &event.sender).await;
    let message = origin(&room, &event.event_id).and_then(|(source, event_id)| {
        Ok(ReceivedMessage::Readable(Message::new(
            Channel::Matrix(source),
            Some(event_id),
            sender?,
            kind,
            body,
        )))
    });
    store(message, &room, handler).await;
}

async fn on_encrypted_message(
    event: OriginalSyncRoomEncryptedEvent,
    raw: RawEvent,
    room: Room,
    handler: &StoreReceivedMessageHandler,
) {
    let sender = sender_name(&room, &event.sender).await;
    let message = origin(&room, &event.event_id).and_then(|(source, event_id)| {
        Ok(ReceivedMessage::Encrypted(EncryptedMessage::new(
            source,
            event_id,
            sender?,
            EncryptedMatrixEvent::new(raw.get())?,
        )))
    });
    store(message, &room, handler).await;
}

async fn on_membership_change(
    event: OriginalSyncRoomMemberEvent,
    room: Room,
    handler: &StoreReceivedMessageHandler,
) {
    let moderator = || SenderName::new(event.sender.as_str());
    let change = match event.membership_change() {
        MatrixMembershipChange::Joined | MatrixMembershipChange::InvitationAccepted => {
            Ok(MembershipChange::Joined)
        }
        MatrixMembershipChange::Left => Ok(MembershipChange::Left),
        MatrixMembershipChange::Kicked => moderator().map(|by| MembershipChange::Kicked { by }),
        MatrixMembershipChange::Banned => moderator().map(|by| MembershipChange::Banned { by }),
        MatrixMembershipChange::KickedAndBanned => {
            moderator().map(|by| MembershipChange::KickedAndBanned { by })
        }
        _ => return,
    };
    let message = origin(&room, &event.event_id).and_then(|(source, event_id)| {
        Ok(ReceivedMessage::Readable(Message::membership_changed(
            Channel::Matrix(source),
            Some(event_id),
            SenderName::new(event.state_key.as_str())?,
            change?,
        )))
    });
    store(message, &room, handler).await;
}

async fn sender_name(room: &Room, user_id: &UserId) -> Result<SenderName> {
    let name = match room.get_member_no_sync(user_id).await {
        Ok(Some(member)) => member.name().to_owned(),
        _ => user_id.localpart().to_owned(),
    };
    SenderName::new(&name).or_else(|_| SenderName::new(user_id.as_str()))
}

fn origin(room: &Room, event_id: &EventId) -> Result<(MatrixRoom, MatrixEventId)> {
    Ok((
        MatrixRoom::new(room.room_id().as_str())?,
        MatrixEventId::new(event_id.as_str())?,
    ))
}

async fn store(
    message: Result<ReceivedMessage>,
    room: &Room,
    handler: &StoreReceivedMessageHandler,
) {
    let message = match message {
        Ok(message) => message,
        Err(error) => {
            tracing::error!(room_id = %room.room_id(), "{error:#}");
            return;
        }
    };
    if let Err(error) = handler.handle(StoreReceivedMessage { message }).await {
        tracing::error!(room_id = %room.room_id(), "storing message failed: {error:#}");
    }
}
