use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::event_handler::RawEvent;
use matrix_sdk::ruma::events::room::encrypted::{
    EncryptedEventScheme, OriginalSyncRoomEncryptedEvent,
};
use matrix_sdk::ruma::events::room::member::StrippedRoomMemberEvent;
use matrix_sdk::ruma::events::room::message::OriginalSyncRoomMessageEvent;
use matrix_sdk::ruma::{EventId, OwnedRoomId};
use matrix_sdk::{Client, LoopCtrl, Room, RoomState};
use tokio::sync::Notify;

use crate::application::commands::receive_matrix_event::{
    ReceiveMatrixEvent, ReceiveMatrixEventHandler,
};
use crate::application::ports::{ConnectionHealth, DeliveryWaker};
use crate::domain::{MatrixEventId, MatrixRoom, MegolmSessionId, Network};

pub struct MatrixEntrypoint {
    pub client: Client,
    pub rooms: Vec<OwnedRoomId>,
    pub skip_backlog: bool,
    pub receive_matrix_event: Arc<ReceiveMatrixEventHandler>,
    pub inbox: Arc<Notify>,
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

        tokio::join!(self.sync(), self.wake_inbox_on_room_keys());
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

    async fn wake_inbox_on_room_keys(&self) {
        loop {
            match self.client.encryption().room_keys_received_stream().await {
                Some(room_keys) => {
                    let mut room_keys = std::pin::pin!(room_keys);
                    while room_keys.next().await.is_some() {
                        self.inbox.notify_one();
                    }
                }
                None => tracing::warn!("encryption isn't set up, can't watch for room keys"),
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

        let handler = self.receive_matrix_event.clone();
        let inbox = self.inbox.clone();
        let bridged = rooms.clone();
        self.client.add_event_handler(
            move |event: OriginalSyncRoomMessageEvent,
                  room: Room,
                  client: Client,
                  raw: RawEvent| {
                let handler = handler.clone();
                let inbox = inbox.clone();
                let bridged = bridged.clone();
                async move {
                    if !bridged.contains(room.room_id()) || client.user_id() == Some(&event.sender)
                    {
                        return;
                    }
                    receive(&handler, &inbox, &room, &event.event_id, None, &raw).await;
                }
            },
        );

        let handler = self.receive_matrix_event.clone();
        let inbox = self.inbox.clone();
        let bridged = rooms.clone();
        self.client.add_event_handler(
            move |event: OriginalSyncRoomEncryptedEvent,
                  room: Room,
                  client: Client,
                  raw: RawEvent| {
                let handler = handler.clone();
                let inbox = inbox.clone();
                let bridged = bridged.clone();
                async move {
                    if !bridged.contains(room.room_id()) || client.user_id() == Some(&event.sender)
                    {
                        return;
                    }
                    let EncryptedEventScheme::MegolmV1AesSha2(content) = &event.content.scheme
                    else {
                        return;
                    };
                    let session_id = Some(content.session_id.as_str());
                    receive(&handler, &inbox, &room, &event.event_id, session_id, &raw).await;
                }
            },
        );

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

async fn receive(
    handler: &ReceiveMatrixEventHandler,
    inbox: &Notify,
    room: &Room,
    event_id: &EventId,
    session_id: Option<&str>,
    raw: &RawEvent,
) {
    match try_receive(handler, room, event_id, session_id, raw).await {
        Ok(()) => inbox.notify_one(),
        Err(error) => tracing::error!(
            room_id = %room.room_id(),
            %event_id,
            "receiving matrix event failed: {error:#}"
        ),
    }
}

async fn try_receive(
    handler: &ReceiveMatrixEventHandler,
    room: &Room,
    event_id: &EventId,
    session_id: Option<&str>,
    raw: &RawEvent,
) -> crate::errors::Result<()> {
    handler
        .handle(ReceiveMatrixEvent {
            room: MatrixRoom::new(room.room_id().as_str())?,
            event_id: MatrixEventId::new(event_id.as_str())?,
            session_id: session_id.map(MegolmSessionId::new).transpose()?,
            payload: raw.get().to_owned(),
        })
        .await
}
