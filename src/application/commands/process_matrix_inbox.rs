use std::collections::HashSet;
use std::sync::Arc;

use crate::application::commands::store_received_message::{
    StoreReceivedMessage, StoreReceivedMessageHandler,
};
use crate::application::ports::{Clock, MatrixEventReader, MatrixInboxRepository, ReadMatrixEvent};
use crate::domain::time::DateTime;
use crate::domain::{MatrixRoom, ReceivedMatrixEvent};
use crate::errors::Result;

pub struct ProcessMatrixInbox;

pub struct ProcessMatrixInboxHandler {
    inbox: Arc<dyn MatrixInboxRepository>,
    reader: Arc<dyn MatrixEventReader>,
    store_received_message: Arc<StoreReceivedMessageHandler>,
    clock: Arc<dyn Clock>,
}

impl ProcessMatrixInboxHandler {
    pub fn new(
        inbox: Arc<dyn MatrixInboxRepository>,
        reader: Arc<dyn MatrixEventReader>,
        store_received_message: Arc<StoreReceivedMessageHandler>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            inbox,
            reader,
            store_received_message,
            clock,
        }
    }

    pub async fn handle(&self, _command: ProcessMatrixInbox) -> Result<Option<DateTime>> {
        let now = self.clock.now();
        let mut waiting_rooms: HashSet<MatrixRoom> = HashSet::new();
        let mut next_attempt_at: Option<DateTime> = None;
        for event in self.inbox.inbox().await? {
            if waiting_rooms.contains(event.room()) {
                continue;
            }
            if self.process(&event, now).await? {
                self.inbox.remove_from_inbox(event.event_id()).await?;
            } else {
                let at = event.room_key_wait_ends_at();
                waiting_rooms.insert(event.room().clone());
                next_attempt_at = Some(next_attempt_at.map_or(at, |current| current.min(at)));
            }
        }
        Ok(next_attempt_at)
    }

    async fn process(&self, event: &ReceivedMatrixEvent, now: DateTime) -> Result<bool> {
        let wait_is_over = event.room_key_wait_ends_at() <= now;
        let room_id = event.room().id();
        let event_id = event.event_id().as_str();
        match self.reader.read(event).await {
            Ok(ReadMatrixEvent::Message(message)) => {
                self.store_received_message
                    .handle(StoreReceivedMessage { message })
                    .await?;
                Ok(true)
            }
            Ok(ReadMatrixEvent::NotRelayed) => Ok(true),
            Ok(ReadMatrixEvent::Undecryptable) if wait_is_over => {
                tracing::warn!(
                    room_id,
                    event_id,
                    "dropping message, its room key didn't arrive in time"
                );
                Ok(true)
            }
            Ok(ReadMatrixEvent::Undecryptable) => Ok(false),
            Err(error) if wait_is_over => {
                tracing::error!(room_id, event_id, "dropping message: {error:#}");
                Ok(true)
            }
            Err(error) => {
                tracing::warn!(
                    room_id,
                    event_id,
                    "reading message failed, will retry: {error:#}"
                );
                Ok(false)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;

    use super::*;
    use crate::adapters::sqlite::SqliteMessageRepository;
    use crate::application::ports::{DeliveryWaker, MessageRepository};
    use crate::domain::{
        Bridge, BridgeName, Bridges, Channel, IrcChannel, IrcChannelName, IrcNetworkName,
        MatrixEventId, MegolmSessionId, Message, MessageBody, MessageKind, Network,
    };

    #[derive(Default)]
    struct FakeReader {
        outcomes: Mutex<HashMap<MatrixEventId, ReadMatrixEvent>>,
    }

    impl FakeReader {
        fn set(&self, event_id: &str, outcome: ReadMatrixEvent) {
            self.outcomes
                .lock()
                .unwrap()
                .insert(MatrixEventId::new(event_id).unwrap(), outcome);
        }
    }

    #[async_trait]
    impl MatrixEventReader for FakeReader {
        async fn read(&self, event: &ReceivedMatrixEvent) -> Result<ReadMatrixEvent> {
            Ok(self
                .outcomes
                .lock()
                .unwrap()
                .get(event.event_id())
                .cloned()
                .unwrap_or(ReadMatrixEvent::Undecryptable))
        }
    }

    struct SettableClock {
        now: Mutex<DateTime>,
    }

    impl Clock for SettableClock {
        fn now(&self) -> DateTime {
            *self.now.lock().unwrap()
        }
    }

    struct NoopWaker;

    impl DeliveryWaker for NoopWaker {
        fn wake(&self, _network: &Network) {}
    }

    struct Fixture {
        repository: Arc<SqliteMessageRepository>,
        reader: Arc<FakeReader>,
        clock: Arc<SettableClock>,
        handler: ProcessMatrixInboxHandler,
    }

    impl Fixture {
        fn new() -> Self {
            let bridge = |name: &str, room: &str, channel: &str| {
                Bridge::new(
                    BridgeName::new(name).unwrap(),
                    MatrixRoom::new(room).unwrap(),
                    IrcChannel::new(
                        IrcNetworkName::new("libera"),
                        IrcChannelName::new(channel).unwrap(),
                    ),
                )
            };
            let bridges = Arc::new(
                Bridges::new(vec![bridge("a", "!a", "#a"), bridge("b", "!b", "#b")]).unwrap(),
            );
            let repository = Arc::new(SqliteMessageRepository::in_memory().unwrap());
            let reader = Arc::new(FakeReader::default());
            let clock = Arc::new(SettableClock {
                now: Mutex::new(at(0)),
            });
            let store_received_message = Arc::new(StoreReceivedMessageHandler::new(
                bridges,
                repository.clone(),
                Arc::new(NoopWaker),
                clock.clone(),
            ));
            let handler = ProcessMatrixInboxHandler::new(
                repository.clone(),
                reader.clone(),
                store_received_message,
                clock.clone(),
            );
            Self {
                repository,
                reader,
                clock,
                handler,
            }
        }

        async fn receive(&self, room: &str, event_id: &str, encrypted: bool) {
            let event = ReceivedMatrixEvent::new(
                MatrixRoom::new(room).unwrap(),
                MatrixEventId::new(event_id).unwrap(),
                encrypted.then(|| MegolmSessionId::new("session").unwrap()),
                "{}".into(),
                self.clock.now(),
            )
            .unwrap();
            self.repository.append_to_inbox(&event).await.unwrap();
        }

        fn readable(&self, room: &str, event_id: &str, body: &str) {
            self.reader.set(
                event_id,
                ReadMatrixEvent::Message(Message::new(
                    Channel::Matrix(MatrixRoom::new(room).unwrap()),
                    Some(MatrixEventId::new(event_id).unwrap()),
                    "alice".into(),
                    MessageKind::Normal,
                    MessageBody::new(body).unwrap(),
                )),
            );
        }

        async fn process(&self) -> Option<DateTime> {
            self.handler.handle(ProcessMatrixInbox).await.unwrap()
        }

        async fn relayed_to(&self, channel: &str) -> Vec<String> {
            let destination = Channel::Irc(IrcChannel::new(
                IrcNetworkName::new("libera"),
                IrcChannelName::new(channel).unwrap(),
            ));
            let mut bodies = Vec::new();
            while let Some(delivery) = self.repository.next_delivery(&destination).await.unwrap() {
                bodies.push(delivery.message().body().as_str().to_owned());
                self.repository
                    .mark_delivered(delivery.id(), at(0))
                    .await
                    .unwrap();
            }
            bodies
        }
    }

    fn at(unix_millis: i64) -> DateTime {
        DateTime::from_unix_millis(unix_millis).unwrap()
    }

    #[tokio::test]
    async fn undecryptable_message_holds_back_its_room_until_its_key_arrives() {
        let fixture = Fixture::new();
        fixture.receive("!a", "$first", true).await;
        fixture.receive("!a", "$second", false).await;
        fixture.receive("!b", "$other", false).await;
        fixture.readable("!a", "$second", "second");
        fixture.readable("!b", "$other", "other room");

        assert_eq!(
            fixture.process().await,
            Some(at(0) + Duration::from_secs(300))
        );
        assert_eq!(fixture.relayed_to("#b").await, vec!["other room"]);

        fixture.readable("!a", "$first", "first");
        assert_eq!(fixture.process().await, None);
        assert_eq!(fixture.relayed_to("#a").await, vec!["first", "second"]);
        assert!(fixture.repository.inbox().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn drops_undecryptable_message_once_the_wait_is_over() {
        let fixture = Fixture::new();
        fixture.receive("!a", "$first", true).await;
        fixture.receive("!a", "$reaction", true).await;
        fixture.receive("!a", "$second", false).await;
        fixture.reader.set("$reaction", ReadMatrixEvent::NotRelayed);
        fixture.readable("!a", "$second", "second");

        *fixture.clock.now.lock().unwrap() = at(0) + Duration::from_secs(299);
        assert!(fixture.process().await.is_some());
        assert!(fixture.relayed_to("#a").await.is_empty());

        *fixture.clock.now.lock().unwrap() = at(0) + Duration::from_secs(300);
        assert_eq!(fixture.process().await, None);
        assert_eq!(fixture.relayed_to("#a").await, vec!["second"]);
        assert!(fixture.repository.inbox().await.unwrap().is_empty());
    }
}
