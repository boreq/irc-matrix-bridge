use std::sync::Arc;
use std::time::Duration;

use crate::application::ports::{
    Clock, ConnectionHealth, DeliveryWaker, MessageDecryptor, MessageRepository,
};
use crate::domain::{MatrixRoom, Network, PendingDecryption, ReceivedMessage, RetryPolicy};

const MAX_ATTEMPTS: u32 = 6;

pub enum DecryptStoredMessages {
    RoomKeysArrived { room: MatrixRoom },
    RetryDue,
}

pub struct DecryptStoredMessagesHandler {
    repository: Arc<dyn MessageRepository>,
    decryptor: Arc<dyn MessageDecryptor>,
    waker: Arc<dyn DeliveryWaker>,
    health: Arc<dyn ConnectionHealth>,
    clock: Arc<dyn Clock>,
    retry: RetryPolicy,
}

impl DecryptStoredMessagesHandler {
    pub fn new(
        repository: Arc<dyn MessageRepository>,
        decryptor: Arc<dyn MessageDecryptor>,
        waker: Arc<dyn DeliveryWaker>,
        health: Arc<dyn ConnectionHealth>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            repository,
            decryptor,
            waker,
            health,
            clock,
            retry: RetryPolicy::new(Duration::from_secs(60), Duration::from_secs(16 * 60)),
        }
    }

    pub async fn handle(&self, command: DecryptStoredMessages) -> anyhow::Result<()> {
        let (pending, count_failures) = match command {
            DecryptStoredMessages::RoomKeysArrived { room } => {
                (self.repository.pending_decryptions(&room).await?, false)
            }
            DecryptStoredMessages::RetryDue => {
                let Some(last_sync) = self.health.last_healthy(&Network::Matrix) else {
                    return Ok(());
                };
                (self.repository.due_decryptions(last_sync).await?, true)
            }
        };
        for pending in pending {
            match self.decryptor.decrypt(pending.message()).await {
                Ok(decrypted) => self.resolve(&pending, decrypted).await?,
                Err(error) if count_failures => self.retry_later(&pending, error).await?,
                Err(error) => tracing::debug!(
                    room_id = pending.message().room().id(),
                    event_id = pending.message().event_id().as_str(),
                    "can't decrypt stored message yet: {error:#}"
                ),
            }
        }
        Ok(())
    }

    async fn resolve(
        &self,
        pending: &PendingDecryption,
        decrypted: Option<ReceivedMessage>,
    ) -> anyhow::Result<()> {
        match decrypted {
            Some(message) => {
                self.repository
                    .store_resolved(pending.id(), &message)
                    .await?
            }
            None => {
                self.repository
                    .mark_delivered(pending.id(), self.clock.now())
                    .await?
            }
        }
        self.waker.wake(&pending.destination().network());
        Ok(())
    }

    async fn retry_later(
        &self,
        pending: &PendingDecryption,
        error: anyhow::Error,
    ) -> anyhow::Result<()> {
        let room_id = pending.message().room().id();
        let event_id = pending.message().event_id().as_str();
        let attempts = pending.attempts() + 1;
        if attempts >= MAX_ATTEMPTS {
            tracing::warn!(
                room_id,
                event_id,
                attempts,
                "giving up on decrypting stored message: {error:#}"
            );
            return self
                .resolve(
                    pending,
                    Some(ReceivedMessage::Readable(pending.message().undecryptable())),
                )
                .await;
        }
        tracing::debug!(
            room_id,
            event_id,
            attempts,
            "can't decrypt stored message yet: {error:#}"
        );
        let at = self.clock.now() + self.retry.delay_after(attempts);
        self.repository
            .schedule_retry(pending.id(), attempts, at, &format!("{error:#}"))
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;

    use super::*;
    use crate::application::ports::StoreOutcome;
    use crate::domain::time::DateTime;
    use crate::domain::{
        Channel, Delivery, EncryptedMatrixEvent, EncryptedMessage, IrcChannel, IrcChannelName,
        IrcNetworkName, MatrixEventId, MessageBody, MessageId, MessageKind, ReceivedMessage,
        SenderName,
    };
    use uuid::Uuid;

    #[derive(Default)]
    struct FakeRepository {
        pending: Mutex<Vec<PendingDecryption>>,
        due_at: Mutex<Option<DateTime>>,
        decrypted: Mutex<Vec<(MessageId, String)>>,
        delivered: Mutex<Vec<MessageId>>,
        retried: Mutex<Vec<(MessageId, u32, DateTime)>>,
    }

    #[async_trait]
    impl MessageRepository for FakeRepository {
        async fn store(
            &self,
            _: MessageId,
            _: &ReceivedMessage,
            _: &Channel,
            _: DateTime,
        ) -> anyhow::Result<StoreOutcome> {
            unimplemented!()
        }

        async fn pending_channels(&self, _: &Network) -> anyhow::Result<Vec<Channel>> {
            unimplemented!()
        }

        async fn next_delivery(&self, _: &Channel) -> anyhow::Result<Option<Delivery>> {
            unimplemented!()
        }

        async fn mark_delivered(&self, id: MessageId, _: DateTime) -> anyhow::Result<()> {
            self.delivered.lock().unwrap().push(id);
            Ok(())
        }

        async fn schedule_retry(
            &self,
            id: MessageId,
            attempts: u32,
            next_attempt_at: DateTime,
            _: &str,
        ) -> anyhow::Result<()> {
            self.retried
                .lock()
                .unwrap()
                .push((id, attempts, next_attempt_at));
            Ok(())
        }

        async fn pending_decryptions(
            &self,
            room: &MatrixRoom,
        ) -> anyhow::Result<Vec<PendingDecryption>> {
            Ok(self
                .pending
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.message().room() == room)
                .cloned()
                .collect())
        }

        async fn due_decryptions(&self, at: DateTime) -> anyhow::Result<Vec<PendingDecryption>> {
            *self.due_at.lock().unwrap() = Some(at);
            Ok(self.pending.lock().unwrap().clone())
        }

        async fn store_resolved(
            &self,
            id: MessageId,
            message: &ReceivedMessage,
        ) -> anyhow::Result<()> {
            let ReceivedMessage::Readable(message) = message else {
                anyhow::bail!("not readable");
            };
            self.decrypted
                .lock()
                .unwrap()
                .push((id, message.relay_text()));
            Ok(())
        }
    }

    struct FakeDecryptor;

    #[async_trait]
    impl MessageDecryptor for FakeDecryptor {
        async fn decrypt(
            &self,
            message: &EncryptedMessage,
        ) -> anyhow::Result<Option<ReceivedMessage>> {
            match message.event().as_str() {
                "missing key" => anyhow::bail!("missing room key"),
                "reaction" => Ok(None),
                text => Ok(Some(ReceivedMessage::Readable(
                    message.decrypted(MessageKind::Normal, MessageBody::new(text).unwrap()),
                ))),
            }
        }
    }

    #[derive(Default)]
    struct FakeWaker {
        woken: Mutex<Vec<Network>>,
    }

    impl DeliveryWaker for FakeWaker {
        fn wake(&self, network: &Network) {
            self.woken.lock().unwrap().push(network.clone());
        }
    }

    struct FakeHealth {
        last_sync: Option<DateTime>,
    }

    impl ConnectionHealth for FakeHealth {
        fn record_healthy(&self, _: &Network) {
            unimplemented!()
        }

        fn last_healthy(&self, network: &Network) -> Option<DateTime> {
            assert_eq!(network, &Network::Matrix);
            self.last_sync
        }
    }

    struct FixedClock;

    impl Clock for FixedClock {
        fn now(&self) -> DateTime {
            at(NOW)
        }
    }

    const NOW: i64 = 1_000_000;
    const MINUTE: i64 = 60 * 1_000;

    fn at(unix_millis: i64) -> DateTime {
        DateTime::from_unix_millis(unix_millis).unwrap()
    }

    fn room() -> MatrixRoom {
        MatrixRoom::new("!room").unwrap()
    }

    fn destination() -> Channel {
        Channel::Irc(IrcChannel::new(
            IrcNetworkName::new("test"),
            IrcChannelName::new("#chan").unwrap(),
        ))
    }

    fn id(n: u128) -> MessageId {
        MessageId::new(Uuid::from_u128(n))
    }

    fn pending(n: u128, event: &str, attempts: u32) -> PendingDecryption {
        pending_in(room(), n, event, attempts)
    }

    fn pending_in(room: MatrixRoom, n: u128, event: &str, attempts: u32) -> PendingDecryption {
        PendingDecryption::new(
            id(n),
            EncryptedMessage::new(
                room,
                MatrixEventId::new(&format!("${n}")).unwrap(),
                SenderName::new("alice").unwrap(),
                EncryptedMatrixEvent::new(event).unwrap(),
            ),
            destination(),
            attempts,
        )
    }

    async fn handle(
        repository: &Arc<FakeRepository>,
        waker: &Arc<FakeWaker>,
        last_sync: Option<DateTime>,
        command: DecryptStoredMessages,
    ) {
        DecryptStoredMessagesHandler::new(
            repository.clone(),
            Arc::new(FakeDecryptor),
            waker.clone(),
            Arc::new(FakeHealth { last_sync }),
            Arc::new(FixedClock),
        )
        .handle(command)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn retries_messages_due_by_the_last_sync_and_wakes_their_destination() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![
            pending(1, "hello", 0),
            pending(2, "missing key", 0),
            pending(3, "reaction", 0),
            pending(4, "bye", 0),
        ];
        let waker = Arc::new(FakeWaker::default());

        handle(
            &repository,
            &waker,
            Some(at(500)),
            DecryptStoredMessages::RetryDue,
        )
        .await;

        assert_eq!(*repository.due_at.lock().unwrap(), Some(at(500)));
        assert_eq!(
            *repository.decrypted.lock().unwrap(),
            vec![
                (id(1), "<alice> hello".to_owned()),
                (id(4), "<alice> bye".to_owned())
            ]
        );
        assert_eq!(*repository.delivered.lock().unwrap(), vec![id(3)]);
        assert_eq!(
            *repository.retried.lock().unwrap(),
            vec![(id(2), 1, at(NOW + MINUTE))]
        );
        assert_eq!(
            *waker.woken.lock().unwrap(),
            vec![destination().network(); 3]
        );
    }

    #[tokio::test]
    async fn waits_for_a_matrix_sync_before_retrying() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![pending(1, "missing key", 0)];
        let waker = Arc::new(FakeWaker::default());

        handle(&repository, &waker, None, DecryptStoredMessages::RetryDue).await;

        assert_eq!(*repository.due_at.lock().unwrap(), None);
        assert!(repository.retried.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn backs_off_and_relays_a_placeholder_after_the_sixth_failed_attempt() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() =
            vec![pending(1, "missing key", 4), pending(2, "missing key", 5)];
        let waker = Arc::new(FakeWaker::default());

        handle(
            &repository,
            &waker,
            Some(at(NOW)),
            DecryptStoredMessages::RetryDue,
        )
        .await;

        assert_eq!(
            *repository.retried.lock().unwrap(),
            vec![(id(1), 5, at(NOW + 16 * MINUTE))]
        );
        assert_eq!(
            *repository.decrypted.lock().unwrap(),
            vec![(id(2), "<alice> [unable to decrypt]".to_owned())]
        );
        assert_eq!(*waker.woken.lock().unwrap(), vec![destination().network()]);
    }

    #[tokio::test]
    async fn room_keys_arriving_retry_that_rooms_messages_without_counting_failures() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![
            pending(1, "missing key", 5),
            pending(2, "hello", 0),
            pending_in(MatrixRoom::new("!other").unwrap(), 3, "bye", 0),
        ];
        let waker = Arc::new(FakeWaker::default());

        handle(
            &repository,
            &waker,
            None,
            DecryptStoredMessages::RoomKeysArrived { room: room() },
        )
        .await;

        assert_eq!(
            *repository.decrypted.lock().unwrap(),
            vec![(id(2), "<alice> hello".to_owned())]
        );
        assert!(repository.retried.lock().unwrap().is_empty());
        assert!(repository.delivered.lock().unwrap().is_empty());
    }
}
