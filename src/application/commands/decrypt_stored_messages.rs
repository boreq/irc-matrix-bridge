use std::sync::Arc;

use crate::application::ports::{Clock, DeliveryWaker, MessageDecryptor, MessageRepository};
use crate::domain::MatrixRoom;

pub struct DecryptStoredMessages {
    pub room: MatrixRoom,
}

pub struct DecryptStoredMessagesHandler {
    repository: Arc<dyn MessageRepository>,
    decryptor: Arc<dyn MessageDecryptor>,
    waker: Arc<dyn DeliveryWaker>,
    clock: Arc<dyn Clock>,
}

impl DecryptStoredMessagesHandler {
    pub fn new(
        repository: Arc<dyn MessageRepository>,
        decryptor: Arc<dyn MessageDecryptor>,
        waker: Arc<dyn DeliveryWaker>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            repository,
            decryptor,
            waker,
            clock,
        }
    }

    pub async fn handle(&self, command: DecryptStoredMessages) -> anyhow::Result<()> {
        let now = self.clock.now();
        for pending in self.repository.pending_decryptions(&command.room).await? {
            let room_id = command.room.id();
            let event_id = pending.message().event_id().as_str();
            match self.decryptor.decrypt(pending.message()).await {
                Ok(Some(message)) => {
                    self.repository
                        .store_decrypted(pending.id(), &message)
                        .await?
                }
                Ok(None) => self.repository.mark_delivered(pending.id(), now).await?,
                Err(error) if pending.timed_out(now) => {
                    tracing::warn!(
                        room_id,
                        event_id,
                        "giving up on decrypting stored message: {error:#}"
                    );
                    self.repository
                        .store_decrypted(pending.id(), &pending.message().undecryptable())
                        .await?
                }
                Err(error) => {
                    tracing::debug!(
                        room_id,
                        event_id,
                        "can't decrypt stored message yet: {error:#}"
                    );
                    continue;
                }
            }
            self.waker.wake(&pending.destination().network());
        }
        Ok(())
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
        IrcNetworkName, MatrixEventId, Message, MessageBody, MessageId, MessageKind, Network,
        PendingDecryption, ReceivedMessage, SenderName,
    };
    use uuid::Uuid;

    #[derive(Default)]
    struct FakeRepository {
        pending: Mutex<Vec<PendingDecryption>>,
        decrypted: Mutex<Vec<(MessageId, String)>>,
        delivered: Mutex<Vec<MessageId>>,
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
            _: MessageId,
            _: u32,
            _: DateTime,
            _: &str,
        ) -> anyhow::Result<()> {
            unimplemented!()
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

        async fn store_decrypted(&self, id: MessageId, message: &Message) -> anyhow::Result<()> {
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
        async fn decrypt(&self, message: &EncryptedMessage) -> anyhow::Result<Option<Message>> {
            match message.event().as_str() {
                "missing key" => anyhow::bail!("missing room key"),
                "reaction" => Ok(None),
                text => Ok(Some(
                    message.decrypted(MessageKind::Normal, MessageBody::new(text).unwrap()),
                )),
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

    struct FixedClock {
        now: DateTime,
    }

    impl Clock for FixedClock {
        fn now(&self) -> DateTime {
            self.now
        }
    }

    const THIRTY_MINUTES: i64 = 30 * 60 * 1_000;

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

    fn pending(n: u128, event: &str) -> PendingDecryption {
        PendingDecryption::new(
            id(n),
            EncryptedMessage::new(
                room(),
                MatrixEventId::new(&format!("${n}")).unwrap(),
                SenderName::new("alice").unwrap(),
                EncryptedMatrixEvent::new(event).unwrap(),
            ),
            destination(),
            at(0),
        )
    }

    fn handler(
        repository: Arc<FakeRepository>,
        waker: Arc<FakeWaker>,
        now: DateTime,
    ) -> DecryptStoredMessagesHandler {
        DecryptStoredMessagesHandler::new(
            repository,
            Arc::new(FakeDecryptor),
            waker,
            Arc::new(FixedClock { now }),
        )
    }

    #[tokio::test]
    async fn stores_decrypted_messages_and_wakes_their_destination() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![
            pending(1, "hello"),
            pending(2, "missing key"),
            pending(3, "reaction"),
            pending(4, "bye"),
        ];
        let waker = Arc::new(FakeWaker::default());

        handler(repository.clone(), waker.clone(), at(0))
            .handle(DecryptStoredMessages { room: room() })
            .await
            .unwrap();

        assert_eq!(
            *repository.decrypted.lock().unwrap(),
            vec![
                (id(1), "<alice> hello".to_owned()),
                (id(4), "<alice> bye".to_owned())
            ]
        );
        assert_eq!(*repository.delivered.lock().unwrap(), vec![id(3)]);
        assert_eq!(
            *waker.woken.lock().unwrap(),
            vec![destination().network(); 3]
        );
    }

    #[tokio::test]
    async fn waits_up_to_thirty_minutes_for_a_missing_room_key() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![pending(1, "missing key")];
        let waker = Arc::new(FakeWaker::default());

        handler(repository.clone(), waker.clone(), at(THIRTY_MINUTES - 1))
            .handle(DecryptStoredMessages { room: room() })
            .await
            .unwrap();

        assert!(repository.decrypted.lock().unwrap().is_empty());
        assert!(repository.delivered.lock().unwrap().is_empty());
        assert!(waker.woken.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn relays_a_placeholder_once_thirty_minutes_have_passed() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![pending(1, "missing key")];
        let waker = Arc::new(FakeWaker::default());

        handler(repository.clone(), waker.clone(), at(THIRTY_MINUTES))
            .handle(DecryptStoredMessages { room: room() })
            .await
            .unwrap();

        assert_eq!(
            *repository.decrypted.lock().unwrap(),
            vec![(id(1), "<alice> [unable to decrypt]".to_owned())]
        );
        assert_eq!(*waker.woken.lock().unwrap(), vec![destination().network()]);
    }
}
