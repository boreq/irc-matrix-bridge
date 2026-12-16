use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};

use crate::application::ports::{
    AttachmentDownloader, Clock, FileHost, MessageRepository, MessageSender,
};
use crate::domain::time::DateTime;
use crate::domain::{
    ATTACHMENT_SIZE_LIMIT, AttachmentDownload, AttachmentMessage, Channel, Delivery, Message,
    Network, ReceivedMessage, RetryPolicy,
};

pub struct RelayStoredMessage {
    pub destination: Channel,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RelayStoredMessageOutcome {
    Delivered,
    AttachmentUploaded,
    RetryScheduled { at: DateTime },
    NotDue { at: DateTime },
    WaitingForDecryption,
    NothingPending,
}

pub struct RelayStoredMessageHandler {
    repository: Arc<dyn MessageRepository>,
    senders: HashMap<Network, Arc<dyn MessageSender>>,
    downloader: Arc<dyn AttachmentDownloader>,
    file_host: Arc<dyn FileHost>,
    clock: Arc<dyn Clock>,
    retry: RetryPolicy,
    send_timeout: Duration,
    upload_timeout: Duration,
}

impl RelayStoredMessageHandler {
    pub fn new(
        repository: Arc<dyn MessageRepository>,
        senders: HashMap<Network, Arc<dyn MessageSender>>,
        downloader: Arc<dyn AttachmentDownloader>,
        file_host: Arc<dyn FileHost>,
        clock: Arc<dyn Clock>,
        retry: RetryPolicy,
    ) -> Self {
        Self {
            repository,
            senders,
            downloader,
            file_host,
            clock,
            retry,
            send_timeout: Duration::from_secs(30),
            upload_timeout: Duration::from_secs(120),
        }
    }

    pub async fn handle(
        &self,
        command: RelayStoredMessage,
    ) -> anyhow::Result<RelayStoredMessageOutcome> {
        let destination = command.destination;
        let network = destination.network();
        let sender = self
            .senders
            .get(&network)
            .with_context(|| format!("no sender for network {network}"))?;

        let Some(delivery) = self.repository.next_delivery(&destination).await? else {
            return Ok(RelayStoredMessageOutcome::NothingPending);
        };
        let message = match delivery.message() {
            ReceivedMessage::Readable(message) => message,
            ReceivedMessage::Encrypted(_) => {
                return Ok(RelayStoredMessageOutcome::WaitingForDecryption);
            }
            ReceivedMessage::Attachment(attachment) => {
                return self.upload(&delivery, attachment).await;
            }
        };
        let now = self.clock.now();
        if delivery.next_attempt_at() > now {
            return Ok(RelayStoredMessageOutcome::NotDue {
                at: delivery.next_attempt_at(),
            });
        }

        let sent = tokio::time::timeout(
            self.send_timeout,
            sender.send(delivery.id(), message, &destination),
        )
        .await
        .unwrap_or_else(|_| Err(anyhow!("timed out")));
        match sent {
            Ok(()) => {
                self.repository.mark_delivered(delivery.id(), now).await?;
                Ok(RelayStoredMessageOutcome::Delivered)
            }
            Err(error) => self.retry_later(&delivery, now, format!("{error:#}")).await,
        }
    }

    async fn upload(
        &self,
        delivery: &Delivery,
        attachment: &AttachmentMessage,
    ) -> anyhow::Result<RelayStoredMessageOutcome> {
        let now = self.clock.now();
        if delivery.next_attempt_at() > now {
            return Ok(RelayStoredMessageOutcome::NotDue {
                at: delivery.next_attempt_at(),
            });
        }

        let uploaded = tokio::time::timeout(self.upload_timeout, self.announcement(attachment))
            .await
            .unwrap_or_else(|_| Err(anyhow!("timed out")));
        match uploaded {
            Ok(message) => {
                self.repository
                    .store_resolved(delivery.id(), &ReceivedMessage::Readable(message))
                    .await?;
                Ok(RelayStoredMessageOutcome::AttachmentUploaded)
            }
            Err(error) => {
                self.retry_later(delivery, now, format!("uploading attachment: {error:#}"))
                    .await
            }
        }
    }

    async fn announcement(&self, attachment: &AttachmentMessage) -> anyhow::Result<Message> {
        let download = self
            .downloader
            .download(attachment.attachment(), ATTACHMENT_SIZE_LIMIT)
            .await?;
        let file = match download {
            AttachmentDownload::Downloaded(file) if file.size() <= ATTACHMENT_SIZE_LIMIT => file,
            AttachmentDownload::Downloaded(_) | AttachmentDownload::TooLarge => {
                return Ok(attachment.too_large());
            }
        };
        let url = self.file_host.upload(&file).await?;
        Ok(attachment.uploaded(&url))
    }

    async fn retry_later(
        &self,
        delivery: &Delivery,
        now: DateTime,
        error: String,
    ) -> anyhow::Result<RelayStoredMessageOutcome> {
        let attempts = delivery.attempts() + 1;
        tracing::warn!(destination = %delivery.destination(), attempts, %error, "delivery failed, will retry");
        let at = now + self.retry.delay_after(attempts);
        self.repository
            .schedule_retry(delivery.id(), attempts, at, &error)
            .await?;
        Ok(RelayStoredMessageOutcome::RetryScheduled { at })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;

    use super::*;
    use crate::application::ports::StoreOutcome;
    use crate::domain::{
        AttachmentFile, AttachmentKind, EncryptedMatrixEvent, EncryptedMessage, FileSize,
        IrcChannel, IrcChannelName, IrcNetworkName, MatrixAttachment, MatrixEventId, MatrixRoom,
        MessageBody, MessageId, MessageKind, PendingDecryption, SenderName, UploadUrl,
    };
    use uuid::Uuid;

    #[derive(Default)]
    struct FakeRepository {
        pending: Mutex<Vec<Delivery>>,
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

        async fn next_delivery(&self, destination: &Channel) -> anyhow::Result<Option<Delivery>> {
            Ok(self
                .pending
                .lock()
                .unwrap()
                .iter()
                .find(|d| d.destination() == destination)
                .cloned())
        }

        async fn mark_delivered(&self, id: MessageId, _: DateTime) -> anyhow::Result<()> {
            self.pending.lock().unwrap().retain(|d| d.id() != id);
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
            for d in self.pending.lock().unwrap().iter_mut() {
                if d.id() == id {
                    *d = Delivery::new(
                        id,
                        d.message().clone(),
                        d.destination().clone(),
                        attempts,
                        next_attempt_at,
                    );
                }
            }
            Ok(())
        }

        async fn pending_decryptions(
            &self,
            _: &MatrixRoom,
        ) -> anyhow::Result<Vec<PendingDecryption>> {
            unimplemented!()
        }

        async fn due_decryptions(&self, _: DateTime) -> anyhow::Result<Vec<PendingDecryption>> {
            unimplemented!()
        }

        async fn store_resolved(
            &self,
            id: MessageId,
            message: &ReceivedMessage,
        ) -> anyhow::Result<()> {
            for d in self.pending.lock().unwrap().iter_mut() {
                if d.id() == id {
                    *d = Delivery::new(
                        id,
                        message.clone(),
                        d.destination().clone(),
                        0,
                        DateTime::from_unix_millis(0).unwrap(),
                    );
                }
            }
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeDownloader {
        too_large: bool,
    }

    #[async_trait]
    impl AttachmentDownloader for FakeDownloader {
        async fn download(
            &self,
            _: &MatrixAttachment,
            _: FileSize,
        ) -> anyhow::Result<AttachmentDownload> {
            if self.too_large {
                return Ok(AttachmentDownload::TooLarge);
            }
            Ok(AttachmentDownload::Downloaded(
                AttachmentFile::new("cat.jpg", "image/jpeg", vec![1, 2, 3]).unwrap(),
            ))
        }
    }

    #[derive(Default)]
    struct FakeFileHost {
        broken: bool,
    }

    #[async_trait]
    impl FileHost for FakeFileHost {
        async fn upload(&self, file: &AttachmentFile) -> anyhow::Result<UploadUrl> {
            if self.broken {
                anyhow::bail!("broken");
            }
            Ok(UploadUrl::new(&format!("https://files.example.org/f/{}", file.name())).unwrap())
        }
    }

    #[derive(Default)]
    struct FakeSender {
        broken: bool,
        sent: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl MessageSender for FakeSender {
        async fn send(&self, _: MessageId, message: &Message, _: &Channel) -> anyhow::Result<()> {
            if self.broken {
                anyhow::bail!("broken");
            }
            self.sent.lock().unwrap().push(message.relay_text());
            Ok(())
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

    fn destination() -> Channel {
        Channel::Irc(IrcChannel::new(
            IrcNetworkName::new("test"),
            IrcChannelName::new("#chan").unwrap(),
        ))
    }

    fn id(n: u128) -> MessageId {
        MessageId::new(Uuid::from_u128(n))
    }

    fn delivery(n: u128, attempts: u32) -> Delivery {
        Delivery::new(
            id(n),
            ReceivedMessage::Readable(Message::new(
                Channel::Matrix(MatrixRoom::new("!room").unwrap()),
                None,
                SenderName::new("alice").unwrap(),
                MessageKind::Normal,
                MessageBody::new(&format!("message {n}")).unwrap(),
            )),
            destination(),
            attempts,
            DateTime::from_unix_millis(0).unwrap(),
        )
    }

    fn encrypted(n: u128) -> Delivery {
        Delivery::new(
            id(n),
            ReceivedMessage::Encrypted(EncryptedMessage::new(
                MatrixRoom::new("!room").unwrap(),
                MatrixEventId::new(&format!("${n}")).unwrap(),
                SenderName::new("alice").unwrap(),
                EncryptedMatrixEvent::new("{}").unwrap(),
            )),
            destination(),
            0,
            DateTime::from_unix_millis(0).unwrap(),
        )
    }

    fn attachment(n: u128) -> Delivery {
        Delivery::new(
            id(n),
            ReceivedMessage::Attachment(AttachmentMessage::new(
                MatrixRoom::new("!room").unwrap(),
                MatrixEventId::new(&format!("${n}")).unwrap(),
                SenderName::new("alice").unwrap(),
                MatrixAttachment::new(AttachmentKind::Image, "{}").unwrap(),
            )),
            destination(),
            0,
            DateTime::from_unix_millis(0).unwrap(),
        )
    }

    fn handler(
        repository: Arc<FakeRepository>,
        sender: Arc<FakeSender>,
    ) -> RelayStoredMessageHandler {
        handler_with_files(
            repository,
            sender,
            FakeDownloader::default(),
            FakeFileHost::default(),
        )
    }

    fn handler_with_files(
        repository: Arc<FakeRepository>,
        sender: Arc<FakeSender>,
        downloader: FakeDownloader,
        file_host: FakeFileHost,
    ) -> RelayStoredMessageHandler {
        RelayStoredMessageHandler::new(
            repository,
            HashMap::from([(destination().network(), sender as Arc<dyn MessageSender>)]),
            Arc::new(downloader),
            Arc::new(file_host),
            Arc::new(FixedClock {
                now: DateTime::from_unix_millis(1_000).unwrap(),
            }),
            RetryPolicy::default(),
        )
    }

    fn command() -> RelayStoredMessage {
        RelayStoredMessage {
            destination: destination(),
        }
    }

    #[tokio::test]
    async fn relays_stored_messages_oldest_first() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![delivery(1, 0), delivery(2, 0)];
        let sender = Arc::new(FakeSender::default());
        let handler = handler(repository.clone(), sender.clone());

        for _ in 0..2 {
            assert_eq!(
                handler.handle(command()).await.unwrap(),
                RelayStoredMessageOutcome::Delivered
            );
        }
        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::NothingPending
        );
        assert_eq!(
            *sender.sent.lock().unwrap(),
            vec!["<alice> message 1", "<alice> message 2"]
        );
        assert_eq!(*repository.delivered.lock().unwrap(), vec![id(1), id(2)]);
    }

    #[tokio::test]
    async fn failed_message_holds_back_later_ones_until_retry_is_due() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![delivery(1, 0), delivery(2, 0)];
        let sender = Arc::new(FakeSender {
            broken: true,
            ..FakeSender::default()
        });
        let handler = handler(repository.clone(), sender.clone());

        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::RetryScheduled {
                at: DateTime::from_unix_millis(2_000).unwrap()
            }
        );
        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::NotDue {
                at: DateTime::from_unix_millis(2_000).unwrap()
            }
        );

        let pending = repository.pending.lock().unwrap();
        assert_eq!(pending[0].attempts(), 1);
        assert_eq!(
            pending[1].attempts(),
            0,
            "later message must not jump the queue"
        );
    }

    #[tokio::test]
    async fn never_gives_up_on_a_failing_message() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![delivery(1, 1_000)];
        let sender = Arc::new(FakeSender {
            broken: true,
            ..FakeSender::default()
        });
        let handler = handler(repository.clone(), sender);

        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::RetryScheduled {
                at: DateTime::from_unix_millis(601_000).unwrap()
            }
        );
        let pending = repository.pending.lock().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!((pending[0].id(), pending[0].attempts()), (id(1), 1_001));
    }

    #[tokio::test]
    async fn encrypted_message_holds_back_later_ones_until_decrypted() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![encrypted(1), delivery(2, 0)];
        let sender = Arc::new(FakeSender::default());
        let handler = handler(repository.clone(), sender.clone());

        for _ in 0..2 {
            assert_eq!(
                handler.handle(command()).await.unwrap(),
                RelayStoredMessageOutcome::WaitingForDecryption
            );
        }
        assert!(sender.sent.lock().unwrap().is_empty());
        let pending = repository.pending.lock().unwrap();
        assert_eq!((pending[0].id(), pending[0].attempts()), (id(1), 0));
        assert_eq!(pending[1].attempts(), 0);
    }

    #[tokio::test]
    async fn uploads_attachment_and_relays_its_link_before_later_messages() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![attachment(1), delivery(2, 0)];
        let sender = Arc::new(FakeSender::default());
        let handler = handler(repository.clone(), sender.clone());

        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::AttachmentUploaded
        );
        for _ in 0..2 {
            assert_eq!(
                handler.handle(command()).await.unwrap(),
                RelayStoredMessageOutcome::Delivered
            );
        }
        assert_eq!(
            *sender.sent.lock().unwrap(),
            vec![
                "* alice posted an image: https://files.example.org/f/cat.jpg",
                "<alice> message 2"
            ]
        );
    }

    #[tokio::test]
    async fn says_the_attachment_is_too_large_instead_of_uploading_it() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![attachment(1)];
        let sender = Arc::new(FakeSender::default());
        let handler = handler_with_files(
            repository.clone(),
            sender.clone(),
            FakeDownloader { too_large: true },
            FakeFileHost { broken: true },
        );

        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::AttachmentUploaded
        );
        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::Delivered
        );
        assert_eq!(
            *sender.sent.lock().unwrap(),
            vec!["* alice posted an image larger than 10 MB"]
        );
    }

    #[tokio::test]
    async fn failed_upload_holds_back_later_messages_until_retry_is_due() {
        let repository = Arc::new(FakeRepository::default());
        *repository.pending.lock().unwrap() = vec![attachment(1), delivery(2, 0)];
        let sender = Arc::new(FakeSender::default());
        let handler = handler_with_files(
            repository.clone(),
            sender.clone(),
            FakeDownloader::default(),
            FakeFileHost { broken: true },
        );

        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::RetryScheduled {
                at: DateTime::from_unix_millis(2_000).unwrap()
            }
        );
        assert_eq!(
            handler.handle(command()).await.unwrap(),
            RelayStoredMessageOutcome::NotDue {
                at: DateTime::from_unix_millis(2_000).unwrap()
            }
        );
        assert!(sender.sent.lock().unwrap().is_empty());
        let pending = repository.pending.lock().unwrap();
        assert_eq!((pending[0].id(), pending[0].attempts()), (id(1), 1));
        assert_eq!(pending[1].attempts(), 0);
    }
}
