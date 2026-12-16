use async_trait::async_trait;

use crate::domain::metrics::PendingDestination;
use crate::domain::time::DateTime;
use crate::domain::{
    AttachmentDownload, AttachmentFile, Channel, Delivery, EncryptedMessage, FileSize,
    MatrixAttachment, MatrixRoom, Message, MessageId, Network, PendingDecryption, ReceivedMessage,
    UploadUrl,
};
use crate::errors::Result;

#[derive(Debug, PartialEq, Eq)]
pub enum StoreOutcome {
    Stored,
    Duplicate,
}

#[async_trait]
pub trait MessageRepository: Send + Sync {
    async fn store(
        &self,
        id: MessageId,
        message: &ReceivedMessage,
        destination: &Channel,
        now: DateTime,
    ) -> anyhow::Result<StoreOutcome>;

    async fn pending_channels(&self, network: &Network) -> anyhow::Result<Vec<Channel>>;

    async fn next_delivery(&self, destination: &Channel) -> anyhow::Result<Option<Delivery>>;

    async fn mark_delivered(&self, id: MessageId, now: DateTime) -> anyhow::Result<()>;

    async fn schedule_retry(
        &self,
        id: MessageId,
        attempts: u32,
        next_attempt_at: DateTime,
        error: &str,
    ) -> anyhow::Result<()>;

    async fn pending_decryptions(
        &self,
        room: &MatrixRoom,
    ) -> anyhow::Result<Vec<PendingDecryption>>;

    async fn due_decryptions(&self, at: DateTime) -> anyhow::Result<Vec<PendingDecryption>>;

    async fn store_resolved(&self, id: MessageId, message: &ReceivedMessage) -> anyhow::Result<()>;
}

#[async_trait]
pub trait MessageSender: Send + Sync {
    async fn send(
        &self,
        id: MessageId,
        message: &Message,
        destination: &Channel,
    ) -> anyhow::Result<()>;
}

#[async_trait]
pub trait MessageDecryptor: Send + Sync {
    async fn decrypt(&self, message: &EncryptedMessage) -> anyhow::Result<Option<ReceivedMessage>>;
}

#[async_trait]
pub trait AttachmentDownloader: Send + Sync {
    async fn download(
        &self,
        attachment: &MatrixAttachment,
        limit: FileSize,
    ) -> anyhow::Result<AttachmentDownload>;
}

#[async_trait]
pub trait FileHost: Send + Sync {
    async fn upload(&self, file: &AttachmentFile) -> anyhow::Result<UploadUrl>;
}

pub trait DeliveryWaker: Send + Sync {
    fn wake(&self, network: &Network);
}

pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime;
}

#[async_trait]
pub trait QueueStatsReader: Send + Sync {
    async fn oldest_pending(&self) -> Result<Vec<PendingDestination>>;
}

pub trait ConnectionHealth: Send + Sync {
    fn record_healthy(&self, network: &Network);
    fn last_healthy(&self, network: &Network) -> Option<DateTime>;
}
