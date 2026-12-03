use async_trait::async_trait;

use crate::domain::metrics::PendingDestination;
use crate::domain::time::DateTime;
use crate::domain::{
    Channel, Delivery, MatrixEventId, Message, MessageId, Network, ReceivedMatrixEvent,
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
        message: &Message,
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

    async fn mark_failed(&self, id: MessageId, attempts: u32, error: &str) -> anyhow::Result<()>;
}

#[async_trait]
pub trait MatrixInboxRepository: Send + Sync {
    async fn append_to_inbox(&self, event: &ReceivedMatrixEvent) -> Result<()>;

    async fn inbox(&self) -> Result<Vec<ReceivedMatrixEvent>>;

    async fn remove_from_inbox(&self, event_id: &MatrixEventId) -> Result<()>;
}

#[async_trait]
pub trait MatrixEventReader: Send + Sync {
    async fn read(&self, event: &ReceivedMatrixEvent) -> Result<ReadMatrixEvent>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadMatrixEvent {
    Message(Message),
    NotRelayed,
    Undecryptable,
}

#[async_trait]
pub trait MessageSender: Send + Sync {
    async fn send(&self, delivery: &Delivery) -> anyhow::Result<()>;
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
