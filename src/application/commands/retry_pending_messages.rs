use std::sync::Arc;

use crate::application::ports::{Clock, DeliveryWaker, MessageRepository};
use crate::domain::{Bridges, Channel};

pub struct RetryPendingMessages {
    pub source: Channel,
}

pub struct RetryPendingMessagesHandler {
    bridges: Arc<Bridges>,
    repository: Arc<dyn MessageRepository>,
    waker: Arc<dyn DeliveryWaker>,
    clock: Arc<dyn Clock>,
}

impl RetryPendingMessagesHandler {
    pub fn new(
        bridges: Arc<Bridges>,
        repository: Arc<dyn MessageRepository>,
        waker: Arc<dyn DeliveryWaker>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            bridges,
            repository,
            waker,
            clock,
        }
    }

    pub async fn handle(&self, command: RetryPendingMessages) -> anyhow::Result<()> {
        let Some(destination) = self.bridges.destination(&command.source) else {
            return Ok(());
        };
        self.repository
            .retry_now(&destination, self.clock.now())
            .await?;
        self.waker.wake(&destination.network());
        Ok(())
    }
}
