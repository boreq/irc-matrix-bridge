use std::sync::Arc;

use crate::application::ports::{Clock, MatrixInboxRepository};
use crate::domain::{MatrixEventId, MatrixRoom, MegolmSessionId, ReceivedMatrixEvent};
use crate::errors::Result;

pub struct ReceiveMatrixEvent {
    pub room: MatrixRoom,
    pub event_id: MatrixEventId,
    pub session_id: Option<MegolmSessionId>,
    pub payload: String,
}

pub struct ReceiveMatrixEventHandler {
    inbox: Arc<dyn MatrixInboxRepository>,
    clock: Arc<dyn Clock>,
}

impl ReceiveMatrixEventHandler {
    pub fn new(inbox: Arc<dyn MatrixInboxRepository>, clock: Arc<dyn Clock>) -> Self {
        Self { inbox, clock }
    }

    pub async fn handle(&self, command: ReceiveMatrixEvent) -> Result<()> {
        let event = ReceivedMatrixEvent::new(
            command.room,
            command.event_id,
            command.session_id,
            command.payload,
            self.clock.now(),
        )?;
        self.inbox.append_to_inbox(&event).await
    }
}
