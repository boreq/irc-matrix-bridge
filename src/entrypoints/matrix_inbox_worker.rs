use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;

use crate::application::commands::process_matrix_inbox::{
    ProcessMatrixInbox, ProcessMatrixInboxHandler,
};
use crate::application::ports::Clock;

const MAX_IDLE: Duration = Duration::from_secs(60);

pub async fn run(
    process_matrix_inbox: Arc<ProcessMatrixInboxHandler>,
    wakeup: Arc<Notify>,
    clock: Arc<dyn Clock>,
) {
    loop {
        let idle = match process_matrix_inbox.handle(ProcessMatrixInbox).await {
            Ok(next_attempt_at) => {
                next_attempt_at.map_or(MAX_IDLE, |at| clock.now().duration_until(at).min(MAX_IDLE))
            }
            Err(error) => {
                tracing::error!("processing matrix inbox failed: {error:#}");
                Duration::from_secs(5)
            }
        };

        tokio::select! {
            _ = wakeup.notified() => {}
            _ = tokio::time::sleep(idle) => {}
        }
    }
}
