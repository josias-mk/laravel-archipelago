use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::stream::Envelope;
use crate::stream::handlers::deliver;

pub struct Consumer {
    name: String,
    stopping: Arc<AtomicBool>,
    single_reader: bool,
    backoff: Vec<Duration>,
}

impl Consumer {
    pub(crate) fn new(name: String, stopping: Arc<AtomicBool>, single_reader: bool, backoff: Vec<Duration>) -> Self {
        Self {
            name,
            stopping,
            single_reader,
            backoff,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    // EVENT_STREAM_SINGLE_READER: one process of the service reads at a time, which keeps `block`'s order
    pub fn single_reader(&self) -> bool {
        self.single_reader
    }

    // EVENT_STREAM_BACKOFF: the wait before trying again an event that failed `failures` times in a row
    pub fn wait_after(&self, failures: u32) -> Duration {
        let index = usize::try_from(failures.saturating_sub(1)).unwrap_or(usize::MAX);

        self.backoff
            .get(index)
            .or_else(|| self.backoff.last())
            .copied()
            .unwrap_or_default()
    }

    pub async fn deliver(&self, envelope: &Envelope) -> laravel::Result<()> {
        deliver(envelope).await
    }
}
