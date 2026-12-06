use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::Microservice;
use crate::stream::Envelope;
use crate::stream::handlers::deliver;

// what `stream:consume` hands its transport: the service that reads, and the EVENT_STREAM_CONSUMER_* settings
pub struct Consumer {
    name: String,
    stopping: Arc<AtomicBool>,
    wait_time: Duration,
    batch_count: u32,
    takeover_time: Duration,
    single: bool,
    backoff_times: Vec<Duration>,
}

impl Consumer {
    pub(crate) fn new(stopping: Arc<AtomicBool>, microservice: &Microservice) -> laravel::Result<Self> {
        Ok(Self {
            name: microservice.name.clone(),
            stopping,
            wait_time: Duration::from(microservice.consumer_wait_time),
            batch_count: microservice.consumer_batch_count,
            takeover_time: Duration::from(microservice.consumer_takeover_time),
            single: microservice.consumer_single,
            backoff_times: microservice.consumer_backoff_times()?,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    // EVENT_STREAM_CONSUMER_WAIT_TIME: how long a read waits for a new event, woken as soon as one arrives
    pub fn wait_time(&self) -> Duration {
        self.wait_time
    }

    // EVENT_STREAM_CONSUMER_BATCH_COUNT: how many events a read takes at once
    pub fn batch_count(&self) -> u32 {
        self.batch_count
    }

    // EVENT_STREAM_CONSUMER_TAKEOVER_TIME: how long what a dead process held stays its own before another takes it
    pub fn takeover_time(&self) -> Duration {
        self.takeover_time
    }

    // EVENT_STREAM_CONSUMER_SINGLE: one process of the service reads at a time, which keeps `block`'s order
    pub fn single(&self) -> bool {
        self.single
    }

    // EVENT_STREAM_CONSUMER_BACKOFF_TIMES: the wait before trying again an event that failed `failures` times in a row
    pub fn wait_after(&self, failures: u32) -> Duration {
        crate::stream::publishers::wait_after(&self.backoff_times, failures)
    }

    pub async fn deliver(&self, envelope: &Envelope) -> laravel::Result<()> {
        deliver(envelope).await
    }
}
