use std::sync::{Arc, Weak};
use std::time::Duration;

use laravel::console::Shutdown;
use uuid::Uuid;

use crate::Archipelago;
use crate::wait::{Backoff, pause};

// what the consumer hands its transport at each call: the service and process that read, the stream they read,
// and the EVENT_STREAM_CONSUMER_* settings
#[derive(Debug, Clone)]
pub struct Reader {
    service: String,
    name: String,
    stream: String,
    shutdown: Shutdown,
    wait_time: Duration,
    pull_size: u32,
    takeover_time: Duration,
    heartbeat_time: Duration,
    single_active: bool,
    backoff_times: Backoff,
    alive: Arc<()>,
}

// tells a transport's background work whether the process still reads: it no longer does once the last copy
// of its reader is dropped, even when `stream:consume` is dropped without stopping
#[derive(Debug, Clone)]
pub struct Liveness(Weak<()>);

impl Liveness {
    pub fn is_alive(&self) -> bool {
        self.0.strong_count() > 0
    }
}

impl Reader {
    pub(crate) fn new(shutdown: Shutdown, archipelago: &Archipelago, stream: &str) -> Self {
        Self {
            service: archipelago.name.clone(),
            // this process only: what it leaves unconfirmed is taken over by name, never shared
            name: format!("{}:{}", archipelago.name, Uuid::new_v4()),
            stream: stream.to_owned(),
            shutdown,
            wait_time: Duration::from(archipelago.consumer_wait_time),
            pull_size: archipelago.consumer_pull_size,
            takeover_time: Duration::from(archipelago.consumer_takeover_time),
            heartbeat_time: Duration::from(archipelago.consumer_heartbeat_time),
            single_active: archipelago.consumer_single_active,
            backoff_times: archipelago.consumer_backoff_times.clone(),
            alive: Arc::new(()),
        }
    }

    pub fn liveness(&self) -> Liveness {
        Liveness(Arc::downgrade(&self.alive))
    }

    pub fn service(&self) -> &str {
        &self.service
    }

    // the process, such as `analytics:0193a1f0-…`
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn stream(&self) -> &str {
        &self.stream
    }

    pub fn stopping(&self) -> bool {
        self.shutdown.is_requested()
    }

    // waits, unless `stream:consume` is asked to stop meanwhile
    pub async fn pause(&self, wait: Duration) {
        pause(&self.shutdown, wait).await;
    }

    // EVENT_STREAM_CONSUMER_WAIT_TIME: how long a pull waits for a new event, woken as soon as one arrives
    pub fn wait_time(&self) -> Duration {
        self.wait_time
    }

    // EVENT_STREAM_CONSUMER_PULL_SIZE: how many events a pull takes at once
    pub fn pull_size(&self) -> u32 {
        self.pull_size
    }

    // EVENT_STREAM_CONSUMER_TAKEOVER_TIME: how long what a process holds stays its own without a renewal
    pub fn takeover_time(&self) -> Duration {
        self.takeover_time
    }

    // EVENT_STREAM_CONSUMER_HEARTBEAT_TIME: how often a process renews what it holds, or checks a hold it waits for
    pub fn heartbeat_time(&self) -> Duration {
        self.heartbeat_time
    }

    // EVENT_STREAM_CONSUMER_SINGLE_ACTIVE: one process of the service reads at a time
    pub fn single_active(&self) -> bool {
        self.single_active
    }

    // EVENT_STREAM_CONSUMER_BACKOFF_TIMES: the wait after the given number of errors in a row
    pub fn backoff_after(&self, errors: u32) -> Duration {
        self.backoff_times.wait_after(errors)
    }}
