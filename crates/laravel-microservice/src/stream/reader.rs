use std::sync::{Arc, Weak};
use std::time::Duration;

use laravel::console::Shutdown;
use uuid::Uuid;

use crate::Microservice;
use crate::wait::pause;

// what the consumer hands its transport at each call: the service and process that read, the stream they read,
// and the EVENT_STREAM_CONSUMER_* settings
#[derive(Debug, Clone)]
pub struct Reader {
    service: String,
    name: String,
    stream: String,
    shutdown: Shutdown,
    wait_time: Duration,
    batch_count: u32,
    takeover_time: Duration,
    single: bool,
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
    pub(crate) fn new(shutdown: Shutdown, microservice: &Microservice, stream: &str) -> Self {
        Self {
            service: microservice.name.clone(),
            // this process only: what it leaves unconfirmed is taken over by name, never shared
            name: format!("{}:{}", microservice.name, Uuid::new_v4()),
            stream: stream.to_owned(),
            shutdown,
            wait_time: Duration::from(microservice.consumer_wait_time),
            batch_count: microservice.consumer_batch_count,
            takeover_time: Duration::from(microservice.consumer_takeover_time),
            single: microservice.consumer_single,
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

    // EVENT_STREAM_CONSUMER_BATCH_COUNT: how many events a pull takes at once
    pub fn batch_count(&self) -> u32 {
        self.batch_count
    }

    // EVENT_STREAM_CONSUMER_TAKEOVER_TIME: how long what a process holds stays its own without a renewal
    pub fn takeover_time(&self) -> Duration {
        self.takeover_time
    }

    // EVENT_STREAM_CONSUMER_SINGLE: one process of the service reads at a time
    pub fn single(&self) -> bool {
        self.single
    }
}
