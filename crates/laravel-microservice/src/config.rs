use std::collections::BTreeSet;
use std::convert::Infallible;
use std::str::FromStr;

use laravel::config::Section;
use laravel::time::ExactDuration;

use crate::stream::OnHandleFailure;
use crate::wait::Backoff;

#[derive(Debug, Clone, Section)]
pub struct Microservice {
    #[env("SERVICE_NAME", required)]
    pub name: String,
    #[env("RPC_DRIVER", default = "http")]
    pub rpc_driver: String,
    #[env("RPC_CACHE_CONNECTION", default = "shared")]
    pub rpc_cache_connection: AnswerStore,
    #[env("RPC_CACHE_PREFIX")]
    pub rpc_cache_prefix: String,
    #[env("RPC_TIMEOUT", seconds, default = 2)]
    pub rpc_timeout: ExactDuration,
    #[env("RPC_BREAKER_FAILURE_COUNT", default = 5)]
    pub rpc_breaker_failure_count: u32,
    #[env("RPC_BREAKER_OPEN_TIME", seconds, default = 10)]
    pub rpc_breaker_open_time: ExactDuration,
    #[env("EVENT_STREAM_TRANSPORT_DRIVER", default = "redis")]
    pub transport_driver: String,
    #[env("EVENT_STREAM_CONSUMER_WAIT_TIME", seconds, default = 5)]
    pub consumer_wait_time: ExactDuration,
    #[env("EVENT_STREAM_CONSUMER_BATCH_COUNT", default = 50)]
    pub consumer_batch_count: u32,
    #[env("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", seconds, default = 60)]
    pub consumer_takeover_time: ExactDuration,
    #[env("EVENT_STREAM_CONSUMER_SINGLE", default = false)]
    pub consumer_single: bool,
    #[env("EVENT_STREAM_CONSUMER_ON_FAILURE", default = OnHandleFailure::Block)]
    pub consumer_on_failure: OnHandleFailure,
    #[env("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", default = Backoff::default())]
    pub consumer_backoff_times: Backoff,
    #[env("EVENT_STREAM_CONSUMER_HANDLE_ONCE", default = false)]
    pub consumer_handle_once: bool,
    // `polling`, the default, comes with laravel-microservice-stream-publisher-polling: forgotten, the service
    // doesn't start, rather than lose its events
    #[env("EVENT_STREAM_PUBLISHER_DRIVER", default = "polling")]
    pub publisher_driver: String,
    #[env("EVENT_STREAM_FAILED_DRIVER", default = "redis")]
    pub failed_driver: String,
    #[env("EVENT_STREAM_FAILED_CONNECTION", default = "shared")]
    pub failed_connection: String,
    #[env("EVENT_STREAM_ARCHIVE_DRIVER", default = "file")]
    pub archive_driver: String,
    handler_crates: BTreeSet<String>,
}

impl Microservice {
    // a library whose #[stream_handler] functions this service runs, besides those of its own `app` crate
    pub fn discover(&mut self, crate_name: impl Into<String>) -> &mut Self {
        self.handler_crates.insert(crate_name.into());

        self
    }

    pub(crate) fn runs_handlers_of(&self, crate_name: &str) -> bool {
        crate_name == "app" || self.handler_crates.contains(crate_name)
    }
}

// where remembered answers live: `memory` keeps them in the application, as CACHE_STORE=memory does in tests;
// any other value names the Redis connection every service sees
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnswerStore {
    Memory,
    Redis(String),
}

impl FromStr for AnswerStore {
    type Err = Infallible;

    fn from_str(value: &str) -> Result<Self, Infallible> {
        Ok(match value {
            "memory" => Self::Memory,
            connection => Self::Redis(connection.to_owned()),
        })
    }
}

impl From<&str> for AnswerStore {
    fn from(value: &str) -> Self {
        match value.parse() {
            Ok(store) => store,
            Err(never) => match never {},
        }
    }
}
