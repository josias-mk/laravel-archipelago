use std::collections::BTreeMap;
use std::time::Duration;

use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct Microservice {
    #[env("SERVICE_NAME", required)]
    pub name: String,
    #[env("RPC_DRIVER", default = "http")]
    pub rpc_driver: String,
    #[env("RPC_CACHE_CONNECTION", default = "shared")]
    pub rpc_cache_connection: String,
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
    #[env("EVENT_STREAM_CONSUMER_ON_FAILURE", default = "block")]
    pub consumer_on_failure: String,
    #[env("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", default = "2,4,8,16,32,60")]
    pub consumer_backoff_times: String,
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
    services: BTreeMap<String, String>,
}

impl Microservice {
    pub fn service(&mut self, name: impl Into<String>, host: impl Into<String>) -> &mut Self {
        self.services.insert(name.into(), host.into());

        self
    }

    pub fn host(&self, service: &str) -> Option<&str> {
        self.services.get(service).map(String::as_str)
    }

    pub(crate) fn calls_others(&self) -> bool {
        !self.services.is_empty()
    }

    // seconds between two tries of an event that keeps failing with `block`; the last one repeats
    pub(crate) fn consumer_backoff_times(&self) -> laravel::Result<Vec<Duration>> {
        backoff_times("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", &self.consumer_backoff_times)
    }
}

// a list of waits in seconds, such as `2,4,8,16,32,60`, for any part of the package that waits between two tries
#[doc(hidden)]
pub fn backoff_times(variable: &str, value: &str) -> laravel::Result<Vec<Duration>> {
    let waits = value
        .split(',')
        .map(|wait| wait.trim().parse::<u64>().map(Duration::from_secs))
        .collect::<Result<Vec<_>, _>>();

    match waits {
        Ok(waits) if !waits.is_empty() => Ok(waits),
        _ => Err(laravel::Error::msg(format!(
            "{variable} is `{value}`; it takes seconds separated by commas, such as `2,4,8,16,32,60`"
        ))),
    }
}
