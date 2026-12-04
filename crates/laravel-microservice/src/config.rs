use std::collections::BTreeMap;
use std::time::Duration;

use laravel::config::Section;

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
    #[env("EVENT_STREAM_DRIVER", default = "memory")]
    pub event_stream_driver: String,
    #[env("EVENT_STREAM_RELIABLE_PUBLISH", default = false)]
    pub reliable_publish: bool,
    #[env("EVENT_STREAM_HANDLE_ONCE", default = false)]
    pub handle_once: bool,
    #[env("EVENT_STREAM_ON_HANDLE_FAILURE", default = "block")]
    pub on_handle_failure: String,
    #[env("EVENT_STREAM_SINGLE_READER", default = false)]
    pub single_reader: bool,
    #[env("EVENT_STREAM_BACKOFF", default = "2,4,8,16,32,60")]
    pub backoff: String,
    #[env("EVENT_STREAM_FAILED_DRIVER", default = "redis")]
    pub failed_driver: String,
    #[env("EVENT_STREAM_FAILED_CONNECTION", default = "shared")]
    pub failed_connection: String,
    #[env("EVENT_STREAM_ARCHIVE", default = "file")]
    pub archive: String,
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
    pub(crate) fn backoff(&self) -> laravel::Result<Vec<Duration>> {
        let waits = self
            .backoff
            .split(',')
            .map(|wait| wait.trim().parse::<u64>().map(Duration::from_secs))
            .collect::<Result<Vec<_>, _>>();

        match waits {
            Ok(waits) if !waits.is_empty() => Ok(waits),
            _ => Err(laravel::Error::msg(format!(
                "EVENT_STREAM_BACKOFF is `{}`; it takes seconds separated by commas, such as `2,4,8,16,32,60`",
                self.backoff
            ))),
        }
    }
}
