use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::str::FromStr;

use laravel::config::Section;
use laravel::time::ExactDuration;

use crate::shadow::{Keeper, Kept};
use crate::stream::{HandlerOptions, OnHandleFailure, Stream};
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
    #[env("EVENT_STREAM_CONSUMER_PULL_SIZE", default = 50)]
    pub consumer_pull_size: u32,
    #[env("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", seconds, default = 60)]
    pub consumer_takeover_time: ExactDuration,
    #[env("EVENT_STREAM_CONSUMER_SINGLE_ACTIVE", default = false)]
    pub consumer_single_active: bool,
    // how long an event already handled, received again, isn't handled again: 7 days
    #[env("EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME", seconds, default = 604_800)]
    pub consumer_handle_once_time: ExactDuration,
    #[env("EVENT_STREAM_CONSUMER_ON_FAILURE", default = OnHandleFailure::Block)]
    pub consumer_on_failure: OnHandleFailure,
    #[env("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", default = Backoff::default())]
    pub consumer_backoff_times: Backoff,
    // `direct` comes with the core; `inbox` with laravel-microservice-stream-consumer-inbox
    #[env("EVENT_STREAM_CONSUMER_DRIVER", default = "direct")]
    pub consumer_driver: String,
    // `outbox`, the default, comes with laravel-microservice-stream-publisher-outbox: forgotten, the service
    // doesn't start, rather than lose its events
    #[env("EVENT_STREAM_PUBLISHER_DRIVER", default = "outbox")]
    pub publisher_driver: String,
    // the Laravel Rust disk of `stream:export` and `stream:import`; empty for FILESYSTEM_DISK's
    #[env("EVENT_STREAM_ARCHIVE_DISK")]
    pub archive_disk: String,
    handler_crates: BTreeSet<String>,
    streams: BTreeMap<String, Stream>,
    kept: Vec<Kept>,
}

impl Microservice {
    // a copy of another service's rows this service keeps: `keep::<UserShadow>()` keeps all of it; a keeper of
    // the service's own, such as `keep::<MailableUsers>()`, redefines what it keeps
    pub fn keep<K: Keeper>(&mut self) -> &mut Self {
        self.kept.push(Kept::of::<K>());

        self
    }

    pub(crate) fn kept(&self) -> &[Kept] {
        &self.kept
    }

    // a stream besides `default`, or `default` with another driver or other failure options
    pub fn stream(&mut self, name: impl Into<String>, stream: Stream) -> &mut Self {
        self.streams.insert(name.into(), stream);

        self
    }

    // the options a handler of this stream takes when its own marks leave them unset: the stream's declaration,
    // then EVENT_STREAM_CONSUMER_ON_FAILURE and EVENT_STREAM_CONSUMER_BACKOFF_TIMES
    pub(crate) fn handler_options(&self, stream: &str) -> HandlerOptions {
        let service = HandlerOptions {
            tries: None,
            backoff: Some(self.consumer_backoff_times.clone()),
            on_failure: Some(self.consumer_on_failure),
            handle_once: false,
        };

        match self.streams.get(stream) {
            Some(declared) => declared.options.clone().or(&service),
            None => service,
        }
    }

    pub(crate) fn declared_streams(&self) -> impl Iterator<Item = (&str, &Stream)> {
        self.streams.iter().map(|(name, stream)| (name.as_str(), stream))
    }

    // `default` exists without a declaration; any other stream must be declared, by the service that sends on it
    // as by those that read it
    pub(crate) fn stream_driver(&self, name: &str) -> laravel::Result<&str> {
        match self.streams.get(name) {
            Some(stream) => Ok(&stream.driver),
            None if name == "default" => Ok(&self.transport_driver),
            None => Err(laravel::Error::msg(format!(
                "the `{name}` stream isn't declared: add `microservice.stream(\"{name}\", Stream::driver(…))` to \
                 src/config/microservice.rs"
            ))),
        }
    }

    // a library whose #[stream_handler] functions this service runs, besides those of its own `app` crate
    pub fn discover(&mut self, crate_name: impl Into<String>) -> &mut Self {
        self.handler_crates.insert(crate_name.into());

        self
    }

    // the package's own handlers, such as the one that writes the copies, run in every service
    pub(crate) fn runs_handlers_of(&self, crate_name: &str) -> bool {
        crate_name == "app" || crate_name == env!("CARGO_CRATE_NAME") || self.handler_crates.contains(crate_name)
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
