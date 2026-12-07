mod consumer;
mod declaration;
pub(crate) mod direct;
pub(crate) mod drivers;
pub(crate) mod emit;
pub(crate) mod handlers;
pub mod handling;
pub(crate) mod interceptors;
pub(crate) mod publishers;
mod reader;
pub(crate) mod streams;
mod transports;

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use laravel::time::Timestamp;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use laravel_microservice_macros::{Event, stream_handler};

pub use self::consumer::Consumer;
pub use self::handlers::{HandlerOptions, OnHandleFailure};
pub use self::interceptors::{EmitNext, HandleNext, PublishNext, ReceiveNext, StreamInterceptor, StreamInterceptors};
pub use self::publishers::{Publisher, send};
pub use self::reader::{Liveness, Reader};
pub use self::declaration::Stream;

#[doc(hidden)]
pub use self::drivers::{
    AnyConsumer, AnyStreamTransport, __Consumer, __Publisher, __Transport, __always, __consumer, __publisher,
    __transport,
};
#[doc(hidden)]
pub use self::handlers::{__Handler, __backoff, __call, __event};
#[doc(hidden)]
pub use self::interceptors::{AnyStreamInterceptor, __interceptor};
#[doc(hidden)]
pub use self::publishers::AnyPublisher;

pub trait Event: Serialize + DeserializeOwned + Clone + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u32;
    const STREAM: &'static str;

    fn upcast(from: u32, value: Value) -> Value {
        let _ = from;

        value
    }

    fn emit(&self) -> impl Future<Output = laravel::Result<()>> + Send {
        emit::emit(self.clone(), Vec::new())
    }

    fn emit_to<S: Into<String>>(
        &self,
        recipients: impl IntoIterator<Item = S>,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        emit::emit(self.clone(), recipients.into_iter().map(Into::into).collect())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub id: String,
    pub emitter: String,
    pub name: String,
    pub payload: Value,
    pub headers: BTreeMap<String, String>,
    #[serde(with = "microseconds")]
    pub emitted_at: Timestamp,
    pub recipients: Vec<String>,
    pub stream: String,
    pub version: u32,
}

// written in UTC with six digits of the second, such as 2026-12-02T09:14:03.512000Z, as the other languages read it
mod microseconds {
    use laravel::time::Timestamp;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(at: &Timestamp, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&at.strftime("%Y-%m-%dT%H:%M:%S%.6fZ"))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

// where `stream:skip --until` stops: a date, or an entry of the driver's own, such as `1733130000000-0` in Redis
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Position {
    At(Timestamp),
    Entry(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamStatus {
    // events not yet read by the service; `None` when the driver can't tell
    pub lag: Option<u64>,
    // events read but not yet acknowledged
    pub pending: u64,
    // how many times the oldest of them was handed over: with `block`, the tries of the event it's stuck on
    pub oldest_tries: Option<u64>,
}

// what a send gave: the places the server gave the events sent, in order, then the failure that stopped it
#[derive(Debug, Default)]
pub struct Published {
    pub positions: Vec<Option<String>>,
    pub error: Option<laravel::Error>,
}

impl Published {
    pub fn failed(error: laravel::Error) -> Self {
        Self {
            positions: Vec::new(),
            error: Some(error),
        }
    }

    // the failure that stopped the send, if any
    pub fn into_result(self) -> laravel::Result<Vec<Option<String>>> {
        match self.error {
            Some(error) => Err(error),
            None => Ok(self.positions),
        }
    }
}

// a slice of a stream for `read`; positions such as Redis' entry IDs, dates for `since` and `until`
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Range {
    // exclusive: the slice starts right after this position
    pub after: Option<String>,
    pub since: Option<Position>,
    pub until: Option<Position>,
    pub count: u32,
}

// an event a process pulled and holds until it acknowledges or releases it
#[derive(Debug, Clone, PartialEq)]
pub struct Pulled {
    pub stream: String,
    // the place the server gave it, such as Redis' entry ID
    pub position: String,
    // `None` when the server lost it while it was held, such as an entry trimmed meanwhile
    pub envelope: Option<Envelope>,
    // set when `stream:retry-failures` sent it back: only this failure's handler runs
    pub retry: Option<Failure>,
}

// whether the process still holds what it pulled, or another took it over after the takeover time
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    Held,
    Lost,
}

// a handler that failed with `defer`, kept by the transport until it's retried or forgotten
#[derive(Debug, Clone, PartialEq)]
pub struct Failure {
    pub envelope: Envelope,
    pub handler_name: String,
    pub last_error: String,
    pub failure_count: u32,
    pub first_failed_at: Timestamp,
    pub last_failed_at: Timestamp,
}

impl Failure {
    // `record_signup` names the handler `analytics::handlers::record_signup` as well
    pub fn handled_by(&self, handler: &str) -> bool {
        self.handler_name == handler || self.handler_name.ends_with(&format!("::{handler}"))
    }
}

pub trait StreamTransport: Send + Sync + 'static {
    // one stream's events, in order, stopping at the first failure so no event overtakes a failed one;
    // each position is the one the server gave, such as Redis' entry ID
    fn publish(&self, envelopes: &[Envelope]) -> impl Future<Output = Published> + Send;

    // the next events of the reader's stream for this process, and those `retry_failure` sent back; empty
    // after EVENT_STREAM_CONSUMER_WAIT_TIME without any
    fn pull(&self, reader: &Reader) -> impl Future<Output = laravel::Result<Vec<Pulled>>> + Send;

    // tells the server this process still holds them, one answer per event
    fn renew(&self, reader: &Reader, pulled: &[Pulled]) -> impl Future<Output = laravel::Result<Vec<Hold>>> + Send;

    // the event never comes back
    fn acknowledge(&self, reader: &Reader, pulled: &Pulled) -> impl Future<Output = laravel::Result<Hold>> + Send;

    // the event comes back at this process' next pull
    fn release(&self, reader: &Reader, pulled: &Pulled) -> impl Future<Output = laravel::Result<Hold>> + Send;

    // at a stop: what the process held goes to the others at once
    fn leave(&self, reader: &Reader) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = reader;

        async { Ok(()) }
    }

    // a driver that keeps a single reader per service says so, then honours `reader.single()`
    fn keeps_a_single_reader(&self) -> bool {
        false
    }

    // the optional ones: without them, `stream:skip` fails and `stream:monitor` shows no lag
    fn skip_oldest(
        &self,
        service: &str,
        stream: &str,
    ) -> impl Future<Output = laravel::Result<Option<Envelope>>> + Send {
        let _ = (service, stream);

        async { Err(laravel::Error::msg("this stream driver can't skip events")) }
    }

    fn skip_until(
        &self,
        service: &str,
        stream: &str,
        until: Position,
    ) -> impl Future<Output = laravel::Result<u64>> + Send {
        let _ = (service, stream, until);

        async { Err(laravel::Error::msg("this stream driver can't skip events")) }
    }

    fn status(&self, service: &str, stream: &str) -> impl Future<Output = laravel::Result<Option<StreamStatus>>> + Send {
        let _ = (service, stream);

        async { Ok(None) }
    }

    // a slice of the stream, without taking anything: what comes after `after`, from `since` to `until`, at most
    // `count` events, oldest first; for `stream:replay` and `stream:export`
    fn read(&self, stream: &str, range: &Range) -> impl Future<Output = laravel::Result<Vec<Pulled>>> + Send {
        let _ = (stream, range);

        async { Err(laravel::Error::msg("this stream driver can't read a slice of its stream")) }
    }

    // the position up to which every service reading the stream acknowledged; `None` when nothing is
    fn confirmed_until(&self, stream: &str) -> impl Future<Output = laravel::Result<Option<String>>> + Send {
        let _ = stream;

        async { Err(laravel::Error::msg("this stream driver can't tell what every reader acknowledged")) }
    }

    // removes what every service acknowledged, up to `confirmed_until`; how many events went
    fn trim(&self, stream: &str) -> impl Future<Output = laravel::Result<u64>> + Send {
        let _ = stream;

        async { Err(laravel::Error::msg("this stream driver can't trim its stream")) }
    }

    // `defer`'s failures, kept per service and stream; a second failure of the same handler on the same event
    // adds one to the kept one, else the failure is kept as given
    fn record_failure(&self, service: &str, failure: &Failure) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = (service, failure);

        async { Err(laravel::Error::msg("this stream driver keeps no failures")) }
    }

    // most recent first
    fn failures(&self, service: &str, stream: &str) -> impl Future<Output = laravel::Result<Vec<Failure>>> + Send {
        let _ = (service, stream);

        async { Err(laravel::Error::msg("this stream driver keeps no failures")) }
    }

    fn forget_failure(&self, service: &str, failure: &Failure) -> impl Future<Output = laravel::Result<bool>> + Send {
        let _ = (service, failure);

        async { Err(laravel::Error::msg("this stream driver keeps no failures")) }
    }

    // the failure goes, and its event comes back to the service's next pull for this handler only; false when
    // it was already gone, so two `stream:retry-failures` never send it back twice
    fn retry_failure(&self, service: &str, failure: &Failure) -> impl Future<Output = laravel::Result<bool>> + Send {
        let _ = (service, failure);

        async { Err(laravel::Error::msg("this stream driver keeps no failures")) }
    }

    // `handle_once`: whether this handler already succeeded on this event
    fn was_handled(
        &self,
        service: &str,
        envelope: &Envelope,
        handler: &str,
    ) -> impl Future<Output = laravel::Result<bool>> + Send {
        let _ = (service, envelope, handler);

        async { Err(laravel::Error::msg("this stream driver can't keep what was handled")) }
    }

    fn record_handled(
        &self,
        service: &str,
        envelope: &Envelope,
        handler: &str,
        ttl: Duration,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = (service, envelope, handler, ttl);

        async { Err(laravel::Error::msg("this stream driver can't keep what was handled")) }
    }
}
