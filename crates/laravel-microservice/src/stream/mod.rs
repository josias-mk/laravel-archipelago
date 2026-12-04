mod consumer;
pub(crate) mod drivers;
pub(crate) mod emit;
pub(crate) mod failures;
pub(crate) mod handlers;
pub(crate) mod streams;
mod transports;

use std::collections::BTreeMap;
use std::future::Future;

use laravel::time::Timestamp;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use laravel_microservice_macros::{Event, stream_handler};

pub use self::consumer::Consumer;
pub use self::drivers::StreamDrivers;

#[doc(hidden)]
pub use self::handlers::{__Handler, __call, __event};

pub trait Event: Serialize + DeserializeOwned + Clone + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u32;
    const STREAM: &'static str;
    const RELIABLE_PUBLISH: bool;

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
    pub emitted_at: String,
    pub recipients: Vec<String>,
    pub stream: String,
    pub version: u32,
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

pub trait StreamTransport: Send + Sync + 'static {
    fn publish(&self, envelope: &Envelope) -> impl Future<Output = laravel::Result<()>> + Send;

    fn consume(&self, consumer: &Consumer) -> impl Future<Output = laravel::Result<()>> + Send;

    // a driver that keeps a single reader per service says so, then honours `consumer.single_reader()`
    fn keeps_a_single_reader(&self) -> bool {
        false
    }

    // the optional ones: without them, `stream:skip` fails and `stream:status` shows no lag
    fn skip_oldest(&self, consumer: &str) -> impl Future<Output = laravel::Result<Option<Envelope>>> + Send {
        let _ = consumer;

        async { Err(laravel::Error::msg("this stream driver can't skip events")) }
    }

    fn skip_until(&self, consumer: &str, until: Position) -> impl Future<Output = laravel::Result<u64>> + Send {
        let _ = (consumer, until);

        async { Err(laravel::Error::msg("this stream driver can't skip events")) }
    }

    fn status(&self, consumer: &str) -> impl Future<Output = laravel::Result<Option<StreamStatus>>> + Send {
        let _ = consumer;

        async { Ok(None) }
    }
}
