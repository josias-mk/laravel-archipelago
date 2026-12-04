mod consumer;
pub(crate) mod drivers;
pub(crate) mod emit;
pub(crate) mod handlers;
pub(crate) mod streams;
mod transports;

use std::collections::BTreeMap;
use std::future::Future;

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

pub trait StreamTransport: Send + Sync + 'static {
    fn publish(&self, envelope: &Envelope) -> impl Future<Output = laravel::Result<()>> + Send;

    fn consume(&self, consumer: &Consumer) -> impl Future<Output = laravel::Result<()>> + Send;
}
