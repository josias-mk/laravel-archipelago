use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

use futures_util::future::BoxFuture;
use laravel::container::{Callback, CallbackResult};
use laravel::time::ExactDuration;
use serde_json::Value;

use crate::Microservice;
use crate::stream::interceptors::AnyStreamInterceptor;
use crate::stream::{Envelope, Event};

#[doc(hidden)]
pub struct __Handler {
    pub crate_name: &'static str,
    pub event: &'static str,
    pub version: u32,
    pub function: fn() -> &'static str,
    pub options: fn() -> __HandlerOptions,
    // `#[stream_handler(interceptors = [...])]`: around this handler only, after the service's
    pub interceptors: fn() -> Vec<Arc<dyn AnyStreamInterceptor>>,
    pub handle: fn(Value, u32) -> BoxFuture<'static, laravel::Result<()>>,
}

inventory::collect!(__Handler);

// what `#[stream_handler(tries = 3, backoff = [...], on_failure = defer, handle_once)]` sets; what it leaves
// unset comes from the stream's declaration, then from the service's settings
#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct __HandlerOptions {
    pub tries: Option<u32>,
    pub backoff: Option<Vec<ExactDuration>>,
    pub on_failure: Option<OnHandleFailure>,
    pub handle_once: bool,
}

// every handler of the program, by event name, gathered once; the service runs those of the crates it discovered
pub(crate) fn handlers<'a>(
    microservice: &'a Microservice,
    event: &str,
) -> impl Iterator<Item = &'static __Handler> + 'a {
    static BY_EVENT: LazyLock<HashMap<&'static str, Vec<&'static __Handler>>> = LazyLock::new(|| {
        let mut by_event: HashMap<_, Vec<_>> = HashMap::new();
        for handler in inventory::iter::<__Handler>() {
            by_event.entry(handler.event).or_default().push(handler);
        }

        by_event
    });

    BY_EVENT
        .get(event)
        .into_iter()
        .flatten()
        .copied()
        .filter(|handler| microservice.runs_handlers_of(handler.crate_name))
}

// `None` when no handler of the service bears that name any more, such as after a rename
pub(crate) fn handler(microservice: &Microservice, event: &str, name: &str) -> Option<&'static __Handler> {
    handlers(microservice, event).find(|handler| (handler.function)() == name)
}

// what a handler's failure does to the event, once its tries are spent
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnHandleFailure {
    // tries again after the backoff, and the next events of the stream wait
    Block,
    // gives the handler up for this event
    Skip,
    // keeps the failure for `stream:retry-failures`, and goes on with the next events
    Defer,
}

impl FromStr for OnHandleFailure {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, String> {
        match value {
            "block" => Ok(Self::Block),
            "skip" => Ok(Self::Skip),
            "defer" => Ok(Self::Defer),
            _ => Err(format!("`{value}` isn't one of: block, skip, defer")),
        }
    }
}

pub(crate) async fn run(handler: &__Handler, envelope: &Envelope, service: &str) -> laravel::Result<()> {
    if envelope.version > handler.version {
        return Err(laravel::Error::msg(format!(
            "{service} reads {} up to version {}, and this one is version {}: deploy {service} first",
            envelope.name, handler.version, envelope.version
        )));
    }

    (handler.handle)(envelope.payload.clone(), envelope.version).await
}

#[doc(hidden)]
pub fn __event<E: Event>(payload: Value, from: u32) -> laravel::Result<E> {
    let payload = if from < E::VERSION {
        E::upcast(from, payload)
    } else {
        payload
    };

    Ok(serde_json::from_value(payload)?)
}

#[doc(hidden)]
pub async fn __call<H, Args>(handler: H) -> laravel::Result<()>
where
    H: Callback<Args>,
    H::Output: CallbackResult,
{
    handler.call().await?.into_result()
}
