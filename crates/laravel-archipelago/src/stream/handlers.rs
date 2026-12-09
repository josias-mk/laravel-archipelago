use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures_util::future::BoxFuture;
use laravel::container::{Callback, CallbackResult};
use laravel::time::ExactDuration;
use serde_json::Value;

use crate::Archipelago;
use crate::stream::interceptors::AnyStreamInterceptor;
use crate::stream::{Envelope, Event};
use crate::wait::Backoff;

#[doc(hidden)]
pub struct __Handler {
    pub crate_name: &'static str,
    pub event: &'static str,
    pub version: u32,
    pub function: fn() -> &'static str,
    pub options: fn() -> HandlerOptions,
    // `#[stream_handler(interceptors = [...])]`: around this handler only, after the service's
    pub interceptors: fn() -> Vec<Arc<dyn AnyStreamInterceptor>>,
    pub handle: fn(Value, u32) -> BoxFuture<'static, laravel::Result<()>>,
}

inventory::collect!(__Handler);

// how a handler is tried, as Laravel Rust's JobOptions for a job: set by `#[stream_handler(...)]`, by a stream's
// declaration and by the service's settings, each taking what the one before left unset
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HandlerOptions {
    // tries before `on_failure` applies; `block` tries until the handler succeeds
    pub tries: Option<u32>,
    pub backoff: Option<Backoff>,
    pub on_failure: Option<OnHandleFailure>,
    pub handle_once: bool,
}

impl HandlerOptions {
    // what is unset here comes from `fallback`: the handler's, then the stream's, then the service's
    #[must_use]
    pub fn or(self, fallback: &HandlerOptions) -> HandlerOptions {
        HandlerOptions {
            tries: self.tries.or(fallback.tries),
            backoff: self.backoff.or_else(|| fallback.backoff.clone()),
            on_failure: self.on_failure.or(fallback.on_failure),
            handle_once: self.handle_once || fallback.handle_once,
        }
    }

    // 1 when nothing says otherwise
    pub fn tries(&self) -> u32 {
        self.tries.unwrap_or(1).max(1)
    }

    // no wait when nothing says otherwise
    pub fn backoff(&self) -> Backoff {
        self.backoff.clone().unwrap_or_else(|| Backoff::new([]))
    }

    // block when nothing says otherwise
    pub fn on_failure(&self) -> OnHandleFailure {
        self.on_failure.unwrap_or(OnHandleFailure::Block)
    }
}

#[doc(hidden)]
pub fn __backoff(waits: impl IntoIterator<Item = ExactDuration>) -> Backoff {
    Backoff::new(waits.into_iter().map(Duration::from))
}

// every handler of the program, by event name, gathered once; the service runs those of the crates it discovered
pub(crate) fn handlers<'a>(
    archipelago: &'a Archipelago,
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
        .filter(|handler| archipelago.runs_handlers_of(handler.crate_name))
}

// `None` when no handler of the service bears that name any more, such as after a rename
pub(crate) fn handler(archipelago: &Archipelago, event: &str, name: &str) -> Option<&'static __Handler> {
    handlers(archipelago, event).find(|handler| (handler.function)() == name)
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

    EMITTER
        .scope(envelope.emitter.clone(), (handler.handle)(envelope.payload.clone(), envelope.version))
        .await
}

tokio::task_local! {
    // the service that emitted the event under way: a copy is written only from its owner's announcements
    static EMITTER: String;
}

#[cfg(feature = "database")]
fn emitter() -> String {
    EMITTER.try_with(Clone::clone).unwrap_or_default()
}

// the package's handlers of the copies, run by every service: they do nothing for a service that keeps no copy
// of the source, or owns no source wanted
#[cfg(feature = "database")]
inventory::submit! {
    __Handler {
        crate_name: env!("CARGO_CRATE_NAME"),
        event: crate::shadow::CHANGED,
        version: 1,
        function: || "laravel_archipelago::shadow::changed",
        options: HandlerOptions::default,
        interceptors: Vec::new,
        handle: |payload, _| Box::pin(async move { crate::shadow::changed(payload, &emitter()).await }),
    }
}

#[cfg(feature = "database")]
inventory::submit! {
    __Handler {
        crate_name: env!("CARGO_CRATE_NAME"),
        event: crate::shadow::WANTED,
        version: 1,
        function: || "laravel_archipelago::shadow::wanted",
        options: HandlerOptions::default,
        interceptors: Vec::new,
        handle: |payload, _| Box::pin(crate::shadow::wanted(payload)),
    }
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
