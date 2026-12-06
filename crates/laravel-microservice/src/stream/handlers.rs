use std::collections::HashMap;
use std::str::FromStr;
use std::sync::LazyLock;

use futures_util::future::BoxFuture;
use laravel::container::{Callback, CallbackResult};
use serde_json::Value;

use crate::Microservice;
use crate::stream::failures::Failure;
use crate::stream::streams::Streams;
use crate::stream::{Envelope, Event};

#[doc(hidden)]
pub struct __Handler {
    pub crate_name: &'static str,
    pub event: &'static str,
    pub version: u32,
    pub function: fn() -> &'static str,
    pub handle: fn(Value, u32) -> BoxFuture<'static, laravel::Result<()>>,
}

inventory::collect!(__Handler);

// every handler of the program, by event name, gathered once; the service runs those of the crates it discovered
fn handlers<'a>(microservice: &'a Microservice, event: &str) -> impl Iterator<Item = &'static __Handler> + 'a {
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

// EVENT_STREAM_CONSUMER_ON_FAILURE: what a handler's failure does to the event
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnHandleFailure {
    Block,
    Skip,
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

// block stops at the first failure and fails, so the driver doesn't acknowledge; skip and defer run every
// handler and succeed, defer noting each handler that failed
pub(crate) async fn deliver(envelope: &Envelope) -> laravel::Result<()> {
    let config = laravel::config();
    let microservice = config.section::<Microservice>();
    if !envelope.recipients.is_empty() && !envelope.recipients.contains(&microservice.name) {
        return Ok(());
    }

    for handler in handlers(microservice, &envelope.name) {
        let Err(error) = run(handler, envelope, &microservice.name).await else {
            continue;
        };
        match microservice.consumer_on_failure {
            OnHandleFailure::Block => return Err(error),
            OnHandleFailure::Skip => laravel::report(error),
            OnHandleFailure::Defer => {
                laravel::resolve::<Streams>()
                    .await?
                    .failures()?
                    .record(envelope, (handler.function)(), &error)
                    .await?;
                laravel::report(error);
            }
        }
    }

    Ok(())
}

async fn run(handler: &__Handler, envelope: &Envelope, service: &str) -> laravel::Result<()> {
    if envelope.version > handler.version {
        return Err(laravel::Error::msg(format!(
            "{service} reads {} up to version {}, and this one is version {}: deploy {service} first",
            envelope.name, handler.version, envelope.version
        )));
    }

    (handler.handle)(envelope.payload.clone(), envelope.version).await
}

// `None` when no handler of the service bears that name any more, such as after a rename
pub(crate) async fn retry(failure: &Failure) -> Option<laravel::Result<()>> {
    let config = laravel::config();
    let microservice = config.section::<Microservice>();
    let handler =
        handlers(microservice, &failure.envelope.name).find(|handler| (handler.function)() == failure.handler_name)?;

    Some(run(handler, &failure.envelope, &microservice.name).await)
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
