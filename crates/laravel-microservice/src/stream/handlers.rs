use std::future::Future;
use std::pin::Pin;

use laravel::container::{Callback, CallbackResult};
use serde_json::Value;

use crate::Microservice;
use crate::stream::drivers::stream_drivers;
use crate::stream::failures::Failure;
use crate::stream::streams::Streams;
use crate::stream::{Envelope, Event};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[doc(hidden)]
pub struct __Handler {
    pub crate_name: &'static str,
    pub event: &'static str,
    pub version: u32,
    pub function: fn() -> &'static str,
    pub handle: fn(Value, u32) -> BoxFuture<'static, laravel::Result<()>>,
}

inventory::collect!(__Handler);

fn handlers(event: &str) -> Vec<&'static __Handler> {
    let drivers = stream_drivers();

    inventory::iter::<__Handler>()
        .filter(|handler| handler.event == event && drivers.discovers(handler.crate_name))
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnHandleFailure {
    Block,
    Skip,
    Defer,
}

impl OnHandleFailure {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "block" => Some(Self::Block),
            "skip" => Some(Self::Skip),
            "defer" => Some(Self::Defer),
            _ => None,
        }
    }
}

// block stops at the first failure and fails, so the driver doesn't acknowledge; skip and defer run every
// handler and succeed, defer noting each handler that failed
pub(crate) async fn deliver(envelope: &Envelope) -> laravel::Result<()> {
    let microservice = laravel::config().section::<Microservice>().clone();
    if !envelope.recipients.is_empty() && !envelope.recipients.contains(&microservice.name) {
        return Ok(());
    }
    let conduct = OnHandleFailure::parse(&microservice.consumer_on_failure).ok_or_else(|| {
        laravel::Error::msg(format!(
            "EVENT_STREAM_CONSUMER_ON_FAILURE is `{}`; it takes `block`, `skip` or `defer`",
            microservice.consumer_on_failure
        ))
    })?;

    for handler in handlers(&envelope.name) {
        let Err(error) = run(handler, envelope, &microservice.name).await else {
            continue;
        };
        match conduct {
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
    let handler = handlers(&failure.envelope.name)
        .into_iter()
        .find(|handler| (handler.function)() == failure.handler_name)?;
    let service = laravel::config().section::<Microservice>().name.clone();

    Some(run(handler, &failure.envelope, &service).await)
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
