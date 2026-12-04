use std::future::Future;
use std::pin::Pin;

use laravel::container::{Callback, CallbackResult};
use serde_json::Value;

use crate::Microservice;
use crate::stream::drivers::stream_drivers;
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

pub(crate) async fn deliver(envelope: &Envelope) -> laravel::Result<()> {
    let service = laravel::config().section::<Microservice>().name.clone();
    if !envelope.recipients.is_empty() && !envelope.recipients.contains(&service) {
        return Ok(());
    }

    let handlers = handlers(&envelope.name);
    if let Some(handler) = handlers.iter().find(|handler| envelope.version > handler.version) {
        return Err(laravel::Error::msg(format!(
            "{service} reads {} up to version {}, and this one is version {}: deploy {service} first",
            envelope.name, handler.version, envelope.version
        )));
    }

    for handler in handlers {
        (handler.handle)(envelope.payload.clone(), envelope.version).await?;
    }

    Ok(())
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
