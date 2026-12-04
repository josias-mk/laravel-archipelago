use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

use crate::Microservice;
use crate::rpc::interceptors::AnyRpcInterceptor;
use crate::rpc::{Call, Message, Next, RpcInterceptors};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// A function marked #[answers], found when the service receives a call...
#[doc(hidden)]
pub struct __Answer {
    pub service: &'static str,
    pub message: &'static str,
    pub version: u32,
    pub function: fn() -> &'static str,
    pub handle: fn(Value) -> BoxFuture<'static, laravel::Result<Option<Value>>>,
    pub interceptors: fn() -> Vec<Arc<dyn AnyRpcInterceptor>>,
}

inventory::collect!(__Answer);

pub async fn answer(call: Call) -> laravel::Result<Option<Value>> {
    let config = laravel::config();
    let service = &config.section::<Microservice>().name;
    let Some(registration) = inventory::iter::<__Answer>().find(|registration| {
        registration.service == service && registration.message == call.message && registration.version == call.version
    }) else {
        return Err(laravel::abort_with(
            400,
            format!("{service} doesn't answer {} version {}", call.message, call.version),
        ));
    };

    let mut interceptors = laravel::resolve::<RpcInterceptors>().await?.list().to_vec();
    interceptors.extend((registration.interceptors)());

    let handle = registration.handle;
    let answer = || -> BoxFuture<'_, laravel::Result<Option<Value>>> { handle(call.payload.clone()) };

    Next::new(&call, &interceptors, &answer).run().await
}

#[doc(hidden)]
pub async fn __answer<M, F, Fut>(payload: Value, function: F) -> laravel::Result<Option<Value>>
where
    M: Message,
    F: FnOnce(M) -> Fut,
    Fut: Future<Output = laravel::Result<Option<M::Answer>>>,
{
    let message: M = serde_json::from_value(payload).map_err(|error| laravel::abort_with(422, error.to_string()))?;
    message.validate().await?;

    match function(message).await? {
        Some(answer) => Ok(Some(serde_json::to_value(answer)?)),
        None => Ok(None),
    }
}
