mod answers;
pub(crate) mod calls;
pub(crate) mod drivers;
mod interceptors;
mod pending;

use std::collections::BTreeMap;
use std::future::Future;

use laravel::errors::Status;
use laravel::validation::Validate;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use laravel_archipelago_macros::{Message, answers};

pub use self::answers::answer;
pub use self::interceptors::{Next, PropagateContext, RetryGuard, RpcInterceptor, RpcInterceptors};
pub use self::pending::PendingCall;

#[doc(hidden)]
pub use self::answers::{__Answer, __answer};
#[doc(hidden)]
pub use self::drivers::{AnyRpcTransport, __RpcTransport, __rpc_transport};
#[doc(hidden)]
pub use self::interceptors::__interceptor;

pub trait Message: Serialize + DeserializeOwned + Validate + Send + Sync + 'static {
    type Answer: Serialize + DeserializeOwned + Send + Sync + 'static;

    const SERVICE: &'static str;
    const NAME: &'static str;
    const VERSION: u32;
}

// a call as the package sees it on both sides; where the called service is reached is the driver's business
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Call {
    pub service: String,
    pub message: String,
    pub version: u32,
    pub payload: Value,
    pub headers: BTreeMap<String, String>,
}

#[derive(Debug, thiserror::Error, Status)]
#[error("{service} didn't answer {message}: {reason}")]
#[status(503)]
pub struct Unavailable {
    pub service: String,
    pub message: String,
    pub reason: String,
}

pub trait RpcTransport: Send + Sync + 'static {
    fn invoke(&self, call: &Call) -> impl Future<Output = laravel::Result<Option<Value>>> + Send;
}

pub fn send<M: Message>(message: M) -> PendingCall<M> {
    PendingCall::new(message)
}

pub async fn forget(key: &str) -> laravel::Result<()> {
    laravel::resolve::<calls::Calls>().await?.forget(key).await
}
