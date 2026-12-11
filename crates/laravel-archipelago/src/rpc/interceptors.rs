use std::future::Future;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use laravel::cache;
use serde_json::Value;

use crate::Archipelago;
use crate::rpc::Call;

pub trait RpcInterceptor: Send + Sync + 'static {
    fn outgoing(&self, call: &mut Call) {
        let _ = call;
    }

    fn incoming(&self, call: &Call, next: Next<'_>) -> impl Future<Output = laravel::Result<Option<Value>>> + Send {
        let _ = call;

        next.run()
    }
}

pub struct Next<'a> {
    call: &'a Call,
    interceptors: &'a [Arc<dyn AnyRpcInterceptor>],
    answer: &'a (dyn Fn() -> BoxFuture<'a, laravel::Result<Option<Value>>> + Send + Sync),
}

impl<'a> Next<'a> {
    pub(crate) fn new(
        call: &'a Call,
        interceptors: &'a [Arc<dyn AnyRpcInterceptor>],
        answer: &'a (dyn Fn() -> BoxFuture<'a, laravel::Result<Option<Value>>> + Send + Sync),
    ) -> Self {
        Self {
            call,
            interceptors,
            answer,
        }
    }

    pub fn run(self) -> BoxFuture<'a, laravel::Result<Option<Value>>> {
        match self.interceptors.split_first() {
            Some((interceptor, rest)) => interceptor.incoming(self.call, Next::new(self.call, rest, self.answer)),
            None => (self.answer)(),
        }
    }
}

#[derive(Clone, Default)]
pub struct RpcInterceptors {
    interceptors: Vec<Arc<dyn AnyRpcInterceptor>>,
}

impl RpcInterceptors {
    pub fn append(&mut self, interceptor: impl RpcInterceptor) -> &mut Self {
        self.interceptors.push(Arc::new(interceptor));

        self
    }

    pub(crate) fn list(&self) -> &[Arc<dyn AnyRpcInterceptor>] {
        &self.interceptors
    }
}

pub struct RetryGuard;

impl RpcInterceptor for RetryGuard {
    async fn incoming(&self, call: &Call, next: Next<'_>) -> laravel::Result<Option<Value>> {
        let Some(id) = call.headers.get("call-id") else {
            laravel::abort!(403);
        };
        // RPC_RETRY_GUARD_TIME: rpc-http doesn't start when it's shorter than the time a signature stays accepted
        let remembered = std::time::Duration::from(laravel::config().section::<Archipelago>().rpc_retry_guard_time);
        if !cache::add(&format!("archipelago:call-id:{id}"), true, remembered).await? {
            laravel::abort!(403);
        }

        next.run().await
    }
}

// Carries the caller's context values to the called service, as a queued job keeps the values of the code that dispatched it.
pub struct PropagateContext;

impl RpcInterceptor for PropagateContext {
    fn outgoing(&self, call: &mut Call) {
        call.headers.extend(crate::propagation::context_headers());
    }

    async fn incoming(&self, call: &Call, next: Next<'_>) -> laravel::Result<Option<Value>> {
        crate::propagation::restore_context(&call.headers);

        next.run().await
    }
}

// RpcInterceptor in a form a list can hold...
#[doc(hidden)]
pub trait AnyRpcInterceptor: Send + Sync {
    fn outgoing(&self, call: &mut Call);

    fn incoming<'a>(&'a self, call: &'a Call, next: Next<'a>) -> BoxFuture<'a, laravel::Result<Option<Value>>>;
}

impl<T: RpcInterceptor> AnyRpcInterceptor for T {
    fn outgoing(&self, call: &mut Call) {
        RpcInterceptor::outgoing(self, call);
    }

    fn incoming<'a>(&'a self, call: &'a Call, next: Next<'a>) -> BoxFuture<'a, laravel::Result<Option<Value>>> {
        Box::pin(RpcInterceptor::incoming(self, call, next))
    }
}

#[doc(hidden)]
pub fn __interceptor(interceptor: impl RpcInterceptor) -> Arc<dyn AnyRpcInterceptor> {
    Arc::new(interceptor)
}
