use std::future::Future;
use std::sync::Arc;

use futures_util::future::BoxFuture;

use crate::stream::{Envelope, Published};

// code around the four moments of an event: its emission and its send, on the service that emits; its reception
// and each handler's run, on the service that receives. Each method runs the rest with `next.run()`, and may
// work before and after it
pub trait StreamInterceptor: Send + Sync + 'static {
    // around `emit()`, in the emitter's request: the envelope may change before it goes on
    fn emitting(&self, envelope: Envelope, next: EmitNext<'_>) -> impl Future<Output = laravel::Result<()>> + Send {
        next.run(envelope)
    }

    // around the send of one stream's events to the transport
    fn publishing(&self, envelopes: &[Envelope], next: PublishNext<'_>) -> impl Future<Output = Published> + Send {
        let _ = envelopes;

        next.run()
    }

    // around one event, from its pull to its acknowledgement
    fn receiving(&self, envelope: &Envelope, next: ReceiveNext<'_>) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = envelope;

        next.run()
    }

    // around each try of each handler
    fn handling(
        &self,
        envelope: &Envelope,
        handler: &str,
        next: HandleNext<'_>,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = (envelope, handler);

        next.run()
    }
}

type Emit<'a> = dyn Fn(Envelope) -> BoxFuture<'a, laravel::Result<()>> + Send + Sync + 'a;
type Publish<'a> = dyn Fn() -> BoxFuture<'a, Published> + Send + Sync + 'a;
type Run<'a> = dyn Fn() -> BoxFuture<'a, laravel::Result<()>> + Send + Sync + 'a;

pub struct EmitNext<'a> {
    interceptors: &'a [Arc<dyn AnyStreamInterceptor>],
    last: &'a Emit<'a>,
}

impl<'a> EmitNext<'a> {
    pub(crate) fn new(interceptors: &'a [Arc<dyn AnyStreamInterceptor>], last: &'a Emit<'a>) -> Self {
        Self { interceptors, last }
    }

    pub fn run(self, envelope: Envelope) -> BoxFuture<'a, laravel::Result<()>> {
        match self.interceptors.split_first() {
            Some((interceptor, rest)) => interceptor.emitting(envelope, EmitNext::new(rest, self.last)),
            None => (self.last)(envelope),
        }
    }
}

pub struct PublishNext<'a> {
    envelopes: &'a [Envelope],
    interceptors: &'a [Arc<dyn AnyStreamInterceptor>],
    last: &'a Publish<'a>,
}

impl<'a> PublishNext<'a> {
    pub(crate) fn new(
        envelopes: &'a [Envelope],
        interceptors: &'a [Arc<dyn AnyStreamInterceptor>],
        last: &'a Publish<'a>,
    ) -> Self {
        Self {
            envelopes,
            interceptors,
            last,
        }
    }

    pub fn run(self) -> BoxFuture<'a, Published> {
        match self.interceptors.split_first() {
            Some((interceptor, rest)) => {
                interceptor.publishing(self.envelopes, PublishNext::new(self.envelopes, rest, self.last))
            }
            None => (self.last)(),
        }
    }
}

pub struct ReceiveNext<'a> {
    envelope: &'a Envelope,
    interceptors: &'a [Arc<dyn AnyStreamInterceptor>],
    last: &'a Run<'a>,
}

impl<'a> ReceiveNext<'a> {
    pub(crate) fn new(
        envelope: &'a Envelope,
        interceptors: &'a [Arc<dyn AnyStreamInterceptor>],
        last: &'a Run<'a>,
    ) -> Self {
        Self {
            envelope,
            interceptors,
            last,
        }
    }

    pub fn run(self) -> BoxFuture<'a, laravel::Result<()>> {
        match self.interceptors.split_first() {
            Some((interceptor, rest)) => {
                interceptor.receiving(self.envelope, ReceiveNext::new(self.envelope, rest, self.last))
            }
            None => (self.last)(),
        }
    }
}

pub struct HandleNext<'a> {
    envelope: &'a Envelope,
    handler: &'a str,
    interceptors: &'a [Arc<dyn AnyStreamInterceptor>],
    last: &'a Run<'a>,
}

impl<'a> HandleNext<'a> {
    pub(crate) fn new(
        envelope: &'a Envelope,
        handler: &'a str,
        interceptors: &'a [Arc<dyn AnyStreamInterceptor>],
        last: &'a Run<'a>,
    ) -> Self {
        Self {
            envelope,
            handler,
            interceptors,
            last,
        }
    }

    pub fn run(self) -> BoxFuture<'a, laravel::Result<()>> {
        match self.interceptors.split_first() {
            Some((interceptor, rest)) => interceptor.handling(
                self.envelope,
                self.handler,
                HandleNext::new(self.envelope, self.handler, rest, self.last),
            ),
            None => (self.last)(),
        }
    }
}

// Carries the emitter's context values to the handlers of the services that receive the event, as a queued job keeps
// the values of the code that dispatched it.
pub struct PropagateContext;

impl StreamInterceptor for PropagateContext {
    async fn emitting(&self, mut envelope: Envelope, next: EmitNext<'_>) -> laravel::Result<()> {
        envelope.headers.extend(crate::propagation::context_headers());

        next.run(envelope).await
    }

    async fn handling(&self, envelope: &Envelope, _handler: &str, next: HandleNext<'_>) -> laravel::Result<()> {
        crate::propagation::restore_context(&envelope.headers);

        next.run().await
    }
}

// those of the whole service, set by `with_interceptors`
#[derive(Clone, Default)]
pub struct StreamInterceptors {
    interceptors: Vec<Arc<dyn AnyStreamInterceptor>>,
}

impl StreamInterceptors {
    pub fn append(&mut self, interceptor: impl StreamInterceptor) -> &mut Self {
        self.interceptors.push(Arc::new(interceptor));

        self
    }

    pub(crate) fn list(&self) -> &[Arc<dyn AnyStreamInterceptor>] {
        &self.interceptors
    }
}

// StreamInterceptor in a form a list can hold
#[doc(hidden)]
pub trait AnyStreamInterceptor: Send + Sync {
    fn emitting<'a>(&'a self, envelope: Envelope, next: EmitNext<'a>) -> BoxFuture<'a, laravel::Result<()>>;

    fn publishing<'a>(&'a self, envelopes: &'a [Envelope], next: PublishNext<'a>) -> BoxFuture<'a, Published>;

    fn receiving<'a>(&'a self, envelope: &'a Envelope, next: ReceiveNext<'a>) -> BoxFuture<'a, laravel::Result<()>>;

    fn handling<'a>(
        &'a self,
        envelope: &'a Envelope,
        handler: &'a str,
        next: HandleNext<'a>,
    ) -> BoxFuture<'a, laravel::Result<()>>;
}

impl<T: StreamInterceptor> AnyStreamInterceptor for T {
    fn emitting<'a>(&'a self, envelope: Envelope, next: EmitNext<'a>) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamInterceptor::emitting(self, envelope, next))
    }

    fn publishing<'a>(&'a self, envelopes: &'a [Envelope], next: PublishNext<'a>) -> BoxFuture<'a, Published> {
        Box::pin(StreamInterceptor::publishing(self, envelopes, next))
    }

    fn receiving<'a>(&'a self, envelope: &'a Envelope, next: ReceiveNext<'a>) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamInterceptor::receiving(self, envelope, next))
    }

    fn handling<'a>(
        &'a self,
        envelope: &'a Envelope,
        handler: &'a str,
        next: HandleNext<'a>,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamInterceptor::handling(self, envelope, handler, next))
    }
}

#[doc(hidden)]
pub fn __interceptor(interceptor: impl StreamInterceptor) -> Arc<dyn AnyStreamInterceptor> {
    Arc::new(interceptor)
}
