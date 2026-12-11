use std::sync::Arc;

use futures_util::future::BoxFuture;
use tracing::Instrument;

use crate::Archipelago;
use crate::stream::drivers::AnyStreamTransport;
use crate::stream::handlers::{self, __Handler};
use crate::stream::interceptors::{HandleNext, ReceiveNext};
use crate::stream::streams::Streams;
use crate::stream::{Envelope, HandlerOptions, StreamInterceptors};

// what a consumer needs to run the service's handlers its own way, as `direct` and `inbox` do

// a handler of the service, found by the event it reads
#[derive(Clone, Copy)]
pub struct Handler(&'static __Handler);

// the service's handlers of this event; none when the event names other recipients
pub fn handlers(envelope: &Envelope) -> Vec<Handler> {
    let config = laravel::config();
    let archipelago = config.section::<Archipelago>();
    if !envelope.recipients.is_empty() && !envelope.recipients.contains(&archipelago.name) {
        return Vec::new();
    }

    handlers::handlers(archipelago, &envelope.name).map(Handler).collect()
}

// `None` when no handler of the service bears that name any more, such as after a rename
pub fn handler(envelope: &Envelope, name: &str) -> Option<Handler> {
    let config = laravel::config();

    handlers::handler(config.section::<Archipelago>(), &envelope.name, name).map(Handler)
}

// the transport of a stream: the driver of its declaration, else EVENT_STREAM_TRANSPORT_DRIVER for `default`
pub async fn transport(stream: &str) -> laravel::Result<Arc<dyn AnyStreamTransport>> {
    laravel::resolve::<Streams>().await?.transport(stream).await
}

// the service's interceptors around one event, from its pull to its acknowledgement
pub async fn receiving<'a>(
    envelope: &'a Envelope,
    work: &'a (dyn Fn() -> BoxFuture<'a, laravel::Result<()>> + Send + Sync + 'a),
) -> laravel::Result<()> {
    let interceptors = laravel::resolve::<StreamInterceptors>().await?;
    let last = || -> BoxFuture<'_, laravel::Result<()>> { work() };

    ReceiveNext::new(envelope, interceptors.list(), &last).run().await
}

impl Handler {
    // such as `analytics::handlers::record_signup`
    pub fn name(&self) -> &'static str {
        (self.0.function)()
    }

    // its own options, then its stream's declaration, then the service's settings
    pub fn options(&self, envelope: &Envelope) -> HandlerOptions {
        let config = laravel::config();

        (self.0.options)().or(&config.section::<Archipelago>().handler_options(&envelope.stream))
    }

    // one try, inside the service's interceptors, then the handler's own
    pub async fn run(&self, envelope: &Envelope) -> laravel::Result<()> {
        let config = laravel::config();
        let service = config.section::<Archipelago>().name.as_str();
        let mut around = laravel::resolve::<StreamInterceptors>().await?.list().to_vec();
        around.extend((self.0.interceptors)());
        let handler = self.0;
        let last = || -> BoxFuture<'_, laravel::Result<()>> { Box::pin(handlers::run(handler, envelope, service)) };

        let span = tracing::info_span!(
            "event",
            otel.kind = "consumer",
            event.name = %envelope.name,
            event.id = %envelope.id,
            handler = self.name()
        );
        crate::propagation::continue_trace(
            &span,
            envelope.headers.iter().map(|(name, value)| (name.as_str(), value.as_str())),
        );

        HandleNext::new(envelope, self.name(), &around, &last).run().instrument(span).await
    }
}
