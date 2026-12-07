use std::future::Future;

use futures_util::future::BoxFuture;

use crate::stream::streams::Streams;
use crate::stream::{Envelope, Published};

// how an emitted event leaves the service: EVENT_STREAM_PUBLISHER_DRIVER
pub trait Publisher: Send + Sync + 'static {
    // called by `emit()`, inside the caller's transaction when there is one
    fn emit(&self, envelope: Envelope) -> impl Future<Output = laravel::Result<()>> + Send;

    // for `stream:status`: the emitted events not sent yet; `None` when the publisher keeps none
    fn waiting(&self) -> impl Future<Output = laravel::Result<Option<u64>>> + Send {
        async { Ok(None) }
    }
}

// one stream's events through the service's transport, or to the active fake, in order
pub async fn send(envelopes: &[Envelope]) -> Published {
    match laravel::resolve::<Streams>().await {
        Ok(streams) => streams.publish(envelopes).await,
        Err(error) => Published::failed(error),
    }
}

// sends right after the commit, or at once outside a transaction: lost if the process stops in between
pub(crate) struct Direct;

impl Publisher for Direct {
    async fn emit(&self, envelope: Envelope) -> laravel::Result<()> {
        laravel::db::after_commit(move || async move { send(&[envelope]).await.into_result().map(drop) }).await
    }
}

// Publisher in a form a catalogue can hold
#[doc(hidden)]
pub trait AnyPublisher: Send + Sync {
    fn emit(&self, envelope: Envelope) -> BoxFuture<'_, laravel::Result<()>>;

    fn waiting(&self) -> BoxFuture<'_, laravel::Result<Option<u64>>>;
}

impl<T: Publisher> AnyPublisher for T {
    fn emit(&self, envelope: Envelope) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(Publisher::emit(self, envelope))
    }

    fn waiting(&self) -> BoxFuture<'_, laravel::Result<Option<u64>>> {
        Box::pin(Publisher::waiting(self))
    }
}
