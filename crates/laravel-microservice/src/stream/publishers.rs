use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::stream::streams::Streams;
use crate::stream::{Envelope, Published};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// how an emitted event leaves the service: EVENT_STREAM_PUBLISHER_DRIVER
pub trait Publisher: Send + Sync + 'static {
    // called by `emit()`, inside the caller's transaction when there is one
    fn emit(&self, envelope: Envelope) -> impl Future<Output = laravel::Result<()>> + Send;

    // for `stream:status`: the emitted events not sent yet; `None` when the publisher keeps none
    fn waiting(&self) -> impl Future<Output = laravel::Result<Option<u64>>> + Send {
        async { Ok(None) }
    }
}

// the wait after `failures` failures in a row, from a list of waits whose last one repeats
#[doc(hidden)]
pub fn wait_after(backoff: &[Duration], failures: u32) -> Duration {
    let index = usize::try_from(failures.saturating_sub(1)).unwrap_or(usize::MAX);

    backoff
        .get(index)
        .or_else(|| backoff.last())
        .copied()
        .unwrap_or_default()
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

pub(crate) trait AnyPublisher: Send + Sync {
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
