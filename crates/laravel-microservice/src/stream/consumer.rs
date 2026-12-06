use std::future::Future;

use crate::stream::{Failure, Reader};

// how the service receives its events: EVENT_STREAM_CONSUMER_DRIVER; it calls the transport, never the reverse
pub trait Consumer: Send + Sync + 'static {
    // `stream:consume`: pulls, handles and acknowledges until asked to stop
    fn consume(&self, reader: &Reader) -> impl Future<Output = laravel::Result<()>> + Send;

    // `stream:list-failures`, most recent first
    fn failed(&self, stream: &str) -> impl Future<Output = laravel::Result<Vec<Failure>>> + Send;

    // `stream:retry-failures`: each failure's event comes back for its handler only; false for one already gone
    fn retry(&self, failures: &[Failure]) -> impl Future<Output = laravel::Result<Vec<bool>>> + Send;

    // `stream:forget-failure` and `stream:flush-failures`
    fn forget(&self, failures: &[Failure]) -> impl Future<Output = laravel::Result<u64>> + Send;
}
