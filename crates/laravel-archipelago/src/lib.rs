mod config;
mod console;
mod foundation;
mod propagation;
mod sync;
pub mod rpc;
#[cfg(feature = "database")]
pub mod shadow;
pub mod stream;
pub mod testing;
pub mod wait;

pub use config::{AnswerStore, Archipelago};
pub use foundation::provider::ArchipelagoServiceProvider;
pub use foundation::{Interceptors, WithInterceptors};

#[doc(hidden)]
pub mod __private {
    pub use futures_util::future::BoxFuture;
    pub use inventory;
    pub use laravel::time::{ExactDuration, ToSpan};
    pub use serde_json;

    pub use crate::propagation::continue_trace;

    // a lifetime as Redis' `PX` and `PEXPIRE` take it, by Laravel Rust's rule: at least one millisecond, since
    // Redis rejects zero, and at most half of a signed 64-bit time, so adding it to now never overflows
    pub fn redis_milliseconds(lifetime: std::time::Duration) -> u64 {
        u64::try_from(lifetime.as_millis())
            .unwrap_or(u64::MAX)
            .clamp(1, i64::MAX as u64 / 2)
    }
}
