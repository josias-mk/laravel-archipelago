mod commands;
mod config;
mod outbox;
mod provider;

pub use config::{OutboxPublisher, RelayDriver};
pub use provider::OutboxPublisherServiceProvider;

// the value of EVENT_STREAM_PUBLISHER_DRIVER that chooses this publisher
pub(crate) const NAME: &str = "outbox";
