mod commands;
mod config;
mod polling;
mod provider;

pub use config::{PollingPublisher, RelayDriver};
pub use provider::PollingPublisherServiceProvider;

// the value of EVENT_STREAM_PUBLISHER_DRIVER that chooses this publisher
pub(crate) const NAME: &str = "polling";
