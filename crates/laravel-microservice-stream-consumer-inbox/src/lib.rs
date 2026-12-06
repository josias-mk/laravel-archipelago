mod commands;
mod inbox;
mod provider;

pub use provider::InboxConsumerServiceProvider;

// the value of EVENT_STREAM_CONSUMER_DRIVER that chooses this consumer
pub(crate) const NAME: &str = "inbox";
