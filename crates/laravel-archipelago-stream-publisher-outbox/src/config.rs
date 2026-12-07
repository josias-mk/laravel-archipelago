use std::str::FromStr;

use laravel::config::Section;
use laravel::time::ExactDuration;
use laravel_archipelago::wait::Backoff;

// what only the outbox publisher reads
#[derive(Debug, Clone, Section)]
pub struct OutboxPublisher {
    // the wait when the outbox is empty, as `queue:work --sleep`
    #[env("EVENT_STREAM_PUBLISHER_OUTBOX_SLEEP_TIME", seconds, default = 3)]
    pub sleep_time: ExactDuration,
    // seconds between two sends of a stream that keep failing; the last one repeats
    #[env("EVENT_STREAM_PUBLISHER_OUTBOX_BACKOFF_TIMES", default = Backoff::default())]
    pub backoff_times: Backoff,
    // how many outbox rows of a stream each send takes
    #[env("EVENT_STREAM_PUBLISHER_OUTBOX_PUSH_SIZE", default = 100)]
    pub push_size: u32,
    // past it, a batch counts as failed
    #[env("EVENT_STREAM_PUBLISHER_OUTBOX_TIMEOUT", seconds, default = 30)]
    pub timeout: ExactDuration,
    // where the relays of the service note which one sends each stream
    #[env("EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER", default = RelayDriver::Database)]
    pub relay_driver: RelayDriver,
    // with `redis`: the Redis the instances of the service share
    #[env("EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_URL")]
    pub relay_redis_url: Option<String>,
    // the first word of every Redis key of the stream: the transport's variable, so both follow it
    #[env("EVENT_STREAM_TRANSPORT_REDIS_PREFIX", default = "stream")]
    pub relay_redis_prefix: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayDriver {
    // the event_stream_publication_relays table, one row per stream
    Database,
    // one key per stream and service: {prefix}:{stream}:{service}:relay
    Redis,
}

impl FromStr for RelayDriver {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, String> {
        match value {
            "database" => Ok(Self::Database),
            "redis" => Ok(Self::Redis),
            _ => Err(format!("`{value}` isn't one of: database, redis")),
        }
    }
}

impl OutboxPublisher {
    // the name of the Redis connection that EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_URL opens
    pub(crate) const RELAY_CONNECTION: &'static str = "archipelago-outbox-relay";

    pub(crate) fn relays(&self, service: &str) -> Relays {
        match self.relay_driver {
            RelayDriver::Database => Relays::Database,
            RelayDriver::Redis => Relays::Redis {
                connection: Self::RELAY_CONNECTION.to_owned(),
                prefix: self.relay_redis_prefix.clone(),
                service: service.to_owned(),
            },
        }
    }
}

// where the relays of a service note which one sends each stream, and until when
#[derive(Debug, Clone)]
pub(crate) enum Relays {
    Database,
    Redis {
        connection: String,
        prefix: String,
        service: String,
    },
}

impl Relays {
    // the rule of the stream transport's keys: the prefix, the stream, the service, then what it holds
    pub(crate) fn key(prefix: &str, service: &str, stream: &str) -> String {
        format!("{prefix}:{stream}:{service}:relay")
    }
}
