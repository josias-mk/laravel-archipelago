use std::time::Duration;

use laravel::config::Section;
use laravel::time::ExactDuration;

// what only the polling publisher reads
#[derive(Debug, Clone, Section)]
pub struct PollingPublisher {
    // the wait when the outbox is empty, as `queue:work --sleep`
    #[env("EVENT_STREAM_PUBLISHER_POLLING_SLEEP_TIME", seconds, default = 3)]
    pub sleep_time: ExactDuration,
    // seconds between two sends of a stream that keep failing; the last one repeats
    #[env("EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES", default = "2,4,8,16,32,60")]
    pub backoff_times: String,
    // past it, a batch counts as failed
    #[env("EVENT_STREAM_PUBLISHER_POLLING_TIMEOUT", seconds, default = 30)]
    pub timeout: ExactDuration,
    // where the relays of the service note which one sends each stream: `database` or `redis`
    #[env("EVENT_STREAM_PUBLISHER_POLLING_LEASE_DRIVER", default = "database")]
    pub lease_driver: String,
    #[env("EVENT_STREAM_PUBLISHER_POLLING_LEASE_REDIS_CONNECTION", default = "shared")]
    pub lease_redis_connection: String,
}

impl PollingPublisher {
    pub(crate) fn backoff_times(&self) -> laravel::Result<Vec<Duration>> {
        laravel_microservice::__private::backoff_times("EVENT_STREAM_PUBLISHER_POLLING_BACKOFF_TIMES", &self.backoff_times)
    }

    // read once: an unknown value stops the service at its start
    pub(crate) fn relays(&self, service: &str) -> laravel::Result<Relays> {
        match self.lease_driver.as_str() {
            "database" => Ok(Relays::Database),
            "redis" => Ok(Relays::Redis {
                connection: self.lease_redis_connection.clone(),
                prefix: format!("microservice:publication-relay:{service}"),
            }),
            other => Err(laravel::Error::msg(format!(
                "EVENT_STREAM_PUBLISHER_POLLING_LEASE_DRIVER is `{other}`; it takes `database` or `redis`"
            ))),
        }
    }
}

// where the relays of a service note which one sends each stream, and until when
#[derive(Debug, Clone)]
pub(crate) enum Relays {
    // the event_stream_publication_relays table, one row per stream
    Database,
    // one key per service and stream on that connection, such as microservice:publication-relay:iam:default
    Redis { connection: String, prefix: String },
}
