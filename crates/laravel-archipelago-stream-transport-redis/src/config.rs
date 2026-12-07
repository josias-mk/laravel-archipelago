use laravel::config::Section;

// what only the Redis transport has; how it reads comes from the core, through the `Reader`
#[derive(Debug, Clone, Section)]
pub struct RedisStream {
    // the Redis every service sees; a service that reads or sends on this transport must set it
    #[env("EVENT_STREAM_TRANSPORT_REDIS_URL")]
    pub url: Option<String>,
    #[env("EVENT_STREAM_TRANSPORT_REDIS_PREFIX", default = "stream")]
    pub prefix: String,
    // how many entries each read of a slice asks Redis for: `stream:replay`, `stream:export`, `stream:skip`
    #[env("EVENT_STREAM_TRANSPORT_REDIS_READ_SIZE", default = 500)]
    pub read_size: u32,
}

impl RedisStream {
    // the name of the Redis connection that EVENT_STREAM_TRANSPORT_REDIS_URL opens
    pub const CONNECTION: &'static str = "archipelago-stream";

    // the stream itself: `{prefix}:{stream}`
    pub fn key(&self, stream: &str) -> String {
        format!("{}:{stream}", self.prefix)
    }

    // what a service keeps about a stream: `{prefix}:{stream}:{service}:{object}`
    pub fn service_key(&self, stream: &str, service: &str, object: &str) -> String {
        format!("{}:{stream}:{service}:{object}", self.prefix)
    }
}
