use laravel::config::Section;

// what only the Redis transport has; how it reads comes from the core, through the `Consumer`
#[derive(Debug, Clone, Section)]
pub struct RedisStream {
    #[env("EVENT_STREAM_TRANSPORT_REDIS_CONNECTION", default = "shared")]
    pub connection: String,
    #[env("EVENT_STREAM_TRANSPORT_REDIS_KEY", default = "microservice:events")]
    pub key: String,
}

impl RedisStream {
    // `default` is the documented key; a stream added later reads and writes `microservice:{name}`
    pub fn key(&self, stream: &str) -> String {
        if stream == "default" {
            self.key.clone()
        } else {
            format!("microservice:{stream}")
        }
    }
}
