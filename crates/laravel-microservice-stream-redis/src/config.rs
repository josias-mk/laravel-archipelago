use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct RedisStream {
    #[env("EVENT_STREAM_CONNECTION", default = "shared")]
    pub connection: String,
    #[env("EVENT_STREAM_KEY", default = "microservice:events")]
    pub key: String,
    #[env("EVENT_STREAM_BLOCK", seconds, default = 5)]
    pub block: ExactDuration,
    #[env("EVENT_STREAM_COUNT", default = 50)]
    pub count: u32,
    #[env("EVENT_STREAM_CLAIM_AFTER", seconds, default = 60)]
    pub claim_after: ExactDuration,
    #[env("EVENT_STREAM_SINGLE_READER_LEASE", seconds, default = 30)]
    pub single_reader_lease: ExactDuration,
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
