use laravel::config::{Config, Env};
use laravel::container::Container;
use laravel::foundation::ServiceProvider;

use crate::config::RedisStream;
use crate::transport::RedisStreamTransport;

pub struct RedisStreamServiceProvider;

impl ServiceProvider for RedisStreamServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }
}

// a service has `redis` once it registered this provider, which sets the RedisStream section
laravel_microservice::stream_transport! {
    name: "redis",
    enabled: |config: &Config| config.get::<RedisStream>().is_some(),
    make: |app: Container| async move { Ok(RedisStreamTransport::new(app.config().section::<RedisStream>().clone())) },
}
