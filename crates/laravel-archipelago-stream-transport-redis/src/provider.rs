use laravel::config::redis::{ConnectionConfig, Redis};
use laravel::config::{Config, Env};
use laravel::container::Container;
use laravel::foundation::ServiceProvider;
use laravel_archipelago::Archipelago;

use crate::config::RedisStream;
use crate::transport::RedisStreamTransport;

pub struct RedisStreamServiceProvider;

impl ServiceProvider for RedisStreamServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
        if let Some(url) = config.section::<RedisStream>().url.clone() {
            config
                .section_mut::<Redis>()
                .add_connection(RedisStream::CONNECTION, ConnectionConfig::new(url));
        }
    }

    // a missing address would only show at the first read or send
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config();
        if config.section::<Archipelago>().transport_driver == "redis" && config.section::<RedisStream>().url.is_none() {
            return Err(laravel::Error::msg(
                "EVENT_STREAM_TRANSPORT_DRIVER is `redis`, but EVENT_STREAM_TRANSPORT_REDIS_URL isn't set",
            ));
        }

        Ok(())
    }
}

// a service has `redis` once it registered this provider, which sets the RedisStream section
laravel_archipelago::stream_transport! {
    name: "redis",
    enabled: |config: &Config| config.get::<RedisStream>().is_some(),
    make: |app: Container| async move { Ok(RedisStreamTransport::new(app.config().section::<RedisStream>().clone())) },
}
