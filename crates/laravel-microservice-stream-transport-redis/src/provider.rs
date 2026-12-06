use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel_microservice::RegistrarExt;

use crate::config::RedisStream;
use crate::transport::RedisStreamTransport;

pub struct RedisStreamServiceProvider;

impl ServiceProvider for RedisStreamServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.stream().extend("redis", |app| {
            let config = app.config().section::<RedisStream>().clone();

            async move { Ok(RedisStreamTransport::new(config)) }
        });
    }
}
