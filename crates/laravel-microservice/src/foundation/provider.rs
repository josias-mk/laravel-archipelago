use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::Microservice;
use crate::rpc::RpcInterceptors;
use crate::rpc::calls::Calls;
use crate::rpc::drivers::rpc_drivers;
use crate::stream::OnHandleFailure;
use crate::stream::drivers::{has_publisher, has_transport};
use crate::stream::failures::Failures;
use crate::stream::streams::Streams;

pub struct MicroserviceServiceProvider;

impl ServiceProvider for MicroserviceServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));
        app.instance(RpcInterceptors::default());
        app.singleton(async |app| Ok(Calls::new(app)));
        app.singleton(async |app| Ok(Streams::new(app)));
    }

    // a driver chosen but not registered stops the service at its start, as Laravel Rust does for a cache store
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config();
        let microservice = config.section::<Microservice>();
        let rpc = rpc_drivers(config);
        if !rpc.is_empty() && !rpc.contains(&microservice.rpc_driver.as_str()) {
            return Err(laravel::Error::msg(format!(
                "RPC_DRIVER is `{}`, which isn't a registered rpc driver: {}",
                microservice.rpc_driver,
                rpc.join(", ")
            )));
        }
        if !has_transport(config, &microservice.transport_driver) {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_TRANSPORT_DRIVER is `{}`, which isn't a registered stream transport",
                microservice.transport_driver
            )));
        }
        if !has_publisher(config, &microservice.publisher_driver) {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_PUBLISHER_DRIVER is `{}`, which isn't a registered stream publisher",
                microservice.publisher_driver
            )));
        }
        Failures::new(microservice)?;
        // `defer` notes its failures there: a missing connection would only show at the first failure
        if microservice.consumer_on_failure == OnHandleFailure::Defer
            && microservice.failed_driver == "redis"
            && !config.redis.connections.contains_key(&microservice.failed_connection)
        {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_CONSUMER_ON_FAILURE is `defer`, but EVENT_STREAM_FAILED_CONNECTION names `{}`, \
                 which isn't a Redis connection of this service",
                microservice.failed_connection
            )));
        }

        Ok(())
    }
}
