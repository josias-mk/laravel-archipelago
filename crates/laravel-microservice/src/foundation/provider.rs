use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::Microservice;
use crate::rpc::RpcInterceptors;
use crate::rpc::calls::Calls;
use crate::rpc::drivers::rpc_drivers;
use crate::stream::StreamInterceptors;
use crate::stream::drivers::{has_consumer, has_publisher, has_transport};
use crate::stream::streams::Streams;

pub struct MicroserviceServiceProvider;

impl ServiceProvider for MicroserviceServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));
        app.instance(RpcInterceptors::default());
        app.instance(StreamInterceptors::default());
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
        for (name, stream) in microservice.declared_streams() {
            if !has_transport(config, &stream.driver) {
                return Err(laravel::Error::msg(format!(
                    "the `{name}` stream is declared with `{}`, which isn't a registered stream transport",
                    stream.driver
                )));
            }
        }
        if !has_publisher(config, &microservice.publisher_driver) {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_PUBLISHER_DRIVER is `{}`, which isn't a registered stream publisher",
                microservice.publisher_driver
            )));
        }
        if !has_consumer(config, &microservice.consumer_driver) {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_CONSUMER_DRIVER is `{}`, which isn't a registered stream consumer",
                microservice.consumer_driver
            )));
        }

        Ok(())
    }
}
