use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::Microservice;
use crate::rpc::RpcInterceptors;
use crate::rpc::calls::Calls;
use crate::rpc::drivers::rpc_drivers;

pub struct MicroserviceServiceProvider;

impl ServiceProvider for MicroserviceServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.instance(RpcInterceptors::default());
        app.singleton(async |app| Ok(Calls::new(app)));
    }

    // a service that calls others refuses to start without its driver, as Laravel Rust does for a cache store...
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let microservice = app.config().section::<Microservice>();
        if microservice.calls_others() && !rpc_drivers().has(&microservice.rpc_driver) {
            return Err(laravel::Error::msg(format!(
                "RPC_DRIVER is `{}`, which isn't a registered rpc driver",
                microservice.rpc_driver
            )));
        }

        Ok(())
    }
}
