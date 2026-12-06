use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel_microservice::Microservice;

use crate::config::RpcHttp;
use crate::receive::receive;
use crate::transport::HttpTransport;

pub struct RpcHttpServiceProvider;

impl ServiceProvider for RpcHttpServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        let service = &app.config().section::<Microservice>().name;
        let path = app
            .config()
            .section::<RpcHttp>()
            .path(service, "{version}", "{message}");
        app.routing().routes(move |route| {
            route.post(&path, receive);
        });
    }
}

// a service has `http` once it registered this provider, which sets the RpcHttp section
laravel_microservice::rpc_transport! {
    name: "http",
    enabled: |config: &Config| config.get::<RpcHttp>().is_some(),
    make: |app: Container| async move {
        Ok(HttpTransport::new(
            app.config().section::<RpcHttp>().clone(),
            app.config().section::<Microservice>(),
        ))
    },
}
