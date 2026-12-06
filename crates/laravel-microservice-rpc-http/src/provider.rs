use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel_microservice::{Microservice, RegistrarExt};

use crate::config::RpcHttp;
use crate::receive::receive;
use crate::transport::HttpTransport;

pub struct RpcHttpServiceProvider;

impl ServiceProvider for RpcHttpServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.rpc().extend("http", |app| {
            let config = app.config().section::<RpcHttp>().clone();
            let transport = HttpTransport::new(config, app.config().section::<Microservice>());

            async move { Ok(transport) }
        });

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
