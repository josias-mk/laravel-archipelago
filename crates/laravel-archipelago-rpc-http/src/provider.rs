use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel_archipelago::Archipelago;

use crate::config::RpcHttp;
use crate::receive::receive;
use crate::transport::HttpTransport;

pub struct RpcHttpServiceProvider;

impl ServiceProvider for RpcHttpServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        let service = &app.config().section::<Archipelago>().name;
        let path = app
            .config()
            .section::<RpcHttp>()
            .path(service, "{version}", "{message}");
        app.routing().routes(move |route| {
            route.post(&path, receive);
        });
    }

    // a signature stays accepted RPC_HTTP_SIGNATURE_TTL before and after its time: RejectReplays must remember a
    // call's ID at least that long, or a copied call goes through again
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config();
        let accepted = std::time::Duration::from(config.section::<RpcHttp>().signature_ttl) * 2;
        let remembered = std::time::Duration::from(config.section::<Archipelago>().rpc_reject_replays_time);
        if remembered < accepted {
            return Err(laravel::Error::msg(format!(
                "RPC_REJECT_REPLAYS_TIME is {} s, shorter than the {} s a signature stays accepted (twice \
                 RPC_HTTP_SIGNATURE_TTL): a copied call would go through again",
                remembered.as_secs(),
                accepted.as_secs()
            )));
        }

        Ok(())
    }
}

// a service has `http` once it registered this provider, which sets the RpcHttp section
laravel_archipelago::rpc_transport! {
    name: "http",
    enabled: |config: &Config| config.get::<RpcHttp>().is_some(),
    make: |app: Container| async move {
        Ok(HttpTransport::new(
            app.config().section::<RpcHttp>().clone(),
            app.config().section::<Archipelago>(),
        ))
    },
}
