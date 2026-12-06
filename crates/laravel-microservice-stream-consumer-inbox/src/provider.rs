use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel_microservice::Microservice;

use crate::NAME;
use crate::inbox::Inbox;

pub struct InboxConsumerServiceProvider;

// marks that the service registered this library, as a section of its own would
#[derive(Debug, Clone, Default)]
pub(crate) struct InboxRegistered;

impl ServiceProvider for InboxConsumerServiceProvider {
    fn config(&self, config: &mut Config, _env: &Env) {
        config.set(InboxRegistered);
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));

        // migrate creates the inbox only for a service that receives with it
        if app.config().section::<Microservice>().consumer_driver == NAME {
            app.migrations()
                .add(laravel::db::migrations!("database/consumptions"));
        }
    }
}

// a service has `inbox` once it registered this provider
laravel_microservice::stream_consumer! {
    name: NAME,
    enabled: |config: &Config| config.get::<InboxRegistered>().is_some(),
    make: |_app: Container| async move { Ok(Inbox) },
}
