use laravel::config::redis::{ConnectionConfig, Redis};
use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel_archipelago::Archipelago;

use crate::NAME;
use crate::config::{OutboxPublisher, RelayDriver};
use crate::outbox::Outbox;

pub struct OutboxPublisherServiceProvider;

impl ServiceProvider for OutboxPublisherServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
        let outbox = config.section::<OutboxPublisher>();
        if let (RelayDriver::Redis, Some(url)) = (outbox.relay_driver, outbox.relay_redis_url.clone()) {
            config
                .section_mut::<Redis>()
                .add_connection(OutboxPublisher::RELAY_CONNECTION, ConnectionConfig::new(url));
        }
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));

        // migrate creates only the tables this service's choices need
        if app.config().section::<Archipelago>().publisher_driver == NAME {
            let relays_in_database = app.config().section::<OutboxPublisher>().relay_driver == RelayDriver::Database;
            app.migrations()
                .add(laravel::db::migrations!("database/publications"));
            if relays_in_database {
                app.migrations().add(laravel::db::migrations!("database/relays"));
            }
        }
    }

    // the relays share their holds there: a missing connection would only show at the first send
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config();
        let archipelago = config.section::<Archipelago>();
        if archipelago.publisher_driver != NAME {
            return Ok(());
        }
        let outbox = config.section::<OutboxPublisher>();
        if outbox.relay_driver == RelayDriver::Redis && outbox.relay_redis_url.is_none() {
            return Err(laravel::Error::msg(
                "EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER is `redis`, but \
                 EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_URL isn't set",
            ));
        }

        Ok(())
    }
}

// a service has `outbox` once it registered this provider, which sets the OutboxPublisher section
laravel_archipelago::stream_publisher! {
    name: NAME,
    enabled: |config: &Config| config.get::<OutboxPublisher>().is_some(),
    make: |app: Container| async move {
        Ok(Outbox::new(
            &app.config().section::<Archipelago>().name,
            app.config().section::<OutboxPublisher>(),
        ))
    },
}
