use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel_microservice::Microservice;

use crate::NAME;
use crate::config::{OutboxPublisher, RelayDriver, Relays};
use crate::outbox::Outbox;

pub struct OutboxPublisherServiceProvider;

impl ServiceProvider for OutboxPublisherServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));

        // migrate creates only the tables this service's choices need
        if app.config().section::<Microservice>().publisher_driver == NAME {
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
        let microservice = config.section::<Microservice>();
        if microservice.publisher_driver != NAME {
            return Ok(());
        }
        if let Relays::Redis { connection, .. } = config.section::<OutboxPublisher>().relays(&microservice.name)
            && !config.redis.connections.contains_key(&connection)
        {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_DRIVER is `redis`, but \
                 EVENT_STREAM_PUBLISHER_OUTBOX_RELAY_REDIS_CONNECTION names `{connection}`, which isn't a Redis \
                 connection of this service"
            )));
        }

        Ok(())
    }
}

// a service has `outbox` once it registered this provider, which sets the OutboxPublisher section
laravel_microservice::stream_publisher! {
    name: NAME,
    enabled: |config: &Config| config.get::<OutboxPublisher>().is_some(),
    make: |app: Container| async move {
        Ok(Outbox::new(
            &app.config().section::<Microservice>().name,
            app.config().section::<OutboxPublisher>(),
        ))
    },
}
