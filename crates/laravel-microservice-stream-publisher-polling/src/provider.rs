use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel_microservice::{Microservice, RegistrarExt};

use crate::config::{PollingPublisher, Relays};
use crate::polling::Polling;

pub struct PollingPublisherServiceProvider;

impl ServiceProvider for PollingPublisherServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));
        app.stream().publisher("polling", |app: Container| {
            let polling = Polling::new(
                &app.config().section::<Microservice>().name,
                app.config().section::<PollingPublisher>(),
            );

            async move { polling }
        });

        // migrate creates only the tables this service's choices need
        let microservice = app.config().section::<Microservice>();
        if microservice.publisher_driver == "polling" {
            let config = app.config().section::<PollingPublisher>();
            let relays_in_database = matches!(config.relays(&microservice.name), Ok(Relays::Database));
            app.migrations()
                .add(laravel::db::migrations!("database/publications"));
            if relays_in_database {
                app.migrations().add(laravel::db::migrations!("database/relays"));
            }
        }
    }

    // its settings are read only when the service sends with it
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let microservice = app.config().section::<Microservice>();
        if microservice.publisher_driver != "polling" {
            return Ok(());
        }
        let config = app.config().section::<PollingPublisher>();
        config.backoff_times()?;
        // the relays share their holds there: a missing connection would only show at the first send
        if let Relays::Redis { connection, .. } = config.relays(&microservice.name)?
            && !app.config().redis.connections.contains_key(&connection)
        {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_PUBLISHER_POLLING_RELAY_DRIVER is `redis`, but \
                 EVENT_STREAM_PUBLISHER_POLLING_RELAY_REDIS_CONNECTION names `{connection}`, which isn't a Redis \
                 connection of this service"
            )));
        }

        Ok(())
    }
}
