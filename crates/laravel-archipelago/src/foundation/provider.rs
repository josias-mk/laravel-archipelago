use laravel::config::redis::{ConnectionConfig, Redis};
use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::{AnswerStore, Archipelago};
use crate::rpc::RpcInterceptors;
use crate::rpc::calls::Calls;
use crate::rpc::drivers::rpc_drivers;
use crate::stream::StreamInterceptors;
use crate::stream::drivers::{has_consumer, has_publisher, has_transport};
use crate::stream::streams::Streams;

pub struct ArchipelagoServiceProvider;

impl ServiceProvider for ArchipelagoServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
        let archipelago = config.section::<Archipelago>();
        if let (AnswerStore::Redis, Some(url)) = (archipelago.rpc_cache_driver, archipelago.rpc_cache_url.clone()) {
            config
                .section_mut::<Redis>()
                .add_connection(Archipelago::ANSWERS_CONNECTION, ConnectionConfig::new(url));
        }
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));
        app.instance(RpcInterceptors::default());
        app.instance(StreamInterceptors::default());
        app.singleton(async |app| Ok(Calls::new(app)));
        app.singleton(async |app| Ok(Streams::new(app)));

        // migrate creates the copies the service keeps, and where their removals are remembered
        #[cfg(feature = "database")]
        {
            let kept = app.config().section::<Archipelago>().kept().to_vec();
            if !kept.is_empty() {
                app.migrations().add(laravel::db::migrations!("database/shadows"));
            }
            let mut added = Vec::new();
            for kept in kept {
                if !added.contains(&(kept.service, kept.source)) {
                    added.push((kept.service, kept.source));
                    app.migrations().add((kept.migrations)());
                }
            }
        }
    }

    // a driver chosen but not registered stops the service at its start, as Laravel Rust does for a cache store
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config();
        let archipelago = config.section::<Archipelago>();
        let rpc = rpc_drivers(config);
        if !rpc.is_empty() && !rpc.contains(&archipelago.rpc_driver.as_str()) {
            return Err(laravel::Error::msg(format!(
                "RPC_DRIVER is `{}`, which isn't a registered rpc driver: {}",
                archipelago.rpc_driver,
                rpc.join(", ")
            )));
        }
        if !has_transport(config, &archipelago.transport_driver) {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_TRANSPORT_DRIVER is `{}`, which isn't a registered stream transport",
                archipelago.transport_driver
            )));
        }
        for (name, stream) in archipelago.declared_streams() {
            if !has_transport(config, &stream.driver) {
                return Err(laravel::Error::msg(format!(
                    "the `{name}` stream is declared with `{}`, which isn't a registered stream transport",
                    stream.driver
                )));
            }
        }
        if !has_publisher(config, &archipelago.publisher_driver) {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_PUBLISHER_DRIVER is `{}`, which isn't a registered stream publisher",
                archipelago.publisher_driver
            )));
        }
        // an owner whose model lacks a column of its copy would announce it empty
        #[cfg(feature = "database")]
        for source in crate::shadow::sources(archipelago) {
            let missing = (source.missing)();
            if !missing.is_empty() {
                return Err(laravel::Error::msg(format!(
                    "the copy of `{}` takes columns its model doesn't have: {}",
                    source.source,
                    missing.join(", ")
                )));
            }
        }
        // a heartbeat as long as the takeover time would let another process take what this one still holds
        let (heartbeat, takeover) = (
            std::time::Duration::from(archipelago.consumer_heartbeat_time),
            std::time::Duration::from(archipelago.consumer_takeover_time),
        );
        if heartbeat.is_zero() || heartbeat >= takeover {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_CONSUMER_HEARTBEAT_TIME is {} s: it must be above 0 and below \
                 EVENT_STREAM_CONSUMER_TAKEOVER_TIME, {} s",
                heartbeat.as_secs(),
                takeover.as_secs()
            )));
        }
        if !has_consumer(config, &archipelago.consumer_driver) {
            return Err(laravel::Error::msg(format!(
                "EVENT_STREAM_CONSUMER_DRIVER is `{}`, which isn't a registered stream consumer",
                archipelago.consumer_driver
            )));
        }

        Ok(())
    }
}
