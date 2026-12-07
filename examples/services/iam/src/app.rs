use common::foundation::FoundationServiceProvider;
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_archipelago::rpc::RejectReplays;
use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};
use laravel_archipelago_rpc_http::RpcHttpServiceProvider;
use laravel_archipelago_stream_publisher_outbox::OutboxPublisherServiceProvider;
use laravel_archipelago_stream_transport_redis::RedisStreamServiceProvider;

use crate::routes;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(laravel::db::migrations!("database/migrations"))
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
            providers.add(RpcHttpServiceProvider);
            providers.add(RedisStreamServiceProvider);
            providers.add(OutboxPublisherServiceProvider);
            providers.add(FoundationServiceProvider);
        })
        .with_interceptors(|interceptors| {
            interceptors.rpc(|rpc| {
                rpc.append(RejectReplays);
            });
        })
        .with_routing(|routing, _| {
            routing.api(routes::api::routes).health("/up");
        })
}
