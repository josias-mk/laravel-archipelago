mod commands;
mod config;
mod polling;
mod provider;

pub use config::PollingPublisher;
pub use provider::PollingPublisherServiceProvider;

// the outbox, alone in a migration of the service, as `laravel::cache::tables!();`
#[macro_export]
macro_rules! publications_table {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::AnyTransaction<'_>) -> ::laravel::Result<()> {
            tx.schema()
                // `id` gives the order of sending, `event_id` the event's own identity
                .create("event_stream_publications", |table| {
                    table.id();
                    table.string("event_id").length(36).unique();
                    table.string("event_name");
                    table.string("stream_name");
                    table.long_text("envelope");
                    table.timestamp("emitted_at");
                    table.timestamp("published_at").nullable();
                    // where the server put the event, such as Redis' entry ID 1733130000000-0
                    table.string("stream_position").nullable();
                    table.integer("failure_count").default(0);
                    table.long_text("last_error").nullable();

                    table.index(["published_at", "stream_name"]);
                })
                .await
        }
    };
}

// which stream:publish sends each stream, and until when; only with EVENT_STREAM_PUBLISHER_POLLING_LEASE_DRIVER=database
#[macro_export]
macro_rules! relays_table {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::AnyTransaction<'_>) -> ::laravel::Result<()> {
            tx.schema()
                .create("event_stream_publication_relays", |table| {
                    table.string("stream_name").primary();
                    table.string("relay_id").nullable();
                    table.timestamp("expires_at").nullable();
                })
                .await
        }
    };
}
