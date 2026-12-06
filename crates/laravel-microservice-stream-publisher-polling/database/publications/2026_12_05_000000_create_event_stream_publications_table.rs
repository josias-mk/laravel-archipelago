use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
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
