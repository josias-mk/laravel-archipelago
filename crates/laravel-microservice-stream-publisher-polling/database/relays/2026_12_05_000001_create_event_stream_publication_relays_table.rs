use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("event_stream_publication_relays", |table| {
            table.string("stream_name").primary();
            table.string("relay_id").nullable();
            table.timestamp("expires_at").nullable();
        })
        .await
}
