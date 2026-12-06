use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        // one row per event and handler: a second arrival of the same event is refused
        .create("event_stream_consumptions", |table| {
            table.id();
            table.string("event_id").length(36);
            table.string("handler_name");
            table.string("event_name");
            table.string("stream_name");
            // emptied once handled
            table.long_text("envelope").nullable();
            // pending, handled, failed or skipped
            table.string("status").length(16);
            table.integer("failure_count").default(0);
            table.long_text("last_error").nullable();
            table.timestamp("received_at");
            // the process that handles the row took or renewed it then; another may take it once it's older
            // than EVENT_STREAM_CONSUMER_TAKEOVER_TIME
            table.timestamp("reserved_at").nullable();
            table.timestamp("started_at").nullable();
            table.timestamp("handled_at").nullable();
            table.timestamp("first_failed_at").nullable();
            table.timestamp("last_failed_at").nullable();

            table.unique(["event_id", "handler_name"]);
            table.index(["status", "id"]);
            table.index(["status", "handled_at"]);
        })
        .await
}
