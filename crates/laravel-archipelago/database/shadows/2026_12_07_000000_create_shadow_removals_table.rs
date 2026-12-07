use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        // a row the source deleted, or the copy refused: an older announcement of it is ignored
        .create("shadow_removals", |table| {
            table.id();
            table.string("source");
            table.big_integer("source_key");
            table.big_integer("removed_version").nullable();
            table.timestamp("removed_at");

            table.unique(["source", "source_key"]);
        })
        .await
}
