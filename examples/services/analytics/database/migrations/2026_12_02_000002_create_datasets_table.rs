use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("datasets", |table| {
            table.id();
            // One row per hour, containing that hour's measures.
            table.timestamp("bucket").unique();
            table.big_integer("signups_count").default(0);
            table.big_integer("users_total").default(0);
        })
        .await
}
