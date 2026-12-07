use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("datasets", |table| {
            table.id();
            // une ligne par heure, avec toutes les mesures de cette heure
            table.timestamp("bucket").unique();
            table.big_integer("signups_count").default(0);
            table.big_integer("mails_sent_count").default(0);
            table.big_integer("users_total").default(0);
        })
        .await
}
