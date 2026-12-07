use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("access_tokens", |table| {
            table.id();
            table.big_integer("user_id").index();
            table.string("token_hash").unique();
            table.timestamp("expires_at");
            table.timestamps();
        })
        .await
}
