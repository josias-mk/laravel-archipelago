use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("signups", |table| {
            table.id();
            table.big_integer("user_id").unique();
            table.timestamps();
        })
        .await
}
