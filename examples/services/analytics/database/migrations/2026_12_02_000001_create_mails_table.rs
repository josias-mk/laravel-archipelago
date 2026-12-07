use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("mails", |table| {
            table.id();
            table.big_integer("notification_id").unique();
            table.big_integer("user_id").index();
            table.string("kind");
            table.timestamps();
        })
        .await
}
