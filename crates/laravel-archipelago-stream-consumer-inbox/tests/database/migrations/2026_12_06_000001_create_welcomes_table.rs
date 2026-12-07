use laravel::db::AnyTransaction;

// notifications welcomes each invited user, in a table of its own
pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("welcomes", |table| {
            table.id();
            table.integer("user_id");
        })
        .await
}
