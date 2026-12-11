use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("iam_users", |table| {
            table.big_integer("id").primary();
            table.string("name");
            table.string("email");
            table.string("locale");
            table.timestamp("email_verified_at").nullable();
            table.timestamp("created_at");
            table.timestamp("updated_at");
        })
        .await
}
