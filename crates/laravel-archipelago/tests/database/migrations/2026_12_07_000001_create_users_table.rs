use laravel::db::AnyTransaction;

// iam's own table, which the copy `iam_users` follows
pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("users", |table| {
            table.big_integer("id").primary();
            table.string("name");
            table.string("email");
            table.string("locale").length(2);
            table.timestamp("email_verified_at").nullable();
            table.string("secret");
            table.timestamps();
        })
        .await
}
