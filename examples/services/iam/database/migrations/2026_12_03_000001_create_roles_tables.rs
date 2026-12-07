use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("roles", |table| {
            table.id();
            table.string("name").unique();
            table.timestamps();
        })
        .await?;

    tx.schema()
        .create("permissions", |table| {
            table.id();
            table.string("name").unique();
            table.timestamps();
        })
        .await?;

    tx.schema()
        .create("role_user", |table| {
            table.big_integer("role_id").index();
            table.big_integer("user_id").index();
        })
        .await?;

    tx.schema()
        .create("permission_role", |table| {
            table.big_integer("permission_id").index();
            table.big_integer("role_id").index();
        })
        .await
}
