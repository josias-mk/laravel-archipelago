use common::iam::rpc::Grants;
use laravel::db::{self, col};
use laravel_archipelago::rpc::answers;

#[answers]
pub async fn grants(message: Grants) -> laravel::Result<Option<Vec<String>>> {
    let mut names: Vec<String> = db::table("permissions as p")
        .join("permission_role as pr", col("pr.permission_id").eq(col("p.id")))
        .join("role_user as ru", col("ru.role_id").eq(col("pr.role_id")))
        .filter(col("ru.user_id").eq(message.user_id))
        .pluck::<String>("p.name")
        .await?;

    // deux rôles peuvent donner la même permission
    names.sort();
    names.dedup();

    Ok(Some(names))
}
