use laravel::auth::Authenticatable;
use laravel::hash::PasswordHash;
use laravel::model::model;
use laravel::time::Timestamp;
use laravel_archipelago::shadow::shadow;

#[shadow(service = "iam", source = "users", migrations = "src/iam/database/shadows/users")]
#[model(table = "iam_users")]
pub struct UserShadow {
    pub id: i64,
    pub name: String,
    pub email: String,
    pub locale: String,
    pub email_verified_at: Option<Timestamp>,
    pub created_at: Timestamp,
    // Source timestamp: ignore announcements older than the stored row.
    pub updated_at: Timestamp,
}

// The request user authenticates through iam; this copy has no password or token.
impl Authenticatable for UserShadow {
    type Id = i64;

    fn auth_id(&self) -> i64 {
        self.id
    }

    fn auth_password(&self) -> Option<&PasswordHash> {
        None
    }

    fn remember_token(&self) -> Option<&str> {
        None
    }
}
