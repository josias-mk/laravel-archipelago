use laravel::model::model;
use laravel::time::Timestamp;

#[model]
pub struct Signup {
    pub id: i64,
    pub user_id: i64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
