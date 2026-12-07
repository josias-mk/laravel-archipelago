use laravel::model::model;
use laravel::time::Timestamp;

#[model(table = "mails")]
pub struct Mail {
    pub id: i64,
    pub notification_id: i64,
    pub user_id: i64,
    pub kind: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
