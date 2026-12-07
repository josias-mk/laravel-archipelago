use laravel::model::model;
use laravel::time::Timestamp;

// les chiffres d'une heure, calculés depuis les journaux par analytics:compute
#[model]
pub struct Dataset {
    pub id: i64,
    pub bucket: Timestamp,
    pub signups_count: i64,
    pub mails_sent_count: i64,
    pub users_total: i64,
}
