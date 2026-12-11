use laravel::model::model;
use laravel::time::Timestamp;

// Registration statistics are computed from the user copy.
#[model]
pub struct Dataset {
    pub id: i64,
    pub bucket: Timestamp,
    pub signups_count: i64,
    pub users_total: i64,
}
