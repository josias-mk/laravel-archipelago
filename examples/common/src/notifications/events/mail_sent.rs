use laravel_archipelago::stream::Event;
use serde::{Deserialize, Serialize};

#[derive(Event, Clone, Serialize, Deserialize)]
#[event(name = "notifications.mail.sent")]
pub struct MailSent {
    pub notification_id: i64,
    pub user_id: i64,
    pub kind: String,
}
