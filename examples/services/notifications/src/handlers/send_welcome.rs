use common::iam::events::UserRegistered;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::model::create;
use laravel::{db, mail};
use laravel_archipelago::stream::{Event, stream_handler};

use crate::mail::Welcome;
use crate::models::Notification;

// The table allows another row for Ada; handle_once filters repeated deliveries.
#[stream_handler(handle_once)]
pub async fn send_welcome(event: UserRegistered) -> laravel::Result<()> {
    let user = UserShadow::find_or_fail(event.user_id).await?;

    // The row, queued mail and event commit together.
    db::transaction(async |_tx| {
        let notification = create!(Notification {
            user_id: user.id,
            kind: "welcome",
        })
        .await?;

        // The queued mail is released only after the transaction commits.
        mail::to(&user.email)
            .queue(Welcome { name: user.name.clone(), locale: user.locale.clone() })
            .await?;

        MailSent {
            notification_id: notification.id,
            user_id: user.id,
            kind: notification.kind,
        }
        .emit()
        .await?;

        Ok(())
    })
    .await
}
