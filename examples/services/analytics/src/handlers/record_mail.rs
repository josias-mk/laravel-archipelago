use common::notifications::events::MailSent;
use laravel::model::create;
use laravel_archipelago::stream::stream_handler;

use crate::models::Mail;

// une seconde livraison du même mail trouve sa ligne et n'en écrit pas d'autre
#[stream_handler]
pub async fn record_mail(event: MailSent) -> laravel::Result<()> {
    Mail::first_or_create(
        Mail::notification_id.eq(event.notification_id),
        create!(Mail { notification_id: event.notification_id, user_id: event.user_id, kind: event.kind }),
    )
    .await?;

    Ok(())
}
