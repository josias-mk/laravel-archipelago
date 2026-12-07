use common::iam::events::UserRegistered;
use common::iam::shadows::UserShadow;
use common::notifications::events::MailSent;
use laravel::model::create;
use laravel::{db, mail};
use laravel_archipelago::stream::{Event, stream_handler};

use crate::mail::Welcome;
use crate::models::Notification;

// sa table accepte une seconde ligne pour Ada : une seconde livraison est écartée
#[stream_handler(handle_once)]
pub async fn send_welcome(event: UserRegistered) -> laravel::Result<()> {
    let user = UserShadow::find_or_fail(event.user_id).await?;

    // la ligne, le mail en file et l'annonce partent ensemble, ou rien ne part
    db::transaction(async |_tx| {
        let notification = create!(Notification {
            user_id: user.id,
            kind: "welcome",
        })
        .await?;

        // en file : le mail n'est envoyé que si la transaction est validée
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
