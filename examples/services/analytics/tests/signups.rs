use app::models::{Mail, Signup};
use common::iam::events::UserRegistered;
use common::notifications::events::MailSent;
use laravel::testing::prelude::*;
use laravel_archipelago::testing::streams;

#[laravel::test]
async fn a_registration_is_noted_once(_app: Application) -> laravel::Result<()> {
    let envelope = streams::envelope(&UserRegistered { user_id: 42 })?;

    streams::receive(&envelope).await?;
    streams::receive(&envelope).await?;

    assert_eq!(Signup::query().count().await?, 1);

    Ok(())
}

#[laravel::test]
async fn a_mail_is_noted_once(_app: Application) -> laravel::Result<()> {
    let envelope = streams::envelope(&MailSent { notification_id: 1, user_id: 42, kind: "welcome".to_owned() })?;

    streams::receive(&envelope).await?;
    streams::receive(&envelope).await?;

    assert_eq!(Mail::query().count().await?, 1);

    Ok(())
}
