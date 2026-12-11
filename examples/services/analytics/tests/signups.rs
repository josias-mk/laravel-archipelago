use app::models::Dataset;
use common::iam::shadows::UserShadow;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use laravel_archipelago::testing::shadows;
use serde_json::json;

#[laravel::test]
async fn signups_use_iams_creation_time_even_when_the_copy_arrives_later(app: Application) -> laravel::Result<()> {
    app.travel_to("2026-12-10T12:00:00Z".parse::<Timestamp>()?);
    let ada: UserShadow = serde_json::from_value(json!({
        "id": 42,
        "name": "Ada",
        "email": "ada@example.com",
        "locale": "fr",
        "created_at": "2026-12-10T10:15:00Z",
        "updated_at": "2026-12-10T11:00:00Z",
    }))?;
    shadows::announce(ada.clone()).await?;
    shadows::announce(ada).await?;

    app.command("analytics:compute").await.assert_successful();
    let first = Dataset::query().get().await?;
    let first_id = first[0].id;
    let bob: UserShadow = serde_json::from_value(json!({
        "id": 7,
        "name": "Bob",
        "email": "bob@example.com",
        "locale": "en",
        "created_at": "2026-12-10T10:30:00Z",
        "updated_at": "2026-12-10T12:00:00Z",
    }))?;
    shadows::announce(bob).await?;
    app.command("analytics:compute").await.assert_successful();
    app.command("analytics:compute").await.assert_successful();

    let datasets = Dataset::query().get().await?;
    assert_eq!(datasets.len(), 1);
    assert_eq!(datasets[0].id, first_id);
    assert_eq!(datasets[0].bucket, "2026-12-10T10:00:00Z".parse::<Timestamp>()?);
    assert_eq!(datasets[0].signups_count, 2);
    assert_eq!(datasets[0].users_total, 2);

    Ok(())
}

async fn announce_users(ada_created_at: &str, bob_created_at: &str) -> laravel::Result<()> {
    for (id, name, email, created_at) in [
        (42, "Ada", "ada@example.com", ada_created_at),
        (7, "Bob", "bob@example.com", bob_created_at),
    ] {
        let user: UserShadow = serde_json::from_value(json!({
            "id": id,
            "name": name,
            "email": email,
            "locale": "en",
            "created_at": created_at,
            "updated_at": laravel::now().timestamp(),
        }))?;
        shadows::announce(user).await?;
    }
    Ok(())
}

#[laravel::test]
async fn computation_includes_yesterdays_midnight_and_excludes_tomorrows(app: Application) -> laravel::Result<()> {
    app.travel_to("2026-12-01T12:00:00Z".parse::<Timestamp>()?);
    announce_users("2026-11-30T00:00:00Z", "2026-12-02T00:00:00Z").await?;

    app.command("analytics:compute").await.assert_successful();

    let datasets = Dataset::query().get().await?;
    assert_eq!(datasets.len(), 1);
    assert_eq!(datasets[0].bucket, "2026-11-30T00:00:00Z".parse::<Timestamp>()?);
    assert_eq!(datasets[0].signups_count, 1);
    assert_eq!(datasets[0].users_total, 1);
    Ok(())
}

#[laravel::test]
async fn earlier_users_contribute_to_the_total_without_becoming_new_signups(app: Application) -> laravel::Result<()> {
    app.travel_to("2026-12-10T12:00:00Z".parse::<Timestamp>()?);
    announce_users("2026-12-08T23:59:59Z", "2026-12-10T10:15:00Z").await?;

    app.command("analytics:compute").await.assert_successful();

    let datasets = Dataset::query().get().await?;
    assert_eq!(datasets.len(), 1);
    assert_eq!(datasets[0].bucket, "2026-12-10T10:00:00Z".parse::<Timestamp>()?);
    assert_eq!(datasets[0].signups_count, 1);
    assert_eq!(datasets[0].users_total, 2);
    Ok(())
}

#[laravel::test]
async fn hourly_totals_follow_creation_times_in_utc(app: Application) -> laravel::Result<()> {
    app.travel_to("2026-12-10T12:00:00Z".parse::<Timestamp>()?);
    announce_users("2026-12-10T12:15:00+02:00", "2026-12-10T11:30:00Z").await?;

    app.command("analytics:compute").await.assert_successful();

    let datasets = Dataset::query().order_by("bucket").get().await?;
    assert_eq!(datasets.len(), 2);
    assert_eq!(datasets[0].bucket, "2026-12-10T10:00:00Z".parse::<Timestamp>()?);
    assert_eq!(datasets[1].bucket, "2026-12-10T11:00:00Z".parse::<Timestamp>()?);
    assert_eq!((datasets[0].signups_count, datasets[0].users_total), (1, 1));
    assert_eq!((datasets[1].signups_count, datasets[1].users_total), (1, 2));
    Ok(())
}
