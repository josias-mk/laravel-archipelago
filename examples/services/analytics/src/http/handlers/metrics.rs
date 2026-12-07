use common::iam::shadows::UserShadow;
use laravel::prelude::*;
use serde::Serialize;

use crate::models::Dataset;
use crate::policies::signup::SignupPolicy;

#[derive(Serialize)]
pub struct Hour {
    pub hour: String,
    pub signups: i64,
    pub mails: i64,
    pub users_total: i64,
}

#[derive(Serialize)]
pub struct Metrics {
    pub hours: Vec<Hour>,
}

// ce que analytics:compute a écrit : les journaux ne sont jamais lus ici
pub async fn show(user: Authenticated<UserShadow>) -> laravel::Result<Json<Metrics>> {
    user.authorize(SignupPolicy::view_any, ()).await?;

    let hours = Dataset::query()
        .order_by("bucket")
        .get()
        .await?
        .into_iter()
        .map(|dataset| Hour {
            hour: dataset.bucket.to_string(),
            signups: dataset.signups_count,
            mails: dataset.mails_sent_count,
            users_total: dataset.users_total,
        })
        .collect();

    Ok(Json(Metrics { hours }))
}
