use common::iam::shadows::UserShadow;
use laravel::prelude::*;
use serde::Serialize;

use crate::models::Dataset;
use crate::policies::signup::SignupPolicy;

#[derive(Serialize)]
pub struct Hour {
    pub hour: String,
    pub signups: i64,
    pub users_total: i64,
}

#[derive(Serialize)]
pub struct Metrics {
    pub hours: Vec<Hour>,
}

// The controller reads results prepared by analytics:compute.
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
            users_total: dataset.users_total,
        })
        .collect();

    Ok(Json(Metrics { hours }))
}
