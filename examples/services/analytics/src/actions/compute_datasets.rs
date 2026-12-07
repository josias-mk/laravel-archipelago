use std::collections::BTreeMap;

use laravel::db;
use laravel::model::create;
use laravel::time::Timestamp;

use crate::models::{Dataset, Mail, Signup};

const HOUR: i64 = 3600;
const DAY: i64 = 24 * HOUR;

// hier et aujourd'hui sont refaits depuis les journaux : un jour calculé deux fois finit pareil.
// users_total compte les inscriptions jusqu'à la fin de l'heure
pub async fn compute_datasets() -> laravel::Result<usize> {
    let since = (laravel::now().timestamp().as_second().div_euclid(DAY) - 1) * DAY;
    let since_at = Timestamp::from_second(since)?;

    let mut hours: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for signup in Signup::query().filter(Signup::created_at.ge(since_at)).get().await? {
        hours.entry(signup.created_at.as_second().div_euclid(HOUR)).or_default().0 += 1;
    }
    for mail in Mail::query().filter(Mail::created_at.ge(since_at)).get().await? {
        hours.entry(mail.created_at.as_second().div_euclid(HOUR)).or_default().1 += 1;
    }
    let mut total = i64::try_from(Signup::query().filter(Signup::created_at.lt(since_at)).count().await?)?;

    db::transaction(async |_tx| {
        Dataset::query().filter(Dataset::bucket.ge(since_at)).delete().await?;

        for (hour, (signups, mails)) in &hours {
            total += signups;
            create!(Dataset {
                bucket: Timestamp::from_second(hour * HOUR)?,
                signups_count: *signups,
                mails_sent_count: *mails,
                users_total: total,
            })
            .await?;
        }

        Ok(())
    })
    .await?;

    Ok(hours.len())
}
