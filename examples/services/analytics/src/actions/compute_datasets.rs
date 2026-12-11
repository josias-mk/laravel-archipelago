use laravel::db::{self, Driver, sqlx::AssertSqlSafe};
use laravel::time::ToSpan;

pub async fn compute_datasets() -> laravel::Result<usize> {
    let today = laravel::now().in_tz("UTC")?.start_of_day()?;
    let since = today.checked_sub(1.days())?.timestamp();
    let until = today.checked_add(1.days())?.timestamp();
    let connection = db::default_connection()?;
    let (parameters, bucket) = match connection.driver() {
        Driver::Postgres => (
            "SELECT CAST($1 AS timestamptz) AT TIME ZONE 'UTC' AS since, \
             CAST($2 AS timestamptz) AT TIME ZONE 'UTC' AS until",
            "date_trunc('hour', created_at)",
        ),
        Driver::Sqlite => (
            "SELECT ?1 AS since, ?2 AS until",
            "strftime('%Y-%m-%dT%H:00:00.000000000+00:00', created_at)",
        ),
        driver => return Err(laravel::Error::msg(format!("the analytics example does not use {driver}"))),
    };
    // `WHERE true` lets SQLite parse ON CONFLICT after INSERT ... SELECT.
    let sql = format!(
        "WITH parameters AS ({parameters}),
         counts AS (
             SELECT {bucket} AS bucket, count(*) AS signups_count
             FROM iam_users CROSS JOIN parameters
             WHERE created_at >= parameters.since AND created_at < parameters.until
             GROUP BY 1
         ),
         buckets AS (
             SELECT bucket FROM counts
             UNION
             SELECT bucket FROM datasets CROSS JOIN parameters
             WHERE bucket >= parameters.since AND bucket < parameters.until
         ),
         computed AS (
             SELECT buckets.bucket, coalesce(counts.signups_count, 0) AS signups_count,
                 (SELECT count(*) FROM iam_users CROSS JOIN parameters WHERE created_at < parameters.since)
                 + sum(coalesce(counts.signups_count, 0)) OVER (ORDER BY buckets.bucket) AS users_total
             FROM buckets LEFT JOIN counts ON counts.bucket = buckets.bucket
         )
         INSERT INTO datasets (bucket, signups_count, users_total)
         SELECT bucket, signups_count, users_total FROM computed WHERE true
         ON CONFLICT (bucket) DO UPDATE SET
             signups_count = excluded.signups_count,
             users_total = excluded.users_total"
    );
    let written = connection
        .query(AssertSqlSafe(sql))
        .bind(since)
        .bind(until)
        .statement()
        .await?;

    Ok(usize::try_from(written.rows_affected())?)
}
