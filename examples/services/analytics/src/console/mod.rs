use laravel::console::{Console, command};
use laravel::schedule::{self, Schedule};

use crate::actions::compute_datasets;

/// Rebuild the hourly datasets of yesterday and today from the journals.
#[command("analytics:compute")]
pub async fn analytics_compute(console: &mut Console) -> laravel::Result<u8> {
    let buckets = compute_datasets().await?;
    console.success(format!("{buckets} hourly buckets computed."));

    Ok(0)
}

#[schedule::tasks]
fn analytics_maintenance(schedule: &mut Schedule) {
    schedule.command("analytics:compute").hourly();
}
