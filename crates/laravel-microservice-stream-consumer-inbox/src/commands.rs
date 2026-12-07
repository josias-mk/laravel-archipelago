use std::time::Duration;

use laravel::config::Section;
use laravel::console::{Console, command};
use laravel::db::{self, col};
use laravel_microservice::Microservice;

use crate::inbox::INBOX;

/// Delete the inbox rows handled or skipped longer ago than EVENT_STREAM_CONSUMER_HANDLE_ONCE_TIME.
#[command("stream:prune-consumptions")]
pub async fn stream_prune_consumptions(
    /// Keep the rows handled within this many days instead.
    #[arg(long)]
    days: Option<u32>,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<()> {
    // past it, an event received again would be handled again
    let kept = days.map_or(Duration::from(microservice.consumer_handle_once_time), |days| {
        Duration::from_secs(u64::from(days) * 24 * 3600)
    });
    let before = laravel::now().timestamp().checked_sub(kept)?;
    let deleted = db::table(INBOX)
        .filter(col("status").is_in(["handled", "skipped"]) & col("handled_at").lt(before))
        .delete()
        .await?;
    console.success(format!("{deleted} handled consumptions deleted."));

    Ok(())
}
