use laravel::console::{Console, command};
use laravel::db::{self, col};
use laravel::time::{Dates, ToSpan};

use crate::inbox::INBOX;

/// Delete the inbox rows handled or skipped more than some days ago.
#[command("stream:prune-consumptions")]
pub async fn stream_prune_consumptions(
    /// Keep the rows handled within this many days.
    #[arg(long, default_value_t = 7)]
    days: u32,
    console: &mut Console,
) -> laravel::Result<()> {
    let before = laravel::now().minus(i64::from(days).days()).timestamp();
    let deleted = db::table(INBOX)
        .filter(col("status").is_in(["handled", "skipped"]) & col("handled_at").lt(before))
        .delete()
        .await?;
    console.success(format!("{deleted} handled consumptions deleted."));

    Ok(())
}
