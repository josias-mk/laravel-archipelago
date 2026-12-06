use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use laravel::config::Section;
use laravel::console::{Console, command};
use laravel::db::{self, col};
use laravel_microservice::Microservice;

use crate::config::{PollingPublisher, Relays};
use crate::polling::{OUTBOX, Polling, RELAYS};

/// Send the events the service emitted, from its outbox, until stopped.
#[command("stream:publish", long_running)]
pub async fn stream_publish(
    microservice: Section<Microservice>,
    config: Section<PollingPublisher>,
    console: &mut Console,
) -> laravel::Result<()> {
    if microservice.publisher_driver != "polling" {
        console.info(format!(
            "EVENT_STREAM_PUBLISHER_DRIVER is `{}`, which sends from emit(): stream:publish has nothing to do",
            microservice.publisher_driver
        ));
        return Ok(());
    }
    let polling = Polling::new(&microservice.name, &config)?;
    tables_exist(polling.relays()).await?;

    let shutdown = console.trap_shutdown()?;
    let stopping = Arc::new(AtomicBool::new(false));
    let stop = Arc::clone(&stopping);
    let _watcher = tokio::spawn(async move {
        shutdown.wait().await;
        stop.store(true, Ordering::SeqCst);
    });
    console.info(format!("{} sends its events from its outbox", microservice.name));

    polling.run(&stopping).await
}

/// Delete the outbox rows sent more than some days ago.
#[command("stream:prune-publications")]
pub async fn stream_prune_publications(
    /// Keep the rows sent within this many days.
    #[arg(long, default_value_t = 7)]
    days: u32,
    console: &mut Console,
) -> laravel::Result<()> {
    let before = laravel::now()
        .timestamp()
        .checked_sub(Duration::from_secs(u64::from(days) * 86_400))?;
    let deleted = db::table(OUTBOX)
        .filter(col("published_at").lt(before))
        .delete()
        .await?;
    console.success(format!("{deleted} sent publications deleted."));

    Ok(())
}

#[derive(db::FromRow)]
struct Waiting {
    event_id: String,
    event_name: String,
    stream_name: String,
    failure_count: i64,
    last_error: Option<String>,
}

/// List the emitted events the outbox hasn't sent yet, oldest first.
#[command("stream:publications")]
pub async fn stream_publications(console: &mut Console) -> laravel::Result<()> {
    let waiting: Vec<Waiting> = db::table(OUTBOX)
        .select(["event_id", "event_name", "stream_name", "failure_count", "last_error"])
        .filter(col("published_at").is_null())
        .order_by("id")
        .get()
        .await?;
    if waiting.is_empty() {
        console.info("No publications waiting.");
        return Ok(());
    }

    console.table(
        ["Event", "Name", "Stream", "Failures", "Last error"],
        waiting.into_iter().map(|row| {
            [
                row.event_id,
                row.event_name,
                row.stream_name,
                row.failure_count.to_string(),
                row.last_error.unwrap_or_default(),
            ]
        }),
    );

    Ok(())
}

/// Give up sending one emitted event the outbox still holds.
#[command("stream:forget-publication")]
pub async fn stream_forget_publication(
    /// The emitted event's ID.
    event_id: String,
    console: &mut Console,
) -> laravel::Result<u8> {
    let deleted = db::table(OUTBOX)
        .filter(col("event_id").eq(event_id.as_str()) & col("published_at").is_null())
        .delete()
        .await?;
    if deleted == 0 {
        console.error(format!("no publication waits with the event ID `{event_id}`"));
        return Ok(1);
    }
    console.success(format!("Publication {event_id} forgotten."));

    Ok(0)
}

// the service adds them by a line in one of its migrations: a missing one stops stream:publish with that line
async fn tables_exist(relays: &Relays) -> laravel::Result<()> {
    let connection = db::default_connection()?;
    let mut needed = vec![(OUTBOX, "publications_table")];
    if matches!(relays, Relays::Database) {
        needed.push((RELAYS, "relays_table"));
    }
    for (table, line) in needed {
        if !connection.schema().has_table(table).await? {
            return Err(laravel::Error::msg(format!(
                "the {table} table is missing: add `laravel_microservice_stream_publisher_polling::{line}!();` \
                 alone in a migration of the service, then run migrate"
            )));
        }
    }

    Ok(())
}
