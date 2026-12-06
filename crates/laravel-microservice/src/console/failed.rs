use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Microservice;
use crate::stream::failures::Failure;
use crate::stream::handlers;
use crate::stream::streams::Streams;

/// List the events whose handler failed and was set aside, most recent first.
#[command("stream:failed")]
pub async fn stream_failed(console: &mut Console) -> laravel::Result<()> {
    let streams = laravel::resolve::<Streams>().await?;
    let failures = streams.failures()?.all().await?;
    if failures.is_empty() {
        console.info("No failed events.");
        return Ok(());
    }

    console.table(
        ["Event", "Name", "Handler", "Last error", "Failures", "Last failed at"],
        failures.iter().map(|failure| {
            [
                failure.envelope.id.clone(),
                failure.envelope.name.clone(),
                failure.handler_name.clone(),
                failure.last_error.clone(),
                failure.failure_count.to_string(),
                failure.last_failed_at.clone(),
            ]
        }),
    );

    Ok(())
}

/// Run the handlers that failed again, with the event kept in their note.
#[command("stream:retry")]
pub async fn stream_retry(
    /// The failed events' IDs, or `all`.
    #[arg(required = true)]
    ids: Vec<String>,
    /// Only the failures of events with this name, such as `iam.user.registered`.
    #[arg(long)]
    event: Option<String>,
    /// Only the failures of this handler, such as `record_signup`.
    #[arg(long)]
    handler: Option<String>,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let streams = laravel::resolve::<Streams>().await?;
    let store = streams.failures()?;
    let Some(lock) = store.lock().await? else {
        console.error(format!("another stream:retry is running for {}", microservice.name));
        return Ok(1);
    };

    let retried = retry(&ids, event.as_deref(), handler.as_deref(), console).await;
    lock.release().await?;

    retried
}

async fn retry(
    ids: &[String],
    event: Option<&str>,
    handler: Option<&str>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let streams = laravel::resolve::<Streams>().await?;
    let store = streams.failures()?;
    let (failures, mut failing) = chosen(ids, event, handler, console).await?;

    // oldest first, like `queue:retry all`
    for failure in failures.into_iter().rev() {
        let name = format!("`{}` on {}", failure.handler_name, failure.envelope.id);
        match handlers::retry(&failure).await {
            Some(Ok(())) => {
                store.forget(&failure).await?;
                console.success(format!("{name} retried."));
            }
            Some(Err(error)) => {
                store.record(&failure.envelope, &failure.handler_name, &error).await?;
                console.error(format!("{name} failed again: {error}"));
                failing = true;
            }
            None => {
                console.error(format!(
                    "{name} can't be retried: the service has no such handler any more; the note stays"
                ));
                failing = true;
            }
        }
    }

    Ok(u8::from(failing))
}

/// Delete failed events' notes without running their handlers again.
#[command("stream:forget")]
pub async fn stream_forget(
    /// The failed event's ID.
    id: String,
    /// Only the failure of this handler.
    #[arg(long)]
    handler: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let streams = laravel::resolve::<Streams>().await?;
    let store = streams.failures()?;
    let (failures, failing) = chosen(&[id], None, handler.as_deref(), console).await?;

    for failure in failures {
        store.forget(&failure).await?;
        console.success(format!(
            "`{}` on {} forgotten.",
            failure.handler_name, failure.envelope.id
        ));
    }

    Ok(u8::from(failing))
}

/// Delete the notes of failed events.
#[command("stream:flush")]
pub async fn stream_flush(
    /// Only the notes whose last failure is older than this many hours.
    #[arg(long, value_name = "HOURS")]
    hours: Option<u32>,
    console: &mut Console,
) -> laravel::Result<()> {
    let streams = laravel::resolve::<Streams>().await?;
    let before = hours.map(|hours| laravel::now().timestamp().as_millisecond() - i64::from(hours) * 3_600_000);

    match streams.failures()?.flush(before).await? {
        0 => console.info("No failed events found."),
        1 => console.success("1 failed event deleted."),
        deleted => console.success(format!("{deleted} failed events deleted.")),
    }

    Ok(())
}

async fn chosen(
    ids: &[String],
    event: Option<&str>,
    handler: Option<&str>,
    console: &mut Console,
) -> laravel::Result<(Vec<Failure>, bool)> {
    let streams = laravel::resolve::<Streams>().await?;
    let store = streams.failures()?;
    let mut failing = false;
    let mut failures = Vec::new();
    if ids.iter().any(|id| id == "all") {
        failures = store.all().await?;
    } else {
        for id in ids {
            let found = store.of_event(id).await?;
            if found.is_empty() {
                console.error(format!("no failed event has the ID `{id}`"));
                failing = true;
            }
            failures.extend(found);
        }
    }

    failures.retain(|failure| {
        event.is_none_or(|event| failure.envelope.name == event)
            && handler.is_none_or(|handler| failure.handled_by(handler))
    });
    if failures.is_empty() && !failing {
        console.info("No failed events found.");
    }

    Ok((failures, failing))
}
