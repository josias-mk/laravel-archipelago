use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Microservice;
use crate::stream::Failure;
use crate::stream::handlers;
use crate::stream::streams::Streams;

/// List the events whose handler failed and was set aside, most recent first.
#[command("stream:list-failures")]
pub async fn stream_list_failures(
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    console: &mut Console,
) -> laravel::Result<()> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let failures = laravel::resolve::<Streams>()
        .await?
        .consumer()
        .await?
        .failed(&stream)
        .await?;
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
                failure.last_failed_at.strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
            ]
        }),
    );

    Ok(())
}

/// Send failed events back to `stream:consume`, for the handler that failed only.
#[command("stream:retry-failures")]
pub async fn stream_retry_failures(
    /// The failed events' IDs, or `all`.
    #[arg(required = true)]
    ids: Vec<String>,
    /// Only the failures of events with this name, such as `iam.user.registered`.
    #[arg(long)]
    event: Option<String>,
    /// Only the failures of this handler, such as `record_signup`.
    #[arg(long)]
    handler: Option<String>,
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let consumer = laravel::resolve::<Streams>().await?.consumer().await?.clone();
    let (failures, mut failing) = chosen(&stream, &ids, event.as_deref(), handler.as_deref(), console).await?;

    // oldest first, like `queue:retry all`
    for failure in failures.iter().rev() {
        let name = format!("`{}` on {}", failure.handler_name, failure.envelope.id);
        if handlers::handler(&microservice, &failure.envelope.name, &failure.handler_name).is_none() {
            console.error(format!(
                "{name} can't be retried: the service has no such handler any more; the failure stays"
            ));
            failing = true;
            continue;
        }
        match consumer.retry(std::slice::from_ref(failure)).await?.first() {
            Some(true) => console.success(format!("{name} sent back to stream:consume.")),
            _ => console.info(format!("{name} was already retried or forgotten.")),
        }
    }

    Ok(u8::from(failing))
}

/// Delete a failed event without handling it again.
#[command("stream:forget-failure")]
pub async fn stream_forget_failure(
    /// The failed event's ID.
    id: String,
    /// Only the failure of this handler.
    #[arg(long)]
    handler: Option<String>,
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let consumer = laravel::resolve::<Streams>().await?.consumer().await?.clone();
    let (failures, failing) = chosen(&stream, &[id], None, handler.as_deref(), console).await?;

    consumer.forget(&failures).await?;
    for failure in &failures {
        console.success(format!(
            "`{}` on {} forgotten.",
            failure.handler_name, failure.envelope.id
        ));
    }

    Ok(u8::from(failing))
}

/// Delete the failed events.
#[command("stream:flush-failures")]
pub async fn stream_flush_failures(
    /// Only the failures whose last failure is older than this many hours.
    #[arg(long, value_name = "HOURS")]
    hours: Option<u32>,
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    console: &mut Console,
) -> laravel::Result<()> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let consumer = laravel::resolve::<Streams>().await?.consumer().await?.clone();
    let before = hours.map(|hours| laravel::now().timestamp().as_millisecond() - i64::from(hours) * 3_600_000);
    let mut failures = consumer.failed(&stream).await?;
    failures.retain(|failure| before.is_none_or(|before| failure.last_failed_at.as_millisecond() < before));

    match consumer.forget(&failures).await? {
        0 => console.info("No failed events found."),
        1 => console.success("1 failed event deleted."),
        deleted => console.success(format!("{deleted} failed events deleted.")),
    }

    Ok(())
}

async fn chosen(
    stream: &str,
    ids: &[String],
    event: Option<&str>,
    handler: Option<&str>,
    console: &mut Console,
) -> laravel::Result<(Vec<Failure>, bool)> {
    let all = laravel::resolve::<Streams>()
        .await?
        .consumer()
        .await?
        .failed(stream)
        .await?;
    let mut failing = false;
    let mut failures = Vec::new();
    if ids.iter().any(|id| id == "all") {
        failures = all;
    } else {
        for id in ids {
            let found: Vec<_> = all.iter().filter(|failure| &failure.envelope.id == id).cloned().collect();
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
