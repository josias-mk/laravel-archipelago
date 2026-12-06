use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Microservice;
use crate::stream::streams::Streams;

/// Show how far behind this service is on a stream, and how many of its events failed.
#[command("stream:monitor")]
pub async fn stream_monitor(
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<()> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let streams = laravel::resolve::<Streams>().await?;
    let status = streams
        .transport(&stream)
        .await?
        .status(&microservice.name, &stream)
        .await?;
    let failed = streams.consumer().await?.failed(&stream).await?.len();
    let unsent = streams.publisher().await?.waiting().await?;
    let unknown = || "unknown".to_owned();

    console.table(
        [
            "Service",
            "Stream",
            "Not yet read",
            "Being handled",
            "Tries of the oldest",
            "Failed",
            "Not yet sent",
        ],
        [[
            microservice.name.clone(),
            stream,
            status
                .and_then(|status| status.lag)
                .map_or_else(unknown, |lag| lag.to_string()),
            status.map_or_else(unknown, |status| status.pending.to_string()),
            status
                .and_then(|status| status.oldest_tries)
                .map_or_else(|| "-".to_owned(), |tries| tries.to_string()),
            failed.to_string(),
            unsent.map_or_else(|| "-".to_owned(), |unsent| unsent.to_string()),
        ]],
    );

    Ok(())
}
