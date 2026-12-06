use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Microservice;
use crate::stream::streams::Streams;

/// Show how far behind this service is, and how many of its events failed.
#[command("stream:status")]
pub async fn stream_status(microservice: Section<Microservice>, console: &mut Console) -> laravel::Result<()> {
    let streams = laravel::resolve::<Streams>().await?;
    let status = streams.transport().await?.status(&microservice.name).await?;
    let failed = streams.failures()?.count().await?;
    let unsent = streams.publisher().await?.waiting().await?;
    let unknown = || "unknown".to_owned();

    console.table(
        [
            "Service",
            "Not yet read",
            "Being handled",
            "Tries of the oldest",
            "Failed",
            "Not yet sent",
        ],
        [[
            microservice.name.clone(),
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
