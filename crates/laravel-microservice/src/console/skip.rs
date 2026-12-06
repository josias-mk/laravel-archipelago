use laravel::config::Section;
use laravel::console::{Console, command};
use laravel::time::civil;

use crate::Microservice;
use crate::stream::Position;
use crate::stream::streams::Streams;

/// Set aside the oldest event this service is stuck on, or every event up to a date: it won't handle them.
#[command("stream:skip")]
pub async fn stream_skip(
    /// A date such as "2026-12-02 12:00", or an entry of the stream such as 1733130000000-0.
    #[arg(long)]
    until: Option<String>,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<()> {
    let streams = laravel::resolve::<Streams>().await?;
    let transport = streams.transport().await?;

    let Some(until) = until else {
        match transport.skip_oldest(&microservice.name).await? {
            Some(envelope) => console.success(format!("{} ({}) skipped.", envelope.name, envelope.id)),
            None => console.info(format!("{} isn't stuck on any event.", microservice.name)),
        }
        return Ok(());
    };

    let skipped = transport.skip_until(&microservice.name, position(&until)?).await?;
    console.success(format!("{skipped} events skipped."));

    Ok(())
}

// a date; anything else is an entry of the driver's own, which the driver reads or refuses
pub(crate) fn position(value: &str) -> laravel::Result<Position> {
    let Ok(date) = value.replacen(' ', "T", 1).parse::<civil::DateTime>() else {
        return Ok(Position::Entry(value.to_owned()));
    };
    let zoned = laravel::now().time_zone().to_zoned_datetime(date)?;

    Ok(Position::At(zoned.timestamp()))
}
