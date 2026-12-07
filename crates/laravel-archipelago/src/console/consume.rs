use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Archipelago;
use crate::stream::Reader;
use crate::stream::streams::Streams;

/// Handle the events the service receives, until stopped.
#[command("stream:consume", long_running)]
pub async fn stream_consume(
    /// The stream to read, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    console: &mut Console,
    archipelago: Section<Archipelago>,
) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let streams = laravel::resolve::<Streams>().await?;
    let transport = streams.transport(&stream).await?;
    if archipelago.consumer_single_active && !transport.keeps_a_single_reader() {
        return Err(laravel::Error::msg(format!(
            "EVENT_STREAM_CONSUMER_SINGLE_ACTIVE is true, but the `{}` stream driver can't keep a single reader",
            archipelago.stream_driver(&stream)?
        )));
    }

    console.info(format!(
        "{} reads the {stream} stream from {}",
        archipelago.name,
        archipelago.stream_driver(&stream)?
    ));
    let reader = Reader::new(shutdown, &archipelago, &stream);

    streams.consumer().await?.consume(&reader).await
}
