use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Microservice;
use crate::stream::Reader;
use crate::stream::streams::Streams;

/// Handle the events the service receives, until stopped.
#[command("stream:consume", long_running)]
pub async fn stream_consume(
    /// The stream to read, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    console: &mut Console,
    microservice: Section<Microservice>,
) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let streams = laravel::resolve::<Streams>().await?;
    let transport = streams.transport(&stream).await?;
    if microservice.consumer_single_active && !transport.keeps_a_single_reader() {
        return Err(laravel::Error::msg(format!(
            "EVENT_STREAM_CONSUMER_SINGLE_ACTIVE is true, but the `{}` stream driver can't keep a single reader",
            microservice.stream_driver(&stream)?
        )));
    }

    console.info(format!(
        "{} reads the {stream} stream from {}",
        microservice.name,
        microservice.stream_driver(&stream)?
    ));
    let reader = Reader::new(shutdown, &microservice, &stream);

    streams.consumer().await?.consume(&reader).await
}
