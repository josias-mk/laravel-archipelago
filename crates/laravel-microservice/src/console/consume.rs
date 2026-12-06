use laravel::config::Section;
use laravel::console::{Console, command};

use crate::Microservice;
use crate::stream::Consumer;
use crate::stream::streams::Streams;

/// Handle the events the service receives, until stopped.
#[command("stream:consume", long_running)]
pub async fn stream_consume(console: &mut Console, microservice: Section<Microservice>) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    console.info(format!(
        "{} reads its events from {}",
        microservice.name, microservice.transport_driver
    ));
    let streams = laravel::resolve::<Streams>().await?;
    let transport = streams.transport().await?;
    if microservice.consumer_single && !transport.keeps_a_single_reader() {
        return Err(laravel::Error::msg(format!(
            "EVENT_STREAM_CONSUMER_SINGLE is true, but the `{}` stream driver can't keep a single reader",
            microservice.transport_driver
        )));
    }
    let consumer = Consumer::new(shutdown, &microservice);

    transport.consume(&consumer).await
}
