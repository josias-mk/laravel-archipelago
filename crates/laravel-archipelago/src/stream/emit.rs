use std::collections::BTreeMap;

use futures_util::future::BoxFuture;
use laravel::time::Timestamp;
use uuid::Uuid;

use crate::Archipelago;
use crate::stream::interceptors::EmitNext;
use crate::stream::publishers::send;
use crate::stream::streams::Streams;
use crate::stream::{Envelope, Event, StreamInterceptors};

// the date travels with six digits of the second, so the envelope keeps exactly what it sends: a clock with
// nanoseconds (Linux) would otherwise give a date that its own JSON does not read back
fn emitted_now() -> Timestamp {
    let now = laravel::now().timestamp();

    Timestamp::from_microsecond(now.as_microsecond()).unwrap_or(now)
}

// an event of an undeclared stream fails here, inside the caller's transaction: nothing is written
pub(crate) async fn emit<E: Event>(event: E, recipients: Vec<String>) -> laravel::Result<()> {
    laravel::config().section::<Archipelago>().stream_driver(E::STREAM)?;

    emit_envelope(envelope(&event, recipients)?).await
}

// an event of the package's own, such as `archipelago.shadow.changed`, on the stream its copy names
pub(crate) async fn emit_on(stream: &str, name: &str, payload: serde_json::Value, recipients: Vec<String>) -> laravel::Result<()> {
    laravel::config().section::<Archipelago>().stream_driver(stream)?;

    emit_envelope(Envelope {
        id: Uuid::now_v7().to_string(),
        emitter: laravel::config().section::<Archipelago>().name.clone(),
        name: name.to_owned(),
        payload,
        headers: BTreeMap::new(),
        emitted_at: emitted_now(),
        recipients,
        stream: stream.to_owned(),
        version: 1,
    })
    .await
}

async fn emit_envelope(envelope: Envelope) -> laravel::Result<()> {
    let streams = laravel::resolve::<Streams>().await?;
    let interceptors = laravel::resolve::<StreamInterceptors>().await?;
    let streams = &*streams;
    let last = move |envelope: Envelope| -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async move {
            if streams.faked() {
                return laravel::db::after_commit(move || async move {
                    send(&[envelope]).await.into_result().map(drop)
                })
                .await;
            }

            streams.publisher().await?.emit(envelope).await
        })
    };

    EmitNext::new(interceptors.list(), &last).run(envelope).await
}

pub(crate) fn envelope<E: Event>(event: &E, recipients: Vec<String>) -> laravel::Result<Envelope> {
    Ok(Envelope {
        id: Uuid::now_v7().to_string(),
        emitter: laravel::config().section::<Archipelago>().name.clone(),
        name: E::NAME.to_owned(),
        payload: serde_json::to_value(event)?,
        headers: BTreeMap::new(),
        emitted_at: emitted_now(),
        recipients,
        stream: E::STREAM.to_owned(),
        version: E::VERSION,
    })
}
