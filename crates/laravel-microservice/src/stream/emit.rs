use std::collections::BTreeMap;

use futures_util::future::BoxFuture;
use uuid::Uuid;

use crate::Microservice;
use crate::stream::interceptors::EmitNext;
use crate::stream::publishers::send;
use crate::stream::streams::Streams;
use crate::stream::{Envelope, Event, StreamInterceptors};

// an event of an undeclared stream fails here, inside the caller's transaction: nothing is written
pub(crate) async fn emit<E: Event>(event: E, recipients: Vec<String>) -> laravel::Result<()> {
    laravel::config().section::<Microservice>().stream_driver(E::STREAM)?;
    let envelope = envelope(&event, recipients)?;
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
        emitter: laravel::config().section::<Microservice>().name.clone(),
        name: E::NAME.to_owned(),
        payload: serde_json::to_value(event)?,
        headers: BTreeMap::new(),
        emitted_at: laravel::now().timestamp(),
        recipients,
        stream: E::STREAM.to_owned(),
        version: E::VERSION,
    })
}
