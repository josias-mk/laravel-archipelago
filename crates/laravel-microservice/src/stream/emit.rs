use std::collections::BTreeMap;

use uuid::Uuid;

use crate::Microservice;
use crate::stream::publishers::send;
use crate::stream::streams::Streams;
use crate::stream::{Envelope, Event};

pub(crate) async fn emit<E: Event>(event: E, recipients: Vec<String>) -> laravel::Result<()> {
    let envelope = envelope(&event, recipients)?;
    let streams = laravel::resolve::<Streams>().await?;
    if streams.faked() {
        return laravel::db::after_commit(move || async move { send(&[envelope]).await.into_result().map(drop) })
            .await;
    }

    streams.publisher().await?.emit(envelope).await
}

pub(crate) fn envelope<E: Event>(event: &E, recipients: Vec<String>) -> laravel::Result<Envelope> {
    Ok(Envelope {
        id: Uuid::now_v7().to_string(),
        emitter: laravel::config().section::<Microservice>().name.clone(),
        name: E::NAME.to_owned(),
        payload: serde_json::to_value(event)?,
        headers: BTreeMap::new(),
        emitted_at: laravel::now().strftime("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
        recipients,
        stream: E::STREAM.to_owned(),
        version: E::VERSION,
    })
}
