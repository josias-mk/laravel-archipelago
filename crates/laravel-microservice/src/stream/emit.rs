use std::collections::BTreeMap;

use uuid::Uuid;

use crate::Microservice;
use crate::stream::streams::Streams;
use crate::stream::{Envelope, Event};

pub(crate) async fn emit<E: Event>(event: E, recipients: Vec<String>) -> laravel::Result<()> {
    if E::RELIABLE_PUBLISH {
        let reliable_publish = laravel::config().section::<Microservice>().reliable_publish;

        return Err(laravel::Error::msg(if reliable_publish {
            format!("{} is marked reliable_publish, which isn't available yet", E::NAME)
        } else {
            format!(
                "{} is marked reliable_publish, but EVENT_STREAM_RELIABLE_PUBLISH is false: it wouldn't be kept",
                E::NAME
            )
        }));
    }

    let envelope = envelope(&event, recipients)?;

    laravel::db::after_commit(move || async move {
        let streams = laravel::resolve::<Streams>().await?;

        streams.publish(&envelope).await
    })
    .await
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
