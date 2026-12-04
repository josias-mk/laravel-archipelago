use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use laravel::container::Inject;

use crate::stream::handlers::deliver;
use crate::stream::streams::Streams;
use crate::stream::{Envelope, Event, emit};

pub async fn fake() -> StreamFake {
    let streams = laravel::resolve::<Streams>()
        .await
        .expect("streams::fake() needs MicroserviceServiceProvider among the application's providers");
    let fake = Arc::new(FakeStreams::default());
    streams.push_fake(Arc::clone(&fake));

    StreamFake { streams, fake }
}

pub fn envelope<E: Event>(event: &E) -> laravel::Result<Envelope> {
    emit::envelope(event, Vec::new())
}

pub async fn receive(envelope: &Envelope) -> laravel::Result<()> {
    deliver(envelope).await
}

pub struct StreamFake {
    streams: Inject<Streams>,
    fake: Arc<FakeStreams>,
}

impl StreamFake {
    pub fn envelopes(&self) -> Vec<Envelope> {
        lock(&self.fake.envelopes).clone()
    }

    pub fn emitted<E: Event>(&self) -> Vec<E> {
        self.envelopes()
            .into_iter()
            .filter(|envelope| envelope.name == E::NAME)
            .filter_map(|envelope| serde_json::from_value(envelope.payload).ok())
            .collect()
    }

    #[track_caller]
    pub fn assert_emitted<E: Event>(&self) {
        self.assert_emitted_where::<E>(|_| true);
    }

    #[track_caller]
    pub fn assert_emitted_where<E: Event>(&self, matches: impl Fn(&E) -> bool) {
        let envelopes = self.envelopes();

        assert!(
            self.emitted::<E>().iter().any(matches),
            "no matching {} event was emitted; emitted: {envelopes:?}",
            E::NAME
        );
    }

    #[track_caller]
    pub fn assert_emitted_times<E: Event>(&self, times: usize) {
        let envelopes = self.envelopes();

        assert_eq!(
            self.emitted::<E>().len(),
            times,
            "{} should have been emitted {times} times; emitted: {envelopes:?}",
            E::NAME
        );
    }

    #[track_caller]
    pub fn assert_not_emitted<E: Event>(&self) {
        self.assert_not_emitted_where::<E>(|_| true);
    }

    #[track_caller]
    pub fn assert_not_emitted_where<E: Event>(&self, matches: impl Fn(&E) -> bool) {
        let envelopes = self.envelopes();

        assert!(
            !self.emitted::<E>().iter().any(matches),
            "a matching {} event was emitted; emitted: {envelopes:?}",
            E::NAME
        );
    }

    #[track_caller]
    pub fn assert_nothing_emitted(&self) {
        let envelopes = self.envelopes();

        assert!(
            envelopes.is_empty(),
            "no event should have been emitted; emitted: {envelopes:?}"
        );
    }
}

impl Drop for StreamFake {
    fn drop(&mut self) {
        self.streams.remove_fake(&self.fake);
    }
}

#[derive(Default)]
pub(crate) struct FakeStreams {
    envelopes: Mutex<Vec<Envelope>>,
}

impl FakeStreams {
    pub(crate) fn record(&self, envelope: Envelope) {
        lock(&self.envelopes).push(envelope);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
