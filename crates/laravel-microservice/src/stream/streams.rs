use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use laravel::container::Container;
use tokio::sync::OnceCell;

use crate::Microservice;
use crate::stream::Envelope;
use crate::stream::drivers::{self, AnyStreamTransport};
use crate::stream::failures::Failures;
use crate::testing::streams::FakeStreams;

pub(crate) struct Streams {
    app: Container,
    transport: OnceCell<Arc<dyn AnyStreamTransport>>,
    failures: OnceLock<Failures>,
    fakes: Mutex<Vec<Arc<FakeStreams>>>,
}

impl Streams {
    pub(crate) fn new(app: Container) -> Self {
        Self {
            app,
            transport: OnceCell::new(),
            failures: OnceLock::new(),
            fakes: Mutex::new(Vec::new()),
        }
    }

    pub(crate) async fn transport(&self) -> laravel::Result<&Arc<dyn AnyStreamTransport>> {
        self.transport
            .get_or_try_init(|| {
                let driver = self.app.config().section::<Microservice>().event_stream_driver.clone();

                drivers::resolve(self.app.clone(), driver)
            })
            .await
    }

    pub(crate) fn failures(&self) -> laravel::Result<&Failures> {
        if let Some(failures) = self.failures.get() {
            return Ok(failures);
        }
        let failures = Failures::new(self.app.config().section::<Microservice>())?;

        Ok(self.failures.get_or_init(|| failures))
    }

    pub(crate) async fn publish(&self, envelope: &Envelope) -> laravel::Result<()> {
        let fake = lock(&self.fakes).last().cloned();
        match fake {
            Some(fake) => {
                fake.record(envelope.clone());

                Ok(())
            }
            None => self.transport().await?.publish(envelope).await,
        }
    }

    pub(crate) fn push_fake(&self, fake: Arc<FakeStreams>) {
        lock(&self.fakes).push(fake);
    }

    pub(crate) fn remove_fake(&self, fake: &Arc<FakeStreams>) {
        lock(&self.fakes).retain(|active| !Arc::ptr_eq(active, fake));
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
