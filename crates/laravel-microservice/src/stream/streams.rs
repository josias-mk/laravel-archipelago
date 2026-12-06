use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use laravel::container::Container;
use tokio::sync::OnceCell;

use crate::Microservice;
use crate::stream::drivers::{self, AnyStreamTransport};
use crate::stream::failures::Failures;
use crate::stream::publishers::AnyPublisher;
use crate::stream::{Envelope, Published};
use crate::testing::streams::FakeStreams;

pub(crate) struct Streams {
    app: Container,
    transport: OnceCell<Arc<dyn AnyStreamTransport>>,
    publisher: OnceCell<Arc<dyn AnyPublisher>>,
    failures: OnceLock<Failures>,
    fakes: Mutex<Vec<Arc<FakeStreams>>>,
}

impl Streams {
    pub(crate) fn new(app: Container) -> Self {
        Self {
            app,
            transport: OnceCell::new(),
            publisher: OnceCell::new(),
            failures: OnceLock::new(),
            fakes: Mutex::new(Vec::new()),
        }
    }

    pub(crate) async fn transport(&self) -> laravel::Result<&Arc<dyn AnyStreamTransport>> {
        self.transport
            .get_or_try_init(|| {
                let driver = self.app.config().section::<Microservice>().transport_driver.clone();

                drivers::resolve(self.app.clone(), driver)
            })
            .await
    }

    pub(crate) async fn publisher(&self) -> laravel::Result<&Arc<dyn AnyPublisher>> {
        self.publisher
            .get_or_try_init(|| {
                let driver = self.app.config().section::<Microservice>().publisher_driver.clone();

                drivers::resolve_publisher(self.app.clone(), driver)
            })
            .await
    }

    // a test that fakes the streams records at the commit, whatever the publisher, as Laravel Rust's queue fake does
    pub(crate) fn faked(&self) -> bool {
        !lock(&self.fakes).is_empty()
    }

    pub(crate) fn failures(&self) -> laravel::Result<&Failures> {
        if let Some(failures) = self.failures.get() {
            return Ok(failures);
        }
        let failures = Failures::new(self.app.config().section::<Microservice>())?;

        Ok(self.failures.get_or_init(|| failures))
    }

    pub(crate) async fn publish(&self, envelopes: &[Envelope]) -> Published {
        let fake = lock(&self.fakes).last().cloned();
        if let Some(fake) = fake {
            for envelope in envelopes {
                fake.record(envelope.clone());
            }

            return Published {
                positions: vec![None; envelopes.len()],
                error: None,
            };
        }

        match self.transport().await {
            Ok(transport) => transport.publish(envelopes).await,
            Err(error) => Published::failed(error),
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
