use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use laravel::container::Container;
use tokio::sync::OnceCell;

use crate::Microservice;
use crate::stream::drivers::{self, AnyConsumer, AnyStreamTransport};
use crate::stream::interceptors::PublishNext;
use crate::stream::publishers::AnyPublisher;
use crate::stream::{Envelope, Published, StreamInterceptors};
use crate::sync::lock;
use crate::testing::streams::FakeStreams;

pub(crate) struct Streams {
    app: Container,
    // one per driver: two streams declared with `redis` share it
    transports: tokio::sync::Mutex<HashMap<String, Arc<dyn AnyStreamTransport>>>,
    publisher: OnceCell<Arc<dyn AnyPublisher>>,
    consumer: OnceCell<Arc<dyn AnyConsumer>>,
    fakes: Mutex<Vec<Arc<FakeStreams>>>,
}

impl Streams {
    pub(crate) fn new(app: Container) -> Self {
        Self {
            app,
            transports: tokio::sync::Mutex::default(),
            publisher: OnceCell::new(),
            consumer: OnceCell::new(),
            fakes: Mutex::new(Vec::new()),
        }
    }

    // the transport of a stream: the driver of its declaration, else EVENT_STREAM_TRANSPORT_DRIVER for `default`
    pub(crate) async fn transport(&self, stream: &str) -> laravel::Result<Arc<dyn AnyStreamTransport>> {
        let driver = self.app.config().section::<Microservice>().stream_driver(stream)?.to_owned();
        let mut transports = self.transports.lock().await;
        if let Some(transport) = transports.get(&driver) {
            return Ok(Arc::clone(transport));
        }
        let transport = drivers::resolve(self.app.clone(), &driver).await?;
        transports.insert(driver, Arc::clone(&transport));

        Ok(transport)
    }

    pub(crate) async fn publisher(&self) -> laravel::Result<&Arc<dyn AnyPublisher>> {
        self.publisher
            .get_or_try_init(|| {
                let driver = &self.app.config().section::<Microservice>().publisher_driver;

                drivers::resolve_publisher(self.app.clone(), driver)
            })
            .await
    }

    pub(crate) async fn consumer(&self) -> laravel::Result<&Arc<dyn AnyConsumer>> {
        self.consumer
            .get_or_try_init(|| {
                let driver = &self.app.config().section::<Microservice>().consumer_driver;

                drivers::resolve_consumer(self.app.clone(), driver)
            })
            .await
    }

    // a test that fakes the streams records at the commit, whatever the publisher, as Laravel Rust's queue fake does
    pub(crate) fn faked(&self) -> bool {
        !lock(&self.fakes).is_empty()
    }

    // the service's interceptors run around the send, with the fake as with the transport
    pub(crate) async fn publish(&self, envelopes: &[Envelope]) -> Published {
        let interceptors = match laravel::resolve::<StreamInterceptors>().await {
            Ok(interceptors) => interceptors,
            Err(error) => return Published::failed(error),
        };
        let last = || -> BoxFuture<'_, Published> { Box::pin(self.send(envelopes)) };

        PublishNext::new(envelopes, interceptors.list(), &last).run().await
    }

    async fn send(&self, envelopes: &[Envelope]) -> Published {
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

        let Some(first) = envelopes.first() else {
            return Published::default();
        };
        match self.transport(&first.stream).await {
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
