use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use laravel::container::Container;

use crate::stream::publishers::{AnyPublisher, Direct};
use crate::stream::transports::{Discard, Memory};
use crate::stream::{Consumer, Envelope, Position, Published, Publisher, StreamStatus, StreamTransport};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) trait AnyStreamTransport: Send + Sync {
    fn publish<'a>(&'a self, envelopes: &'a [Envelope]) -> BoxFuture<'a, Published>;

    fn consume<'a>(&'a self, consumer: &'a Consumer) -> BoxFuture<'a, laravel::Result<()>>;

    fn keeps_a_single_reader(&self) -> bool;

    fn skip_oldest<'a>(&'a self, consumer: &'a str) -> BoxFuture<'a, laravel::Result<Option<Envelope>>>;

    fn skip_until<'a>(&'a self, consumer: &'a str, until: Position) -> BoxFuture<'a, laravel::Result<u64>>;

    fn status<'a>(&'a self, consumer: &'a str) -> BoxFuture<'a, laravel::Result<Option<StreamStatus>>>;
}

impl<T: StreamTransport> AnyStreamTransport for T {
    fn publish<'a>(&'a self, envelopes: &'a [Envelope]) -> BoxFuture<'a, Published> {
        Box::pin(StreamTransport::publish(self, envelopes))
    }

    fn consume<'a>(&'a self, consumer: &'a Consumer) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamTransport::consume(self, consumer))
    }

    fn keeps_a_single_reader(&self) -> bool {
        StreamTransport::keeps_a_single_reader(self)
    }

    fn skip_oldest<'a>(&'a self, consumer: &'a str) -> BoxFuture<'a, laravel::Result<Option<Envelope>>> {
        Box::pin(StreamTransport::skip_oldest(self, consumer))
    }

    fn skip_until<'a>(&'a self, consumer: &'a str, until: Position) -> BoxFuture<'a, laravel::Result<u64>> {
        Box::pin(StreamTransport::skip_until(self, consumer, until))
    }

    fn status<'a>(&'a self, consumer: &'a str) -> BoxFuture<'a, laravel::Result<Option<StreamStatus>>> {
        Box::pin(StreamTransport::status(self, consumer))
    }
}

type Factory = Box<dyn Fn(Container) -> BoxFuture<'static, laravel::Result<Arc<dyn AnyStreamTransport>>> + Send + Sync>;
type PublisherFactory =
    Box<dyn Fn(Container) -> BoxFuture<'static, laravel::Result<Arc<dyn AnyPublisher>>> + Send + Sync>;

pub struct StreamDrivers {
    factories: HashMap<String, Factory>,
    publishers: HashMap<String, PublisherFactory>,
    crates: BTreeSet<String>,
}

impl Default for StreamDrivers {
    fn default() -> Self {
        let mut drivers = Self {
            factories: HashMap::new(),
            publishers: HashMap::new(),
            crates: BTreeSet::from(["app".to_owned()]),
        };
        drivers
            .extend("memory", |_| async { Ok(Memory::default()) })
            .extend("discard", |_| async { Ok(Discard) })
            .publisher("direct", |_| async { Ok(Direct) });

        drivers
    }
}

impl StreamDrivers {
    pub fn extend<T, F, Fut>(&mut self, name: &str, factory: F) -> &mut Self
    where
        T: StreamTransport,
        F: Fn(Container) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<T>> + Send + 'static,
    {
        self.factories.insert(
            name.to_owned(),
            Box::new(move |app| {
                let transport = factory(app);

                Box::pin(async move { Ok(Arc::new(transport.await?) as Arc<dyn AnyStreamTransport>) })
            }),
        );

        self
    }

    // EVENT_STREAM_PUBLISHER_DRIVER: how an emitted event leaves the service
    pub fn publisher<T, F, Fut>(&mut self, name: &str, factory: F) -> &mut Self
    where
        T: Publisher,
        F: Fn(Container) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<T>> + Send + 'static,
    {
        self.publishers.insert(
            name.to_owned(),
            Box::new(move |app| {
                let publisher = factory(app);

                Box::pin(async move { Ok(Arc::new(publisher.await?) as Arc<dyn AnyPublisher>) })
            }),
        );

        self
    }

    pub(crate) fn has_publisher(&self, name: &str) -> bool {
        self.publishers.contains_key(name)
    }

    pub fn discover(&mut self, crate_name: &str) -> &mut Self {
        self.crates.insert(crate_name.to_owned());

        self
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.factories.contains_key(name)
    }

    pub(crate) fn discovers(&self, crate_name: &str) -> bool {
        self.crates.contains(crate_name)
    }
}

// one list for the whole process: a package can't add a list to Laravel Rust's Registrar
static STREAM_DRIVERS: OnceLock<Mutex<StreamDrivers>> = OnceLock::new();

pub(crate) fn stream_drivers() -> MutexGuard<'static, StreamDrivers> {
    STREAM_DRIVERS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

pub(crate) async fn resolve(app: Container, name: String) -> laravel::Result<Arc<dyn AnyStreamTransport>> {
    let make = {
        let drivers = stream_drivers();
        let factory = drivers
            .factories
            .get(&name)
            .ok_or_else(|| laravel::Error::msg(format!("unknown stream driver: {name}")))?;

        factory(app)
    };

    make.await
}

pub(crate) async fn resolve_publisher(app: Container, name: String) -> laravel::Result<Arc<dyn AnyPublisher>> {
    let make = {
        let drivers = stream_drivers();
        let factory = drivers
            .publishers
            .get(&name)
            .ok_or_else(|| laravel::Error::msg(format!("unknown stream publisher: {name}")))?;

        factory(app)
    };

    make.await
}
