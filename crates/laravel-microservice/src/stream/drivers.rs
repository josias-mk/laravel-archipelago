use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock};

use futures_util::future::BoxFuture;
use laravel::config::Config;
use laravel::container::Container;

use crate::stream::publishers::{AnyPublisher, Direct};
use crate::stream::transports::{Discard, Memory};
use crate::stream::{Consumer, Envelope, Position, Published, Publisher, StreamStatus, StreamTransport};

// StreamTransport in a form a catalogue can hold
#[doc(hidden)]
pub trait AnyStreamTransport: Send + Sync {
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

// A transport a library declares with `stream_transport!`: the catalogue is fixed when the program is built, as
// Laravel Rust's notification channels; an application has the transport only once `enabled` says so, that is
// once it registered the library's provider
type MadeTransport = BoxFuture<'static, laravel::Result<Arc<dyn AnyStreamTransport>>>;
type MadePublisher = BoxFuture<'static, laravel::Result<Arc<dyn AnyPublisher>>>;

#[doc(hidden)]
pub struct __Transport {
    pub name: &'static str,
    pub enabled: fn(&Config) -> bool,
    pub make: fn(Container) -> MadeTransport,
}

inventory::collect!(__Transport);

#[doc(hidden)]
pub struct __Publisher {
    pub name: &'static str,
    pub enabled: fn(&Config) -> bool,
    pub make: fn(Container) -> MadePublisher,
}

inventory::collect!(__Publisher);

#[doc(hidden)]
pub fn __transport<T: StreamTransport>(made: impl Future<Output = laravel::Result<T>> + Send + 'static) -> MadeTransport {
    Box::pin(async move { Ok(Arc::new(made.await?) as Arc<dyn AnyStreamTransport>) })
}

#[doc(hidden)]
pub fn __publisher<T: Publisher>(made: impl Future<Output = laravel::Result<T>> + Send + 'static) -> MadePublisher {
    Box::pin(async move { Ok(Arc::new(made.await?) as Arc<dyn AnyPublisher>) })
}

#[doc(hidden)]
pub fn __always(_config: &Config) -> bool {
    true
}

inventory::submit! {
    __Transport { name: "memory", enabled: __always, make: |_| __transport(async { Ok(Memory::default()) }) }
}

inventory::submit! {
    __Transport { name: "discard", enabled: __always, make: |_| __transport(async { Ok(Discard) }) }
}

inventory::submit! {
    __Publisher { name: "direct", enabled: __always, make: |_| __publisher(async { Ok(Direct) }) }
}

fn transports() -> &'static HashMap<&'static str, &'static __Transport> {
    static INDEX: LazyLock<HashMap<&'static str, &'static __Transport>> =
        LazyLock::new(|| inventory::iter::<__Transport>().map(|driver| (driver.name, driver)).collect());

    &INDEX
}

fn publishers() -> &'static HashMap<&'static str, &'static __Publisher> {
    static INDEX: LazyLock<HashMap<&'static str, &'static __Publisher>> =
        LazyLock::new(|| inventory::iter::<__Publisher>().map(|driver| (driver.name, driver)).collect());

    &INDEX
}

pub(crate) fn has_transport(config: &Config, name: &str) -> bool {
    transports().get(name).is_some_and(|driver| (driver.enabled)(config))
}

pub(crate) fn has_publisher(config: &Config, name: &str) -> bool {
    publishers().get(name).is_some_and(|driver| (driver.enabled)(config))
}

pub(crate) async fn resolve(app: Container, name: &str) -> laravel::Result<Arc<dyn AnyStreamTransport>> {
    let driver = transports()
        .get(name)
        .filter(|driver| (driver.enabled)(app.config()))
        .ok_or_else(|| laravel::Error::msg(format!("unknown stream driver: {name}")))?;

    (driver.make)(app).await
}

pub(crate) async fn resolve_publisher(app: Container, name: &str) -> laravel::Result<Arc<dyn AnyPublisher>> {
    let driver = publishers()
        .get(name)
        .filter(|driver| (driver.enabled)(app.config()))
        .ok_or_else(|| laravel::Error::msg(format!("unknown stream publisher: {name}")))?;

    (driver.make)(app).await
}

// declares a stream transport of a library, found by its name in EVENT_STREAM_TRANSPORT_DRIVER
#[macro_export]
macro_rules! stream_transport {
    (name: $name:expr, enabled: $enabled:expr, make: $make:expr $(,)?) => {
        $crate::__private::inventory::submit! {
            $crate::stream::__Transport {
                name: $name,
                enabled: $enabled,
                make: |app| $crate::stream::__transport(($make)(app)),
            }
        }
    };
}

// declares a stream publisher of a library, found by its name in EVENT_STREAM_PUBLISHER_DRIVER
#[macro_export]
macro_rules! stream_publisher {
    (name: $name:expr, enabled: $enabled:expr, make: $make:expr $(,)?) => {
        $crate::__private::inventory::submit! {
            $crate::stream::__Publisher {
                name: $name,
                enabled: $enabled,
                make: |app| $crate::stream::__publisher(($make)(app)),
            }
        }
    };
}
