use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures_util::future::BoxFuture;
use laravel::config::Config;
use laravel::container::Container;

use crate::stream::direct::Direct;
use crate::stream::publishers::{AnyPublisher, Direct as DirectPublisher};
use crate::stream::transports::{Discard, Memory};
use crate::stream::{
    Consumer, Envelope, Failure, Hold, Position, Published, Publisher, Pulled, Range, Reader, StreamStatus,
    StreamTransport,
};

// StreamTransport in a form a catalogue can hold
#[doc(hidden)]
pub trait AnyStreamTransport: Send + Sync {
    fn publish<'a>(&'a self, envelopes: &'a [Envelope]) -> BoxFuture<'a, Published>;

    fn pull<'a>(&'a self, reader: &'a Reader) -> BoxFuture<'a, laravel::Result<Vec<Pulled>>>;

    fn renew<'a>(&'a self, reader: &'a Reader, pulled: &'a [Pulled]) -> BoxFuture<'a, laravel::Result<Vec<Hold>>>;

    fn acknowledge<'a>(&'a self, reader: &'a Reader, pulled: &'a Pulled) -> BoxFuture<'a, laravel::Result<Hold>>;

    fn release<'a>(&'a self, reader: &'a Reader, pulled: &'a Pulled) -> BoxFuture<'a, laravel::Result<Hold>>;

    fn leave<'a>(&'a self, reader: &'a Reader) -> BoxFuture<'a, laravel::Result<()>>;

    fn keeps_a_single_reader(&self) -> bool;

    fn skip_oldest<'a>(&'a self, service: &'a str, stream: &'a str)
    -> BoxFuture<'a, laravel::Result<Option<Envelope>>>;

    fn skip_until<'a>(
        &'a self,
        service: &'a str,
        stream: &'a str,
        until: Position,
    ) -> BoxFuture<'a, laravel::Result<u64>>;

    fn status<'a>(&'a self, service: &'a str, stream: &'a str) -> BoxFuture<'a, laravel::Result<Option<StreamStatus>>>;

    fn read<'a>(&'a self, stream: &'a str, range: &'a Range) -> BoxFuture<'a, laravel::Result<Vec<Pulled>>>;

    fn confirmed_until<'a>(&'a self, stream: &'a str) -> BoxFuture<'a, laravel::Result<Option<String>>>;

    fn trim<'a>(&'a self, stream: &'a str) -> BoxFuture<'a, laravel::Result<u64>>;

    fn record_failure<'a>(&'a self, service: &'a str, failure: &'a Failure) -> BoxFuture<'a, laravel::Result<()>>;

    fn failures<'a>(&'a self, service: &'a str, stream: &'a str) -> BoxFuture<'a, laravel::Result<Vec<Failure>>>;

    fn forget_failure<'a>(&'a self, service: &'a str, failure: &'a Failure) -> BoxFuture<'a, laravel::Result<bool>>;

    fn retry_failure<'a>(&'a self, service: &'a str, failure: &'a Failure) -> BoxFuture<'a, laravel::Result<bool>>;

    fn was_handled<'a>(
        &'a self,
        service: &'a str,
        envelope: &'a Envelope,
        handler: &'a str,
    ) -> BoxFuture<'a, laravel::Result<bool>>;

    fn record_handled<'a>(
        &'a self,
        service: &'a str,
        envelope: &'a Envelope,
        handler: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, laravel::Result<()>>;
}

impl<T: StreamTransport> AnyStreamTransport for T {
    fn publish<'a>(&'a self, envelopes: &'a [Envelope]) -> BoxFuture<'a, Published> {
        Box::pin(StreamTransport::publish(self, envelopes))
    }

    fn pull<'a>(&'a self, reader: &'a Reader) -> BoxFuture<'a, laravel::Result<Vec<Pulled>>> {
        Box::pin(StreamTransport::pull(self, reader))
    }

    fn renew<'a>(&'a self, reader: &'a Reader, pulled: &'a [Pulled]) -> BoxFuture<'a, laravel::Result<Vec<Hold>>> {
        Box::pin(StreamTransport::renew(self, reader, pulled))
    }

    fn acknowledge<'a>(&'a self, reader: &'a Reader, pulled: &'a Pulled) -> BoxFuture<'a, laravel::Result<Hold>> {
        Box::pin(StreamTransport::acknowledge(self, reader, pulled))
    }

    fn release<'a>(&'a self, reader: &'a Reader, pulled: &'a Pulled) -> BoxFuture<'a, laravel::Result<Hold>> {
        Box::pin(StreamTransport::release(self, reader, pulled))
    }

    fn leave<'a>(&'a self, reader: &'a Reader) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamTransport::leave(self, reader))
    }

    fn keeps_a_single_reader(&self) -> bool {
        StreamTransport::keeps_a_single_reader(self)
    }

    fn skip_oldest<'a>(
        &'a self,
        service: &'a str,
        stream: &'a str,
    ) -> BoxFuture<'a, laravel::Result<Option<Envelope>>> {
        Box::pin(StreamTransport::skip_oldest(self, service, stream))
    }

    fn skip_until<'a>(
        &'a self,
        service: &'a str,
        stream: &'a str,
        until: Position,
    ) -> BoxFuture<'a, laravel::Result<u64>> {
        Box::pin(StreamTransport::skip_until(self, service, stream, until))
    }

    fn status<'a>(&'a self, service: &'a str, stream: &'a str) -> BoxFuture<'a, laravel::Result<Option<StreamStatus>>> {
        Box::pin(StreamTransport::status(self, service, stream))
    }

    fn read<'a>(&'a self, stream: &'a str, range: &'a Range) -> BoxFuture<'a, laravel::Result<Vec<Pulled>>> {
        Box::pin(StreamTransport::read(self, stream, range))
    }

    fn confirmed_until<'a>(&'a self, stream: &'a str) -> BoxFuture<'a, laravel::Result<Option<String>>> {
        Box::pin(StreamTransport::confirmed_until(self, stream))
    }

    fn trim<'a>(&'a self, stream: &'a str) -> BoxFuture<'a, laravel::Result<u64>> {
        Box::pin(StreamTransport::trim(self, stream))
    }

    fn record_failure<'a>(&'a self, service: &'a str, failure: &'a Failure) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamTransport::record_failure(self, service, failure))
    }

    fn failures<'a>(&'a self, service: &'a str, stream: &'a str) -> BoxFuture<'a, laravel::Result<Vec<Failure>>> {
        Box::pin(StreamTransport::failures(self, service, stream))
    }

    fn forget_failure<'a>(&'a self, service: &'a str, failure: &'a Failure) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(StreamTransport::forget_failure(self, service, failure))
    }

    fn retry_failure<'a>(&'a self, service: &'a str, failure: &'a Failure) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(StreamTransport::retry_failure(self, service, failure))
    }

    fn was_handled<'a>(
        &'a self,
        service: &'a str,
        envelope: &'a Envelope,
        handler: &'a str,
    ) -> BoxFuture<'a, laravel::Result<bool>> {
        Box::pin(StreamTransport::was_handled(self, service, envelope, handler))
    }

    fn record_handled<'a>(
        &'a self,
        service: &'a str,
        envelope: &'a Envelope,
        handler: &'a str,
        ttl: Duration,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(StreamTransport::record_handled(self, service, envelope, handler, ttl))
    }
}

// Consumer in a form a catalogue can hold
#[doc(hidden)]
pub trait AnyConsumer: Send + Sync {
    fn consume<'a>(&'a self, reader: &'a Reader) -> BoxFuture<'a, laravel::Result<()>>;

    fn failed<'a>(&'a self, stream: &'a str) -> BoxFuture<'a, laravel::Result<Vec<Failure>>>;

    fn retry<'a>(&'a self, failures: &'a [Failure]) -> BoxFuture<'a, laravel::Result<Vec<bool>>>;

    fn forget<'a>(&'a self, failures: &'a [Failure]) -> BoxFuture<'a, laravel::Result<u64>>;
}

impl<T: Consumer> AnyConsumer for T {
    fn consume<'a>(&'a self, reader: &'a Reader) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(Consumer::consume(self, reader))
    }

    fn failed<'a>(&'a self, stream: &'a str) -> BoxFuture<'a, laravel::Result<Vec<Failure>>> {
        Box::pin(Consumer::failed(self, stream))
    }

    fn retry<'a>(&'a self, failures: &'a [Failure]) -> BoxFuture<'a, laravel::Result<Vec<bool>>> {
        Box::pin(Consumer::retry(self, failures))
    }

    fn forget<'a>(&'a self, failures: &'a [Failure]) -> BoxFuture<'a, laravel::Result<u64>> {
        Box::pin(Consumer::forget(self, failures))
    }
}

// A driver a library declares with `stream_transport!`, `stream_publisher!` or `stream_consumer!`: the catalogue
// is fixed when the program is built, as Laravel Rust's notification channels; an application has the driver only
// once `enabled` says so, that is once it registered the library's provider
type MadeTransport = BoxFuture<'static, laravel::Result<Arc<dyn AnyStreamTransport>>>;
type MadePublisher = BoxFuture<'static, laravel::Result<Arc<dyn AnyPublisher>>>;
type MadeConsumer = BoxFuture<'static, laravel::Result<Arc<dyn AnyConsumer>>>;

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
pub struct __Consumer {
    pub name: &'static str,
    pub enabled: fn(&Config) -> bool,
    pub make: fn(Container) -> MadeConsumer,
}

inventory::collect!(__Consumer);

#[doc(hidden)]
pub fn __transport<T: StreamTransport>(made: impl Future<Output = laravel::Result<T>> + Send + 'static) -> MadeTransport {
    Box::pin(async move { Ok(Arc::new(made.await?) as Arc<dyn AnyStreamTransport>) })
}

#[doc(hidden)]
pub fn __publisher<T: Publisher>(made: impl Future<Output = laravel::Result<T>> + Send + 'static) -> MadePublisher {
    Box::pin(async move { Ok(Arc::new(made.await?) as Arc<dyn AnyPublisher>) })
}

#[doc(hidden)]
pub fn __consumer<T: Consumer>(made: impl Future<Output = laravel::Result<T>> + Send + 'static) -> MadeConsumer {
    Box::pin(async move { Ok(Arc::new(made.await?) as Arc<dyn AnyConsumer>) })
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
    __Publisher { name: "direct", enabled: __always, make: |_| __publisher(async { Ok(DirectPublisher) }) }
}

inventory::submit! {
    __Consumer { name: "direct", enabled: __always, make: |_| __consumer(async { Ok(Direct) }) }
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

fn consumers() -> &'static HashMap<&'static str, &'static __Consumer> {
    static INDEX: LazyLock<HashMap<&'static str, &'static __Consumer>> =
        LazyLock::new(|| inventory::iter::<__Consumer>().map(|driver| (driver.name, driver)).collect());

    &INDEX
}

pub(crate) fn has_transport(config: &Config, name: &str) -> bool {
    transports().get(name).is_some_and(|driver| (driver.enabled)(config))
}

pub(crate) fn has_publisher(config: &Config, name: &str) -> bool {
    publishers().get(name).is_some_and(|driver| (driver.enabled)(config))
}

pub(crate) fn has_consumer(config: &Config, name: &str) -> bool {
    consumers().get(name).is_some_and(|driver| (driver.enabled)(config))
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

pub(crate) async fn resolve_consumer(app: Container, name: &str) -> laravel::Result<Arc<dyn AnyConsumer>> {
    let driver = consumers()
        .get(name)
        .filter(|driver| (driver.enabled)(app.config()))
        .ok_or_else(|| laravel::Error::msg(format!("unknown stream consumer: {name}")))?;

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

// declares a stream consumer of a library, found by its name in EVENT_STREAM_CONSUMER_DRIVER
#[macro_export]
macro_rules! stream_consumer {
    (name: $name:expr, enabled: $enabled:expr, make: $make:expr $(,)?) => {
        $crate::__private::inventory::submit! {
            $crate::stream::__Consumer {
                name: $name,
                enabled: $enabled,
                make: |app| $crate::stream::__consumer(($make)(app)),
            }
        }
    };
}
