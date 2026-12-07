use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::Archipelago;
use crate::stream::drivers::AnyStreamTransport;
use crate::stream::handling::{self, Handler};
use crate::stream::streams::Streams;
use crate::stream::{Consumer, Envelope, Failure, Hold, OnHandleFailure, Pulled, Reader};

// handles each event as soon as it's pulled, then acknowledges it; the transport keeps it meanwhile, so nothing
// is lost, and `handle_once` keeps a handler from running again on an event that comes back
pub(crate) struct Direct;

impl Consumer for Direct {
    async fn consume(&self, reader: &Reader) -> laravel::Result<()> {
        let streams = laravel::resolve::<Streams>().await?;
        let transport = streams.transport(reader.stream()).await?;
        let mut errors = 0;

        while !reader.stopping() {
            let pulled = match transport.pull(reader).await {
                Ok(pulled) => pulled,
                Err(error) => {
                    laravel::report(error);
                    errors += 1;
                    reader.pause(reader.backoff_after(errors)).await;
                    continue;
                }
            };
            match handle_pulled(&transport, reader, &pulled).await {
                Ok(()) => errors = 0,
                Err(_) if reader.stopping() => {}
                Err(error) => {
                    laravel::report(error);
                    errors += 1;
                    reader.pause(reader.backoff_after(errors)).await;
                }
            }
        }

        transport.leave(reader).await
    }

    async fn failed(&self, stream: &str) -> laravel::Result<Vec<Failure>> {
        let service = laravel::config().section::<Archipelago>().name.clone();
        let transport = laravel::resolve::<Streams>().await?.transport(stream).await?;

        transport.failures(&service, stream).await
    }

    async fn retry(&self, failures: &[Failure]) -> laravel::Result<Vec<bool>> {
        let service = laravel::config().section::<Archipelago>().name.clone();
        let streams = laravel::resolve::<Streams>().await?;
        let mut retried = Vec::new();
        for failure in failures {
            let transport = streams.transport(&failure.envelope.stream).await?;
            retried.push(transport.retry_failure(&service, failure).await?);
        }

        Ok(retried)
    }

    async fn forget(&self, failures: &[Failure]) -> laravel::Result<u64> {
        let service = laravel::config().section::<Archipelago>().name.clone();
        let streams = laravel::resolve::<Streams>().await?;
        let mut forgotten = 0;
        for failure in failures {
            let transport = streams.transport(&failure.envelope.stream).await?;
            forgotten += u64::from(transport.forget_failure(&service, failure).await?);
        }

        Ok(forgotten)
    }
}

// in order: an event acknowledged before the next one is handled, so `block` keeps the next ones waiting
async fn handle_pulled(
    transport: &Arc<dyn AnyStreamTransport>,
    reader: &Reader,
    pulled: &[Pulled],
) -> laravel::Result<()> {
    let config = laravel::config();
    let archipelago = config.section::<Archipelago>();

    for (index, event) in pulled.iter().enumerate() {
        if reader.stopping() {
            return Ok(());
        }
        let handled = while_held(transport, reader, pulled[index..].to_vec(), async {
            let Some(envelope) = &event.envelope else {
                return Ok(());
            };
            handle(transport.as_ref(), archipelago, envelope, event.retry.as_ref(), Some(reader)).await
        })
        .await;
        match handled {
            // another process took the event over: what this one pulled after it went with it
            None => return Ok(()),
            Some(Err(error)) => return Err(error),
            Some(Ok(())) => {
                if transport.acknowledge(reader, event).await? == Hold::Lost {
                    return Ok(());
                }
            }
        }
    }

    Ok(())
}

// the work runs while a renewal tells the server, every heartbeat, that this process still holds the events; when
// it can't until less than a heartbeat is left of the takeover time, the work stops before another process may
// take them
async fn while_held<T>(
    transport: &Arc<dyn AnyStreamTransport>,
    reader: &Reader,
    held: Vec<Pulled>,
    work: impl Future<Output = T>,
) -> Option<T> {
    let lost = Arc::new(Notify::new());
    // stopped with the work, even when `stream:consume` is dropped in the middle
    let _renewing = AbortOnDrop(laravel::task::spawn({
        let (transport, reader, lost) = (Arc::clone(transport), reader.clone(), Arc::clone(&lost));
        async move {
            let every = reader.heartbeat_time();
            let give_up = reader.takeover_time().saturating_sub(every);
            let mut renewed = Instant::now();
            loop {
                tokio::time::sleep(every).await;
                match transport.renew(&reader, &held).await {
                    Ok(holds) if holds.first() == Some(&Hold::Lost) => break,
                    Ok(_) => renewed = Instant::now(),
                    Err(error) => {
                        laravel::report(error);
                        if renewed.elapsed() >= give_up {
                            break;
                        }
                    }
                }
            }
            lost.notify_one();
        }
    }));

    tokio::select! {
        done = work => Some(done),
        () = lost.notified() => None,
    }
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// `testing::streams::receive`: one delivery of the event, without a transport holding it
pub(crate) async fn receive(envelope: &Envelope) -> laravel::Result<()> {
    let config = laravel::config();
    let archipelago = config.section::<Archipelago>();
    let transport = laravel::resolve::<Streams>().await?.transport(&envelope.stream).await?;

    handle(transport.as_ref(), archipelago, envelope, None, None).await
}

// fails only when the event must come back: a handler in `block` that keeps failing, or a stop meanwhile; the
// service's interceptors run around it
async fn handle(
    transport: &dyn AnyStreamTransport,
    archipelago: &Archipelago,
    envelope: &Envelope,
    retry: Option<&Failure>,
    reader: Option<&Reader>,
) -> laravel::Result<()> {
    let work =
        || -> BoxFuture<'_, laravel::Result<()>> { Box::pin(handle_handlers(transport, archipelago, envelope, retry, reader)) };

    handling::receiving(envelope, &work).await
}

async fn handle_handlers(
    transport: &dyn AnyStreamTransport,
    archipelago: &Archipelago,
    envelope: &Envelope,
    retry: Option<&Failure>,
    reader: Option<&Reader>,
) -> laravel::Result<()> {
    let Some(retry) = retry else {
        for handler in handling::handlers(envelope) {
            run_handler(transport, archipelago, envelope, handler, None, reader).await?;
        }
        return Ok(());
    };

    match handling::handler(envelope, &retry.handler_name) {
        Some(handler) => run_handler(transport, archipelago, envelope, handler, Some(retry), reader).await,
        // renamed since `stream:retry-failures` checked it: kept again rather than lost
        None => {
            let error = laravel::Error::msg(format!(
                "{} has no handler named `{}` any more",
                archipelago.name, retry.handler_name
            ));
            transport
                .record_failure(&archipelago.name, &failed(envelope, &retry.handler_name, &error, Some(retry)))
                .await
        }
    }
}

// the handler's options first, then its stream's declaration, then the service's settings
async fn run_handler(
    transport: &dyn AnyStreamTransport,
    archipelago: &Archipelago,
    envelope: &Envelope,
    handler: Handler,
    retry: Option<&Failure>,
    reader: Option<&Reader>,
) -> laravel::Result<()> {
    let name = handler.name();
    let service = archipelago.name.as_str();
    let options = handler.options(envelope);
    let (tries, backoff, rule) = (options.tries(), options.backoff(), options.on_failure());

    if options.handle_once && transport.was_handled(service, envelope, name).await? {
        return Ok(());
    }

    let mut failures = 0;
    loop {
        let error = match handler.run(envelope).await {
            Ok(()) => {
                if options.handle_once {
                    let kept_for = Duration::from(archipelago.consumer_handle_once_time);
                    transport.record_handled(service, envelope, name, kept_for).await?;
                }
                return Ok(());
            }
            Err(error) => error,
        };
        failures += 1;

        match (rule, reader) {
            // `tries` doesn't count with `block`: the handler is tried until it succeeds
            (OnHandleFailure::Block, Some(reader)) => {
                laravel::report(error);
                reader.pause(backoff.wait_after(failures)).await;
                if reader.stopping() {
                    return Err(laravel::Error::msg("stream:consume stopped while a handler kept failing"));
                }
            }
            (OnHandleFailure::Block, None) => return Err(error),
            _ if failures < tries => match reader {
                Some(reader) => reader.pause(backoff.wait_after(failures)).await,
                None => tokio::time::sleep(backoff.wait_after(failures)).await,
            },
            (OnHandleFailure::Skip, _) => {
                laravel::report(error);
                return Ok(());
            }
            (OnHandleFailure::Defer, _) => {
                transport
                    .record_failure(service, &failed(envelope, name, &error, retry))
                    .await?;
                laravel::report(error);
                return Ok(());
            }
        }
    }
}

// a retried failure that fails again keeps counting from where it was
fn failed(envelope: &Envelope, handler: &str, error: &laravel::Error, retry: Option<&Failure>) -> Failure {
    let now = laravel::now().timestamp();

    Failure {
        envelope: envelope.clone(),
        handler_name: handler.to_owned(),
        last_error: format!("{error:#}"),
        failure_count: retry.map_or(1, |retry| retry.failure_count + 1),
        first_failed_at: retry.map_or(now, |retry| retry.first_failed_at),
        last_failed_at: now,
    }
}
