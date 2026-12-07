use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use laravel::stream::{BoxStream, StreamExt, try_stream};
use tokio::sync::Notify;

use crate::stream::{
    Envelope, Failure, Hold, Position, Published, Pulled, Range, Reader, StreamStatus, StreamTransport,
};
use crate::sync::lock;

// in the process, for tests: one application, so every event is read once, whichever service reads it; an event
// stays until it's acknowledged, so a failing one comes back first
#[derive(Default)]
pub(crate) struct Memory {
    state: Arc<Mutex<State>>,
    // wakes a pull that found nothing, as soon as an event is published or a failure sent back
    arrived: Notify,
}

#[derive(Default)]
struct State {
    next: u64,
    // every event published, until `trim` removes those acknowledged
    streams: HashMap<String, VecDeque<Kept>>,
    // by service and stream
    retries: HashMap<(String, String), VecDeque<(u64, Failure)>>,
    // by service, stream, event and handler: the time of the last failure, then the failure
    failures: BTreeMap<(String, String, String), (i64, Failure)>,
    handled: HashMap<String, Instant>,
}

impl State {
    fn position(&mut self) -> u64 {
        self.next += 1;

        self.next
    }

    fn waiting<'a>(&'a self, stream: &str) -> impl Iterator<Item = &'a Kept> + 'a {
        self.streams.get(stream).into_iter().flatten().filter(|kept| !kept.acknowledged)
    }
}

struct Kept {
    position: u64,
    envelope: Envelope,
    acknowledged: bool,
}

// a date compares with the event's emission, an entry with its position
fn within(kept: &Kept, range: &Range) -> bool {
    let after = range
        .after
        .as_deref()
        .is_none_or(|after| after.parse::<u64>().is_ok_and(|after| kept.position > after));
    let since = range.since.as_ref().is_none_or(|since| match since {
        Position::At(at) => kept.envelope.emitted_at >= *at,
        Position::Entry(entry) => entry.parse::<u64>().is_ok_and(|entry| kept.position >= entry),
    });
    let until = range.until.as_ref().is_none_or(|until| match until {
        Position::At(at) => kept.envelope.emitted_at <= *at,
        Position::Entry(entry) => entry.parse::<u64>().is_ok_and(|entry| kept.position <= entry),
    });

    after && since && until
}

fn failure_key(service: &str, failure: &Failure) -> (String, String, String) {
    (
        service.to_owned(),
        failure.envelope.stream.clone(),
        format!("{}:{}", failure.envelope.id, failure.handler_name),
    )
}

fn handled_key(service: &str, envelope: &Envelope, handler: &str) -> String {
    format!("{}:{service}:{}:{handler}", envelope.stream, envelope.id)
}

const RETRY: &str = "retry:";

impl StreamTransport for Memory {
    async fn publish(&self, envelopes: &[Envelope]) -> Published {
        let mut state = lock(&self.state);
        for envelope in envelopes {
            let position = state.position();
            state.streams.entry(envelope.stream.clone()).or_default().push_back(Kept {
                position,
                envelope: envelope.clone(),
                acknowledged: false,
            });
        }
        self.arrived.notify_waiters();

        Published {
            positions: vec![None; envelopes.len()],
            error: None,
        }
    }

    async fn pull(&self, reader: &Reader) -> laravel::Result<Vec<Pulled>> {
        // listening before looking: an event published in between still wakes this pull
        let mut arrived = std::pin::pin!(self.arrived.notified());
        arrived.as_mut().enable();
        let pulled: Vec<Pulled> = {
            let state = lock(&self.state);
            let batch = reader.pull_size() as usize;
            let retries = state
                .retries
                .get(&(reader.service().to_owned(), reader.stream().to_owned()))
                .into_iter()
                .flatten()
                .map(|(position, failure)| Pulled {
                    stream: reader.stream().to_owned(),
                    position: format!("{RETRY}{position}"),
                    envelope: Some(failure.envelope.clone()),
                    retry: Some(failure.clone()),
                });
            let events = state.waiting(reader.stream()).map(|kept| Pulled {
                stream: reader.stream().to_owned(),
                position: kept.position.to_string(),
                envelope: Some(kept.envelope.clone()),
                retry: None,
            });

            events.chain(retries).take(batch).collect()
        };
        // EVENT_STREAM_CONSUMER_WAIT_TIME at most, as the Redis transport's blocking read
        if pulled.is_empty() {
            tokio::select! {
                () = arrived => {}
                () = reader.pause(reader.wait_time()) => {}
            }
        }

        Ok(pulled)
    }

    async fn renew(&self, _reader: &Reader, pulled: &[Pulled]) -> laravel::Result<Vec<Hold>> {
        Ok(vec![Hold::Held; pulled.len()])
    }

    async fn acknowledge(&self, reader: &Reader, pulled: &Pulled) -> laravel::Result<Hold> {
        let mut state = lock(&self.state);
        if let Some(position) = pulled.position.strip_prefix(RETRY) {
            if let Some(retries) = state
                .retries
                .get_mut(&(reader.service().to_owned(), pulled.stream.clone()))
            {
                retries.retain(|(kept, _)| kept.to_string() != position);
            }
        } else if let Some(events) = state.streams.get_mut(&pulled.stream) {
            for kept in events.iter_mut().filter(|kept| kept.position.to_string() == pulled.position) {
                kept.acknowledged = true;
            }
        }

        Ok(Hold::Held)
    }

    async fn release(&self, _reader: &Reader, _pulled: &Pulled) -> laravel::Result<Hold> {
        Ok(Hold::Held)
    }

    // one process by construction
    fn keeps_a_single_reader(&self) -> bool {
        true
    }

    async fn skip_oldest(&self, _service: &str, stream: &str) -> laravel::Result<Option<Envelope>> {
        let mut state = lock(&self.state);
        let oldest = state
            .streams
            .get_mut(stream)
            .and_then(|events| events.iter_mut().find(|kept| !kept.acknowledged));

        Ok(oldest.map(|kept| {
            kept.acknowledged = true;
            kept.envelope.clone()
        }))
    }

    async fn status(&self, _service: &str, stream: &str) -> laravel::Result<Option<StreamStatus>> {
        let lag = lock(&self.state).waiting(stream).count();

        Ok(Some(StreamStatus {
            lag: Some(lag as u64),
            pending: 0,
            oldest_tries: None,
        }))
    }

    fn read(&self, stream: &str, range: Range) -> BoxStream<'static, laravel::Result<Pulled>> {
        let state = Arc::clone(&self.state);
        let stream = stream.to_owned();

        try_stream! {
            // one application reads the stream: what it acknowledged, up to its first event still waiting
            let confirmed = range.acknowledged.then(|| {
                lock(&state).streams.get(&stream).into_iter().flatten().take_while(|kept| kept.acknowledged).count()
            });
            let mut after = 0;
            loop {
                // the lock is taken for one event at a time, never across a yield
                let next = {
                    let state = lock(&state);
                    state
                        .streams
                        .get(&stream)
                        .into_iter()
                        .flatten()
                        .take(confirmed.unwrap_or(usize::MAX))
                        .find(|kept| kept.position > after && within(kept, &range))
                        .map(|kept| Pulled {
                            stream: stream.clone(),
                            position: kept.position.to_string(),
                            envelope: Some(kept.envelope.clone()),
                            retry: None,
                        })
                };
                let Some(next) = next else {
                    break;
                };
                after = next.position.parse().unwrap_or(u64::MAX);
                yield next;
            }
        }
        .boxed()
    }

    async fn trim(&self, stream: &str, until: &Position) -> laravel::Result<u64> {
        let mut state = lock(&self.state);
        let Some(events) = state.streams.get_mut(stream) else {
            return Ok(0);
        };
        let asked = Range { until: Some(until.clone()), ..Range::default() };
        let mut trimmed = 0;
        while events.front().is_some_and(|kept| kept.acknowledged && within(kept, &asked)) {
            events.pop_front();
            trimmed += 1;
        }

        Ok(trimmed)
    }

    async fn record_failure(&self, service: &str, failure: &Failure) -> laravel::Result<()> {
        let mut state = lock(&self.state);
        let score = failure.last_failed_at.as_millisecond();
        state
            .failures
            .entry(failure_key(service, failure))
            .and_modify(|(kept_score, kept)| {
                *kept_score = score;
                kept.failure_count += 1;
                kept.last_error.clone_from(&failure.last_error);
                kept.last_failed_at = failure.last_failed_at;
            })
            .or_insert_with(|| (score, failure.clone()));

        Ok(())
    }

    async fn failures(&self, service: &str, stream: &str) -> laravel::Result<Vec<Failure>> {
        let state = lock(&self.state);
        let mut failures: Vec<_> = state
            .failures
            .iter()
            .filter(|((kept_service, kept_stream, _), _)| kept_service == service && kept_stream == stream)
            .map(|(_, kept)| kept.clone())
            .collect();
        failures.sort_by_key(|(score, _)| std::cmp::Reverse(*score));

        Ok(failures.into_iter().map(|(_, failure)| failure).collect())
    }

    async fn forget_failure(&self, service: &str, failure: &Failure) -> laravel::Result<bool> {
        Ok(lock(&self.state)
            .failures
            .remove(&failure_key(service, failure))
            .is_some())
    }

    async fn retry_failure(&self, service: &str, failure: &Failure) -> laravel::Result<bool> {
        let mut state = lock(&self.state);
        let Some((_, kept)) = state.failures.remove(&failure_key(service, failure)) else {
            return Ok(false);
        };
        let position = state.position();
        state
            .retries
            .entry((service.to_owned(), kept.envelope.stream.clone()))
            .or_default()
            .push_back((position, kept));
        drop(state);
        self.arrived.notify_waiters();

        Ok(true)
    }

    async fn was_handled(&self, service: &str, envelope: &Envelope, handler: &str) -> laravel::Result<bool> {
        Ok(lock(&self.state)
            .handled
            .get(&handled_key(service, envelope, handler))
            .is_some_and(|until| *until > Instant::now()))
    }

    async fn record_handled(
        &self,
        service: &str,
        envelope: &Envelope,
        handler: &str,
        ttl: Duration,
    ) -> laravel::Result<()> {
        lock(&self.state)
            .handled
            .insert(handled_key(service, envelope, handler), Instant::now() + ttl);

        Ok(())
    }
}

// publishes nowhere and reads nothing, as Laravel Rust's `discard` queue, cache and broadcaster
pub(crate) struct Discard;

impl StreamTransport for Discard {
    async fn publish(&self, envelopes: &[Envelope]) -> Published {
        Published {
            positions: vec![None; envelopes.len()],
            error: None,
        }
    }

    async fn pull(&self, reader: &Reader) -> laravel::Result<Vec<Pulled>> {
        reader.pause(reader.wait_time()).await;

        Ok(Vec::new())
    }

    async fn renew(&self, _reader: &Reader, pulled: &[Pulled]) -> laravel::Result<Vec<Hold>> {
        Ok(vec![Hold::Held; pulled.len()])
    }

    async fn acknowledge(&self, _reader: &Reader, _pulled: &Pulled) -> laravel::Result<Hold> {
        Ok(Hold::Held)
    }

    async fn release(&self, _reader: &Reader, _pulled: &Pulled) -> laravel::Result<Hold> {
        Ok(Hold::Held)
    }
}
