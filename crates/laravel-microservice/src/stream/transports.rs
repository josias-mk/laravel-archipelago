use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use crate::stream::{Consumer, Envelope, Published, StreamStatus, StreamTransport};
use crate::sync::lock;

const PAUSE: Duration = Duration::from_millis(10);

// asked to stop, `memory` first hands over the events already waiting; one that fails waits at the front
#[derive(Default)]
pub(crate) struct Memory {
    envelopes: Mutex<VecDeque<Envelope>>,
}

impl StreamTransport for Memory {
    async fn publish(&self, envelopes: &[Envelope]) -> Published {
        lock(&self.envelopes).extend(envelopes.iter().cloned());

        Published {
            positions: vec![None; envelopes.len()],
            error: None,
        }
    }

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        loop {
            let next = lock(&self.envelopes).front().cloned();
            let Some(envelope) = next else {
                if consumer.stopping() {
                    return Ok(());
                }
                consumer.pause(PAUSE).await;
                continue;
            };

            match consumer.deliver(&envelope).await {
                Ok(()) => {
                    lock(&self.envelopes).pop_front();
                }
                Err(error) => {
                    laravel::report(error);
                    if consumer.stopping() {
                        return Ok(());
                    }
                    consumer.pause(PAUSE).await;
                }
            }
        }
    }

    // one process by construction
    fn keeps_a_single_reader(&self) -> bool {
        true
    }

    async fn skip_oldest(&self, _consumer: &str) -> laravel::Result<Option<Envelope>> {
        Ok(lock(&self.envelopes).pop_front())
    }

    async fn status(&self, _consumer: &str) -> laravel::Result<Option<StreamStatus>> {
        Ok(Some(StreamStatus {
            lag: Some(lock(&self.envelopes).len() as u64),
            pending: 0,
            oldest_tries: None,
        }))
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

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        while !consumer.stopping() {
            consumer.pause(Duration::MAX).await;
        }

        Ok(())
    }
}
