use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::stream::{Consumer, Envelope, StreamStatus, StreamTransport};

const PAUSE: Duration = Duration::from_millis(10);

// asked to stop, `memory` first hands over the events already waiting; one that fails waits at the front
#[derive(Default)]
pub(crate) struct Memory {
    envelopes: Mutex<VecDeque<Envelope>>,
}

impl Memory {
    fn envelopes(&self) -> MutexGuard<'_, VecDeque<Envelope>> {
        self.envelopes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl StreamTransport for Memory {
    async fn publish(&self, envelope: &Envelope) -> laravel::Result<()> {
        self.envelopes().push_back(envelope.clone());

        Ok(())
    }

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        loop {
            let next = self.envelopes().front().cloned();
            let Some(envelope) = next else {
                if consumer.stopping() {
                    return Ok(());
                }
                tokio::time::sleep(PAUSE).await;
                continue;
            };

            match consumer.deliver(&envelope).await {
                Ok(()) => {
                    self.envelopes().pop_front();
                }
                Err(error) => {
                    laravel::report(error);
                    if consumer.stopping() {
                        return Ok(());
                    }
                    tokio::time::sleep(PAUSE).await;
                }
            }
        }
    }

    // one process by construction
    fn keeps_a_single_reader(&self) -> bool {
        true
    }

    async fn skip_oldest(&self, _consumer: &str) -> laravel::Result<Option<Envelope>> {
        Ok(self.envelopes().pop_front())
    }

    async fn status(&self, _consumer: &str) -> laravel::Result<Option<StreamStatus>> {
        Ok(Some(StreamStatus {
            lag: Some(self.envelopes().len() as u64),
            pending: 0,
            oldest_tries: None,
        }))
    }
}

pub(crate) struct Null;

impl StreamTransport for Null {
    async fn publish(&self, _envelope: &Envelope) -> laravel::Result<()> {
        Ok(())
    }

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        while !consumer.stopping() {
            tokio::time::sleep(PAUSE).await;
        }

        Ok(())
    }
}
