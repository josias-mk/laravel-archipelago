use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use crate::stream::{Consumer, Envelope, StreamTransport};

// asked to stop, `memory` first hands over the events already waiting
#[derive(Default)]
pub(crate) struct Memory {
    envelopes: Mutex<VecDeque<Envelope>>,
}

impl StreamTransport for Memory {
    async fn publish(&self, envelope: &Envelope) -> laravel::Result<()> {
        self.envelopes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(envelope.clone());

        Ok(())
    }

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        loop {
            let next = self
                .envelopes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front();
            let Some(envelope) = next else {
                if consumer.stopping() {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            };

            if let Err(error) = consumer.deliver(&envelope).await {
                // not acknowledged: it comes back before the others
                self.envelopes
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push_front(envelope);

                return Err(error);
            }
        }
    }
}

pub(crate) struct Null;

impl StreamTransport for Null {
    async fn publish(&self, _envelope: &Envelope) -> laravel::Result<()> {
        Ok(())
    }

    async fn consume(&self, consumer: &Consumer) -> laravel::Result<()> {
        while !consumer.stopping() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        Ok(())
    }
}
