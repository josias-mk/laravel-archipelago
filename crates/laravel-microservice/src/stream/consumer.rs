use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::stream::Envelope;
use crate::stream::handlers::deliver;

pub struct Consumer {
    name: String,
    stopping: Arc<AtomicBool>,
}

impl Consumer {
    pub(crate) fn new(name: String, stopping: Arc<AtomicBool>) -> Self {
        Self { name, stopping }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    pub async fn deliver(&self, envelope: &Envelope) -> laravel::Result<()> {
        deliver(envelope).await
    }
}
