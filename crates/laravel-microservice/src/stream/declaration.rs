use laravel::time::ExactDuration;

use crate::stream::OnHandleFailure;
use crate::wait::Backoff;

// a stream the service declares in its configuration file, with its transport and the failure options of its
// handlers: `microservice.stream("shadows", Stream::driver("redis").tries(3))`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stream {
    pub(crate) driver: String,
    pub(crate) tries: Option<u32>,
    pub(crate) backoff: Option<Backoff>,
    pub(crate) on_failure: Option<OnHandleFailure>,
}

impl Stream {
    pub fn driver(name: impl Into<String>) -> Self {
        Self {
            driver: name.into(),
            tries: None,
            backoff: None,
            on_failure: None,
        }
    }

    // tries before `on_failure` applies; with `block`, it tries until the handler succeeds
    #[must_use]
    pub fn tries(mut self, tries: u32) -> Self {
        self.tries = Some(tries.max(1));

        self
    }

    // the waits between two tries, such as `[10.seconds(), 1.minutes()]`; the last one repeats
    #[must_use]
    pub fn backoff(mut self, waits: impl IntoIterator<Item = impl Into<ExactDuration>>) -> Self {
        self.backoff = Some(Backoff::new(waits.into_iter().map(|wait| wait.into().into())));

        self
    }

    #[must_use]
    pub fn on_failure(mut self, rule: OnHandleFailure) -> Self {
        self.on_failure = Some(rule);

        self
    }
}
