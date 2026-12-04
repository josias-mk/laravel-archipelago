use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use laravel::time::ZonedDateTime;

// Puts a service aside after `failures` failed calls in a row: calls to it fail at once for
// `open`, then one call is let through to try it again...
pub(crate) struct Breaker {
    failures: u32,
    open: Duration,
    services: Mutex<HashMap<String, State>>,
}

#[derive(Default)]
struct State {
    failures: u32,
    open_until: Option<ZonedDateTime>,
    trying: bool,
}

impl Breaker {
    pub(crate) fn new(failures: u32, open: Duration) -> Self {
        Self {
            failures: failures.max(1),
            open,
            services: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn is_open(&self, service: &str) -> bool {
        let mut services = self.services.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(state) = services.get_mut(service) else {
            return false;
        };
        if state.trying {
            return true;
        }
        let Some(open_until) = &state.open_until else {
            return false;
        };
        if laravel::now() < *open_until {
            return true;
        }

        state.open_until = None;
        state.trying = true;

        false
    }

    pub(crate) fn failed(&self, service: &str) {
        let mut services = self.services.lock().unwrap_or_else(PoisonError::into_inner);
        let state = services.entry(service.to_owned()).or_default();
        state.failures += 1;
        if state.trying || state.failures >= self.failures {
            state.failures = 0;
            state.trying = false;
            state.open_until = laravel::now().checked_add(self.open).ok();
        }
    }

    pub(crate) fn succeeded(&self, service: &str) {
        self.services
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(service);
    }
}
