use std::sync::{Mutex, MutexGuard, PoisonError};

// a panic while the lock was held leaves the data as it was: the next user goes on with it
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
