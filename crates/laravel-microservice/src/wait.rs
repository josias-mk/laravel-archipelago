use std::str::FromStr;
use std::time::Duration;

use laravel::console::Shutdown;

// the waits between two tries of what keeps failing, read from seconds such as `2,4,8,16,32,60`; the last one repeats
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backoff(Vec<Duration>);

impl Backoff {
    // no wait at all when the list is empty
    pub fn new(waits: impl IntoIterator<Item = Duration>) -> Self {
        Self(waits.into_iter().collect())
    }

    pub fn wait_after(&self, failures: u32) -> Duration {
        let index = usize::try_from(failures.saturating_sub(1)).unwrap_or(usize::MAX);

        self.0.get(index).or_else(|| self.0.last()).copied().unwrap_or_default()
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self([2, 4, 8, 16, 32, 60].map(Duration::from_secs).to_vec())
    }
}

impl FromStr for Backoff {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, String> {
        let waits = value
            .split(',')
            .map(|wait| wait.trim().parse::<u64>().map(Duration::from_secs))
            .collect::<Result<Vec<_>, _>>();

        match waits {
            Ok(waits) if !waits.is_empty() => Ok(Self(waits)),
            _ => Err("it takes seconds separated by commas, such as `2,4,8,16,32,60`".to_owned()),
        }
    }
}

// a server unreachable: 1 s, doubled at each error in a row, up to a minute, as `queue:work` waits
pub fn error_wait(errors: u32) -> Duration {
    Duration::from_secs(2u64.saturating_pow(errors.saturating_sub(1))).min(Duration::from_secs(60))
}

// ends as soon as the command is asked to stop
pub async fn pause(shutdown: &Shutdown, wait: Duration) {
    tokio::select! {
        () = shutdown.wait() => {}
        () = tokio::time::sleep(wait) => {}
    }
}
