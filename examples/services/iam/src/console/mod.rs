use laravel::schedule::{self, Schedule};

#[schedule::tasks]
fn stream_maintenance(schedule: &mut Schedule) {
    // For handlers using defer.
    schedule.command("stream:flush-failures --hours=168").daily();
    // Run in iam only; analytics and notifications read the default stream.
    // Keep seven days available for stream:replay.
    schedule
        .command("stream:trim --hours=168 --services=analytics,notifications")
        .daily();
}
