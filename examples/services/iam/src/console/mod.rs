use laravel::schedule::{self, Schedule};

#[schedule::tasks]
fn stream_maintenance(schedule: &mut Schedule) {
    // avec des handlers en defer
    schedule.command("stream:flush-failures --hours=168").daily();
    // dans un seul service : iam ; analytics et notifications lisent le flux default.
    // garde 7 jours pour stream:replay
    schedule
        .command("stream:trim --hours=168 --services=analytics,notifications")
        .daily();
}
