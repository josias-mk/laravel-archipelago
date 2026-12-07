use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::config::Section;
use laravel::console::{Console, command};
use laravel::storage::{self, Bytes, Disk};
use laravel::stream::{BoxStream, TryStreamExt};
use laravel::time::Timestamp;

use crate::Archipelago;
use crate::console::skip::position;
use crate::stream::drivers::AnyStreamTransport;
use crate::stream::handling;
use crate::stream::{Envelope, Position, Pulled, Range, send};
use crate::sync::lock;

// what `--since`, `--until`, `--where` and `--emitter` keep
#[derive(Clone)]
struct Filter {
    since: Option<Position>,
    until: Option<Position>,
    name: Option<String>,
    emitter: Option<String>,
}

impl Filter {
    fn new(
        since: Option<&str>,
        until: Option<&str>,
        condition: Option<&str>,
        emitter: Option<String>,
    ) -> laravel::Result<Self> {
        let name = condition
            .map(|condition| match condition.split_once('=') {
                Some(("name", name)) => Ok(name.to_owned()),
                _ => Err(laravel::Error::msg(format!(
                    "--where takes an event name, as in --where=name=iam.user.registered; `{condition}` isn't one"
                ))),
            })
            .transpose()?;

        Ok(Self {
            since: since.map(position).transpose()?,
            until: until.map(position).transpose()?,
            name,
            emitter,
        })
    }

    fn keeps(&self, envelope: &Envelope) -> bool {
        self.name.as_ref().is_none_or(|name| &envelope.name == name)
            && self.emitter.as_ref().is_none_or(|emitter| &envelope.emitter == emitter)
    }

    // an archive keeps no position of the stream: only dates choose in it
    fn keeps_archived(&self, envelope: &Envelope) -> laravel::Result<bool> {
        let at = |bound: &Option<Position>, after: bool| match bound {
            None => Ok(true),
            Some(Position::At(at)) => Ok(if after { envelope.emitted_at >= *at } else { envelope.emitted_at <= *at }),
            Some(Position::Entry(entry)) => Err(laravel::Error::msg(format!(
                "`{entry}` is a position of the stream, which an archive doesn't keep: give a date"
            ))),
        };

        Ok(self.keeps(envelope) && at(&self.since, true)? && at(&self.until, false)?)
    }
}

// the stream's slice, as the transport hands it over: one event at a time, oldest first
fn slice(transport: &Arc<dyn AnyStreamTransport>, stream: &str, filter: &Filter, acknowledged: bool) -> BoxStream<'static, laravel::Result<Pulled>> {
    transport.read(
        stream,
        Range {
            since: filter.since.clone(),
            until: filter.until.clone(),
            acknowledged,
            ..Range::default()
        },
    )
}

// the events of one stream leave together, in the archive's order
async fn send_by_stream(envelopes: &[Envelope]) -> laravel::Result<()> {
    for group in envelopes.chunk_by(|before, after| before.stream == after.stream) {
        send(group).await.into_result()?;
    }

    Ok(())
}

// `--services`: those that never read the stream yet
async fn unread(
    transport: &Arc<dyn AnyStreamTransport>,
    stream: &str,
    services: &[String],
) -> laravel::Result<Vec<String>> {
    let mut unread = Vec::new();
    for service in services {
        if transport.status(service, stream).await?.is_none() {
            unread.push(service.clone());
        }
    }

    Ok(unread)
}

fn disk(archipelago: &Archipelago) -> laravel::Result<Disk> {
    Ok(if archipelago.archive_disk.is_empty() {
        storage::default_disk()?
    } else {
        storage::disk(&archipelago.archive_disk)?
    })
}

/// Hand a slice of the stream to this service's handlers again; the service's position doesn't move.
#[command("stream:replay")]
pub async fn stream_replay(
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    /// From this date, such as "2026-12-02 09:00", or this entry of the stream.
    #[arg(long)]
    since: Option<String>,
    /// Up to this date, or this entry of the stream.
    #[arg(long)]
    until: Option<String>,
    /// Only the events with this name, as in `name=iam.user.registered`.
    #[arg(long = "where")]
    condition: Option<String>,
    archipelago: Section<Archipelago>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let filter = Filter::new(since.as_deref(), until.as_deref(), condition.as_deref(), None)?;
    let transport = handling::transport(&stream).await?;
    let service = archipelago.name.as_str();
    let kept_for = Duration::from(archipelago.consumer_handle_once_time);
    let (mut replayed, mut failed) = (0, 0);

    let mut events = slice(&transport, &stream, &filter, false);
    while let Some(event) = events.try_next().await? {
        let Some(envelope) = event.envelope.filter(|envelope| filter.keeps(envelope)) else {
            continue;
        };
        for handler in handling::handlers(&envelope) {
            let options = handler.options(&envelope);
            // a handler marked handle_once skips what it already did
            if options.handle_once && transport.was_handled(service, &envelope, handler.name()).await? {
                continue;
            }
            match handler.run(&envelope).await {
                Ok(()) if options.handle_once => {
                    transport.record_handled(service, &envelope, handler.name(), kept_for).await?;
                }
                Ok(()) => {}
                Err(error) => {
                    failed += 1;
                    laravel::report(error);
                }
            }
        }
        replayed += 1;
    }

    console.success(format!("{replayed} events replayed, {failed} handler failures."));

    Ok(u8::from(failed > 0))
}

/// Remove from the stream what every service reading it acknowledged, up to `--until` when given.
#[command("stream:trim")]
pub async fn stream_trim(
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    /// Up to this date, or this entry of the stream.
    #[arg(long)]
    until: Option<String>,
    /// Up to this many hours ago, as `--until` for a schedule: the date is read when the command runs.
    #[arg(long)]
    hours: Option<u32>,
    /// The services that read the stream, such as `analytics,notifications`: nothing goes while one never read it.
    #[arg(long, value_delimiter = ',')]
    services: Vec<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let until = match (until, hours) {
        (Some(_), Some(_)) => return Err(laravel::Error::msg("`--until` and `--hours` can't be given together")),
        (Some(until), None) => position(&until)?,
        (None, Some(hours)) => {
            let at = laravel::now().timestamp().as_millisecond() - i64::from(hours) * 3_600_000;
            Position::At(Timestamp::from_millisecond(at)?)
        }
        (None, None) => Position::At(laravel::now().timestamp()),
    };
    let transport = handling::transport(&stream).await?;
    let unread = unread(&transport, &stream, &services).await?;
    if !unread.is_empty() {
        console.error(format!("{} never read the {stream} stream: nothing trimmed.", unread.join(", ")));
        return Ok(1);
    }
    let trimmed = transport.trim(&stream, &until).await?;
    console.success(format!("{trimmed} events trimmed from the {stream} stream."));

    Ok(0)
}

/// Copy the stream into an archive on the archive disk, one envelope per line.
#[command("stream:export")]
#[allow(clippy::too_many_arguments)]
pub async fn stream_export(
    /// The archive's path on the disk, such as `events.jsonl`.
    path: String,
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    /// From this date, or this entry of the stream.
    #[arg(long)]
    since: Option<String>,
    /// Up to this date, or this entry of the stream.
    #[arg(long)]
    until: Option<String>,
    /// Only the events with this name, as in `name=iam.user.registered`.
    #[arg(long = "where")]
    condition: Option<String>,
    /// Only the events this service emitted.
    #[arg(long)]
    emitter: Option<String>,
    /// Only what every service acknowledged; with --until, the export stops at the older of the two.
    #[arg(long)]
    acknowledged: bool,
    /// Then remove from the stream what was exported, up to the last event read.
    #[arg(long)]
    trim: bool,
    /// With --trim: the services that read the stream, as for `stream:trim`.
    #[arg(long, value_delimiter = ',')]
    services: Vec<String>,
    archipelago: Section<Archipelago>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let filter = Filter::new(since.as_deref(), until.as_deref(), condition.as_deref(), emitter)?;
    if trim && (filter.since.is_some() || filter.name.is_some() || filter.emitter.is_some()) {
        return Err(laravel::Error::msg(
            "--trim removes everything up to the end of the export: leave --since, --where and --emitter out",
        ));
    }
    let transport = handling::transport(&stream).await?;
    if trim {
        let unread = unread(&transport, &stream, &services).await?;
        if !unread.is_empty() {
            console.error(format!("{} never read the {stream} stream: nothing exported.", unread.join(", ")));
            return Ok(1);
        }
    }

    // each event goes to the disk as soon as the transport hands it over
    let exported = Arc::new(AtomicUsize::new(0));
    let last = Arc::new(Mutex::new(None::<String>));
    let (count, end) = (Arc::clone(&exported), Arc::clone(&last));
    let lines = slice(&transport, &stream, &filter, acknowledged).try_filter_map(move |event| {
        *lock(&end) = Some(event.position.clone());
        let line = event
            .envelope
            .filter(|envelope| filter.keeps(envelope))
            .map(|envelope| -> laravel::Result<Bytes> {
                let mut line = serde_json::to_vec(&envelope)?;
                line.push(b'\n');
                count.fetch_add(1, Ordering::Relaxed);
                Ok(Bytes::from(line))
            })
            .transpose();

        async move { line }
    });
    disk(&archipelago)?.write_stream(&path, lines).await?;
    let exported = exported.load(Ordering::Relaxed);
    console.success(format!("{exported} events exported to {path}."));
    let last = lock(&last).take();
    if let (true, Some(last)) = (trim, last) {
        let trimmed = transport.trim(&stream, &Position::Entry(last)).await?;
        console.success(format!("{trimmed} events trimmed from the {stream} stream."));
    }

    Ok(0)
}

/// Put an archive back in its streams: every service receives its events again.
#[command("stream:import")]
pub async fn stream_import(
    /// The archive's path on the disk, such as `events.jsonl`.
    path: String,
    /// From this date.
    #[arg(long)]
    since: Option<String>,
    /// Up to this date.
    #[arg(long)]
    until: Option<String>,
    /// Only the events with this name, as in `name=iam.user.registered`.
    #[arg(long = "where")]
    condition: Option<String>,
    /// Only the events this service emitted.
    #[arg(long)]
    emitter: Option<String>,
    archipelago: Section<Archipelago>,
    console: &mut Console,
) -> laravel::Result<()> {
    let filter = Filter::new(since.as_deref(), until.as_deref(), condition.as_deref(), emitter)?;
    // the archive is read as the disk hands it over; the lines a piece completes are sent before the next piece
    let mut file = disk(&archipelago)?.read_stream(&path).await?.stream;
    let (mut rest, mut imported) = (Vec::new(), 0);
    loop {
        let piece = file.try_next().await?;
        let mut lines = Vec::new();
        match &piece {
            Some(piece) => {
                rest.extend_from_slice(piece);
                while let Some(end) = rest.iter().position(|byte| *byte == b'\n') {
                    lines.push(rest.drain(..=end).collect::<Vec<u8>>());
                }
            }
            // the last line may have no line break
            None => lines.push(std::mem::take(&mut rest)),
        }

        let mut envelopes = Vec::new();
        for line in lines.iter().filter(|line| !line.iter().all(u8::is_ascii_whitespace)) {
            let envelope: Envelope = serde_json::from_slice(line)?;
            if filter.keeps_archived(&envelope)? {
                envelopes.push(envelope);
            }
        }
        send_by_stream(&envelopes).await?;
        imported += envelopes.len();
        if piece.is_none() {
            break;
        }
    }
    console.success(format!("{imported} events imported from {path}."));

    Ok(())
}
