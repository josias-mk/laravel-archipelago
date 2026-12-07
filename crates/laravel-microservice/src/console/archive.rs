use std::sync::Arc;

use laravel::config::Section;
use laravel::console::{Console, command};
use laravel::storage::{self, Disk};

use crate::Microservice;
use crate::console::skip::position;
use crate::stream::direct::HANDLED_FOR;
use crate::stream::drivers::AnyStreamTransport;
use crate::stream::handling;
use crate::stream::{Envelope, Position, Range, send};

const PAGE: u32 = 500;

// what `--since`, `--until`, `--where` and `--emitter` keep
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

// the stream's slice, read page after page, oldest first
async fn slice(
    transport: &Arc<dyn AnyStreamTransport>,
    stream: &str,
    filter: &Filter,
    until: Option<Position>,
) -> laravel::Result<Vec<Envelope>> {
    let mut range = Range {
        after: None,
        since: filter.since.clone(),
        until: until.or_else(|| filter.until.clone()),
        count: PAGE,
    };
    let mut envelopes = Vec::new();
    loop {
        let page = transport.read(stream, &range).await?;
        let Some(last) = page.last() else {
            return Ok(envelopes);
        };
        range.after = Some(last.position.clone());
        let full = page.len() == PAGE as usize;
        envelopes.extend(
            page.into_iter()
                .filter_map(|event| event.envelope)
                .filter(|envelope| filter.keeps(envelope)),
        );
        if !full {
            return Ok(envelopes);
        }
    }
}

fn disk(microservice: &Microservice) -> laravel::Result<Disk> {
    Ok(if microservice.archive_disk.is_empty() {
        storage::default_disk()?
    } else {
        storage::disk(&microservice.archive_disk)?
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
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let filter = Filter::new(since.as_deref(), until.as_deref(), condition.as_deref(), None)?;
    let transport = handling::transport(&stream).await?;
    let service = microservice.name.as_str();
    let (mut replayed, mut failed) = (0, 0);

    for envelope in slice(&transport, &stream, &filter, None).await? {
        for handler in handling::handlers(&envelope) {
            let options = handler.options(&envelope);
            // a handler marked handle_once skips what it already did
            if options.handle_once && transport.was_handled(service, &envelope, handler.name()).await? {
                continue;
            }
            match handler.run(&envelope).await {
                Ok(()) if options.handle_once => {
                    transport.record_handled(service, &envelope, handler.name(), HANDLED_FOR).await?;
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

/// Remove from the stream what every service reading it acknowledged.
#[command("stream:trim")]
pub async fn stream_trim(
    /// The stream, `default` when left out.
    #[arg(long)]
    stream: Option<String>,
    console: &mut Console,
) -> laravel::Result<()> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let trimmed = handling::transport(&stream).await?.trim(&stream).await?;
    console.success(format!("{trimmed} events trimmed from the {stream} stream."));

    Ok(())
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
    /// Stop at what every service acknowledged.
    #[arg(long)]
    acknowledged: bool,
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<()> {
    let stream = stream.unwrap_or_else(|| "default".to_owned());
    let filter = Filter::new(since.as_deref(), until.as_deref(), condition.as_deref(), emitter)?;
    let transport = handling::transport(&stream).await?;
    let until = if acknowledged {
        if filter.until.is_some() {
            return Err(laravel::Error::msg("--acknowledged already sets where the export stops: leave --until out"));
        }
        match transport.confirmed_until(&stream).await? {
            Some(confirmed) => Some(Position::Entry(confirmed)),
            None => {
                console.info("No service acknowledged anything yet: nothing to export.");
                return Ok(());
            }
        }
    } else {
        None
    };

    let envelopes = slice(&transport, &stream, &filter, until).await?;
    let exported = envelopes.len();
    let mut lines = String::new();
    for envelope in envelopes {
        lines.push_str(&serde_json::to_string(&envelope)?);
        lines.push('\n');
    }
    disk(&microservice)?.put(&path, lines).await?;
    console.success(format!("{exported} events exported to {path}."));

    Ok(())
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
    microservice: Section<Microservice>,
    console: &mut Console,
) -> laravel::Result<()> {
    let filter = Filter::new(since.as_deref(), until.as_deref(), condition.as_deref(), emitter)?;
    let archive = disk(&microservice)?.get(&path).await?;
    let mut envelopes = Vec::new();
    for line in String::from_utf8_lossy(&archive).lines().filter(|line| !line.trim().is_empty()) {
        let envelope: Envelope = serde_json::from_str(line)?;
        if filter.keeps_archived(&envelope)? {
            envelopes.push(envelope);
        }
    }

    // the events of one stream leave together, in the archive's order
    for batch in envelopes.chunk_by(|before, after| before.stream == after.stream) {
        for page in batch.chunks(PAGE as usize) {
            send(page).await.into_result()?;
        }
    }
    console.success(format!("{} events imported from {path}.", envelopes.len()));

    Ok(())
}
