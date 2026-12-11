use laravel::config::{Config, Env};
use laravel::testing::prelude::*;
use laravel_archipelago::stream::{Envelope, Event, stream_handler};
use laravel_archipelago::testing::streams;
use laravel_archipelago::{Archipelago, ArchipelagoServiceProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use serde::{Deserialize, Serialize};
use tracing::Instrument;

// Ada's registration, announced by iam and handled by notifications
#[derive(Debug, Clone, Event, Serialize, Deserialize)]
#[event(name = "iam.user.registered")]
pub struct UserRegistered {
    pub user_id: i64,
}

#[stream_handler]
pub async fn send_welcome(_event: UserRegistered) -> laravel::Result<()> {
    Ok(())
}

fn service(name: &str, provider: SdkTracerProvider) -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", name),
            ("DATABASE_URL", "sqlite::memory:"),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
        ])
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
        })
        .with_config(|config: &mut Config, _env: &Env| {
            config.section_mut::<Archipelago>().discover(env!("CARGO_CRATE_NAME"));
        })
        .with_logging(move |logging, _| {
            logging.tracer_provider(provider);
        })
        .create()
}

// Laravel Rust's own tracing, captured in memory: a W3C trace that the package doesn't read fails here, as when
// Laravel moves to another OpenTelemetry version than the package's
#[tokio::test]
async fn the_welcome_mail_of_ada_joins_the_trace_of_her_registration() -> laravel::Result<()> {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone()).build();
    let iam = service("iam", provider.clone());
    let _logging = iam.init_logging()?;
    let notifications = service("notifications", provider.clone());

    let envelope = iam
        .scope(async || -> laravel::Result<Envelope> {
            let streams = streams::fake().await;
            UserRegistered { user_id: 42 }.emit().await?;

            Ok(streams.envelopes().remove(0))
        })
        .instrument(tracing::info_span!("registration"))
        .await?;
    notifications.scope(async || streams::receive(&envelope).await).await?;

    let spans = exporter.get_finished_spans()?;
    let registration = spans.iter().find(|span| span.name == "registration").expect("the registration span");
    let event = spans.iter().find(|span| span.name == "event").expect("the event span");
    let trace_id = registration.span_context.trace_id();

    let traceparent = envelope.headers.get("traceparent").expect("the envelope carries the trace");
    assert!(traceparent.contains(&trace_id.to_string()), "{traceparent}");
    assert_eq!(event.span_context.trace_id(), trace_id);

    Ok(())
}
