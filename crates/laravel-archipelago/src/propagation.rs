use std::collections::{BTreeMap, HashMap};

use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::TraceContextExt;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use serde_json::Value;
use tracing_opentelemetry::OpenTelemetrySpanExt;

const CONTEXT_PREFIX: &str = "context.";

// The values written with `laravel::context::add`, as the headers a call or an event carries.
pub(crate) fn context_headers() -> impl Iterator<Item = (String, String)> {
    laravel::context::all()
        .into_iter()
        .map(|(key, value)| (format!("{CONTEXT_PREFIX}{key}"), value.to_string()))
}

// Puts back into the context the values a call or an event carried.
pub(crate) fn restore_context(headers: &BTreeMap<String, String>) {
    for (key, value) in headers {
        if let Some(key) = key.strip_prefix(CONTEXT_PREFIX)
            && let Ok(value) = serde_json::from_str::<Value>(value)
        {
            laravel::context::add(key, value);
        }
    }
}

// The current trace as W3C `traceparent` and `tracestate`, as Laravel gives a queued job; empty when Laravel Rust
// doesn't trace.
pub(crate) fn trace_headers() -> BTreeMap<String, String> {
    let mut headers = HashMap::new();
    TraceContextPropagator::new().inject_context(&tracing::Span::current().context(), &mut headers);

    headers.into_iter().filter(|(_, value)| !value.is_empty()).collect()
}

// Makes `span` part of the trace the headers carry, as Laravel's `continue_trace` does for a web request.
#[doc(hidden)]
pub fn continue_trace<'a>(span: &tracing::Span, headers: impl IntoIterator<Item = (&'a str, &'a str)>) {
    let carrier: HashMap<String, String> = headers
        .into_iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
        .collect();
    let parent = TraceContextPropagator::new().extract(&carrier);
    if parent.span().span_context().is_valid() {
        let _ = span.set_parent(parent);
    }
}
