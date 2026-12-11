use std::collections::BTreeMap;
use std::time::Duration;

use laravel::axum::http::HeaderMap;
use laravel::prelude::*;
use laravel::time::Timestamp;
use laravel_archipelago::Archipelago;
use laravel_archipelago::rpc::{self, Call};
use serde_json::Value;

use crate::config::RpcHttp;
use crate::signature::verify;

// Only a response carrying it comes from an Archipelago receiver, not from a web server or a proxy.
pub(crate) const ANSWER_HEADER: &str = "x-rpc-answer";

pub async fn receive(
    version: u32,
    message: String,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> laravel::Result<Response> {
    let config = laravel::config();
    let http = config.section::<RpcHttp>();
    let body = String::from_utf8_lossy(body);
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let timestamp = header("x-rpc-timestamp").unwrap_or_default();
    let context = header("x-rpc-context").unwrap_or("{}");
    let signature = header("x-rpc-signature").unwrap_or_default();

    if !is_recent(timestamp, Duration::from(http.signature_ttl))
        || !verify(&http.secret, timestamp, path, &body, context, signature)
    {
        return Err(laravel::abort(403));
    }

    let mut payload: Value =
        serde_json::from_str(&body).map_err(|error| laravel::abort_with(400, error.to_string()))?;
    let call = Call {
        service: config.section::<Archipelago>().name.clone(),
        message,
        version,
        payload: payload["payload"].take(),
        headers: serde_json::from_str::<BTreeMap<String, String>>(context)
            .map_err(|error| laravel::abort_with(400, error.to_string()))?,
    };

    let response = match rpc::answer(call).await? {
        Some(answer) => Json(answer).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    };

    Ok(response.with_header(ANSWER_HEADER, "1"))
}

// signed less than RPC_HTTP_SIGNATURE_TTL ago, or that far ahead, for clocks a little apart
fn is_recent(timestamp: &str, ttl: Duration) -> bool {
    let Some(signed_at) = timestamp
        .parse::<i64>()
        .ok()
        .and_then(|seconds| Timestamp::from_second(seconds).ok())
    else {
        return false;
    };

    laravel::now().timestamp().duration_since(signed_at).unsigned_abs() <= ttl
}
