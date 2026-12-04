use std::collections::BTreeMap;
use std::time::Duration;

use laravel::prelude::*;
use laravel_microservice::Microservice;
use laravel_microservice::rpc::{self, Call};
use serde::Deserialize;
use serde_json::Value;

use crate::config::RpcHttp;
use crate::signature::verify;

#[derive(Deserialize)]
pub struct Address {
    version: u32,
    message: String,
}

pub async fn receive(Params(address): Params<Address>, request: Request) -> laravel::Result<Response> {
    let config = laravel::config();
    let http = config.section::<RpcHttp>();
    let body = request
        .content()
        .map(|body| String::from_utf8_lossy(body).into_owned())
        .unwrap_or_default();
    let timestamp = request.header("x-rpc-timestamp").unwrap_or_default();
    let context = request.header("x-rpc-context").unwrap_or("{}");
    let signature = request.header("x-rpc-signature").unwrap_or_default();

    if !is_recent(timestamp, Duration::from(http.signature_ttl))
        || !verify(&http.secret, timestamp, request.path(), &body, context, signature)
    {
        return Err(laravel::abort(403));
    }

    let mut payload: Value =
        serde_json::from_str(&body).map_err(|error| laravel::abort_with(400, error.to_string()))?;
    let call = Call {
        host: String::new(),
        service: config.section::<Microservice>().name.clone(),
        message: address.message,
        version: address.version,
        payload: payload["payload"].take(),
        headers: serde_json::from_str::<BTreeMap<String, String>>(context)
            .map_err(|error| laravel::abort_with(400, error.to_string()))?,
    };

    Ok(match rpc::answer(call).await? {
        Some(answer) => Json(answer).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    })
}

fn is_recent(timestamp: &str, ttl: Duration) -> bool {
    let Ok(timestamp) = timestamp.parse::<i64>() else {
        return false;
    };
    let age = laravel::now().timestamp().as_second().abs_diff(timestamp);

    age <= ttl.as_secs()
}
