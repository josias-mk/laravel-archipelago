use std::time::Duration;

use laravel::http::client::{self, Error as ClientError};
use laravel_microservice::rpc::{Call, RpcTransport, Unavailable};
use serde_json::{Value, json};

use crate::breaker::Breaker;
use crate::config::RpcHttp;
use crate::signature::sign;

pub struct HttpTransport {
    config: RpcHttp,
    breaker: Breaker,
}

impl HttpTransport {
    pub fn new(config: RpcHttp) -> Self {
        let breaker = Breaker::new(config.breaker_failures, Duration::from(config.breaker_open));

        Self { config, breaker }
    }
}

impl RpcTransport for HttpTransport {
    async fn invoke(&self, call: &Call) -> laravel::Result<Option<Value>> {
        if self.breaker.is_open(&call.service) {
            return Err(unavailable(call, "put aside after failed calls".to_owned()));
        }

        let path = self
            .config
            .path(&call.service, &call.version.to_string(), &call.message);
        let body = json!({ "payload": call.payload }).to_string();
        let context = serde_json::to_string(&call.headers)?;
        let timestamp = laravel::now().timestamp().as_second().to_string();
        let signature = sign(&self.config.secret, &timestamp, &path, &body, &context)?;

        let response = client::post(format!("{}{path}", call.host.trim_end_matches('/')))
            .accept_json()
            .header("x-rpc-timestamp", timestamp)
            .header("x-rpc-context", context)
            .header("x-rpc-signature", signature)
            .body(body, "application/json")
            .timeout(self.config.timeout)
            .await;

        let response = match response {
            Ok(response) => response,
            Err(ClientError::Connection(error)) => {
                self.breaker.failed(&call.service);

                return Err(unavailable(call, error.to_string()));
            }
            Err(error) => {
                self.breaker.failed(&call.service);

                return Err(error.into());
            }
        };

        if response.server_error() {
            self.breaker.failed(&call.service);
        } else {
            self.breaker.succeeded(&call.service);
        }

        if response.status() == 404 {
            return Ok(None);
        }
        if !response.successful() {
            return Err(laravel::Error::msg(format!(
                "{} answered {} to {} with {}: {}",
                call.service,
                call.message,
                path,
                response.status(),
                response.text()
            )));
        }

        Ok(Some(response.json()?))
    }
}

fn unavailable(call: &Call, reason: String) -> laravel::Error {
    Unavailable {
        service: call.service.clone(),
        message: call.message.clone(),
        reason,
    }
    .into()
}
