use laravel::Application;
use laravel::axum::Router;
use laravel::axum::body::Bytes;
use laravel::axum::extract::{OriginalUri, Path, State};
use laravel::axum::http::HeaderMap;
use laravel::axum::response::{IntoResponse, Response};
use laravel::axum::routing::post;
use laravel::console::{Console, command};
use laravel_archipelago::Archipelago;
use tracing::Instrument;

use crate::RpcHttp;
use crate::receive::receive;

// The RPC route alone, answered inside the application that runs the command, as `reverb:start` serves its own routes.
fn router(app: &Application) -> Router {
    let config = app.config();
    let path = config
        .section::<RpcHttp>()
        .path(&config.section::<Archipelago>().name, "{version}", "{message}");

    Router::new().route(&path, post(answer)).with_state(app.clone())
}

async fn answer(
    State(app): State<Application>,
    Path((version, message)): Path<(u32, String)>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let span = tracing::info_span!("rpc", otel.kind = "server", rpc.message = %message, rpc.version = version, url.path = uri.path());
    laravel_archipelago::__private::continue_trace(
        &span,
        headers.iter().filter_map(|(name, value)| Some((name.as_str(), value.to_str().ok()?))),
    );

    app.scope(async || match receive(version, message, uri.path(), &headers, &body).await {
        Ok(response) => response.into_http(),
        Err(error) if error.status().is_server_error() => {
            let status = error.status();
            laravel::report(error);
            status.into_response()
        }
        Err(error) => (error.status(), error.to_string()).into_response(),
    })
    .instrument(span)
    .await
}

/// Answer signed HTTP calls on RPC_HTTP_HOST and RPC_HTTP_PORT, without the application's routes.
#[command("rpc:serve", long_running)]
pub async fn rpc_serve(app: &Application, console: &mut Console) -> laravel::Result<()> {
    let config = app.config();
    let rpc = config.section::<RpcHttp>();
    let port = rpc
        .port
        .ok_or_else(|| laravel::Error::msg("rpc:serve requires RPC_HTTP_PORT"))?;
    let host = rpc.host.clone().unwrap_or_else(|| config.server.host.clone());
    let listener = tokio::net::TcpListener::bind((host.as_str(), port.get())).await?;
    console.info(format!("RPC server running at `http://{}`. Press Ctrl+C to stop.", listener.local_addr()?));

    laravel::axum::serve(listener, router(app))
        .with_graceful_shutdown(console.shutdown())
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use laravel::config::{Config, Env};
    use laravel::http::client;
    use laravel::testing::MakesHttpRequests;
    use laravel::time::ToSpan;
    use laravel::validation::Validate;
    use laravel_archipelago::rpc::{self, Message, PropagateContext, answers};
    use laravel_archipelago::testing;
    use laravel_archipelago::{ArchipelagoServiceProvider, WithInterceptors};
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;
    use crate::RpcHttpServiceProvider;

    struct Permissions(Vec<String>);

    #[derive(Message, Serialize, Deserialize, Validate)]
    #[rpc(service = "iam", answer = Vec<String>)]
    struct Grants {
        user_id: i64,
    }

    #[derive(Message, Serialize, Deserialize, Validate)]
    #[rpc(service = "roles", answer = Vec<String>)]
    struct Roles {
        user_id: i64,
    }

    // An answer uses the application's services, database, cache and configuration, and calls another service.
    #[answers]
    async fn grants(message: Grants) -> laravel::Result<Option<Vec<String>>> {
        let permissions = laravel::resolve::<Permissions>().await?;
        laravel::db::table("sqlite_master").count().await?;
        let roles = rpc::send(Roles { user_id: message.user_id }).await?.unwrap_or_default();
        laravel::cache::put("grants:last-user", message.user_id, 1.minutes()).await?;
        let service = laravel::config().section::<Archipelago>().name.clone();
        let tenant = laravel::context::get::<serde_json::Value>("tenant").unwrap_or_default();
        let tenant = tenant["name"].as_str().unwrap_or_default().to_owned();

        Ok((message.user_id == 42).then(|| [permissions.0.clone(), roles, vec![service, tenant]].concat()))
    }

    #[tokio::test]
    async fn internal_calls_keep_application_dependencies_without_its_web_routes() -> laravel::Result<()> {
        let app = Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_envs([
                ("SERVICE_NAME", "iam"),
                ("DB_CONNECTION", "sqlite"),
                ("DATABASE_URL", "sqlite::memory:"),
                ("RPC_SECRET", "test-secret"),
                ("RPC_CACHE_DRIVER", "memory"),
                ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
                ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ])
            .with_providers(|providers| {
                providers.add(ArchipelagoServiceProvider);
                providers.add(RpcHttpServiceProvider);
            })
            .with_interceptors(|interceptors| {
                interceptors.rpc(|rpc| {
                    rpc.append(PropagateContext);
                });
            })
            .with_config(|config: &mut Config, _: &Env| {
                config.section_mut::<Archipelago>().discover(env!("CARGO_CRATE_NAME"));
                config.section_mut::<RpcHttp>().path = "internal/{service}/{version}/{message}".to_owned();
            })
            .with_services(|services| {
                services.instance(Permissions(vec!["analytics.signups.read".to_owned()]));
            })
            .with_routing(|routing, _| {
                routing.health("/up");
                routing.routes(|route| {
                    route.post("/api/v1/login", || async { "application route" });
                });
            })
            .create();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let rpc = format!("http://{}", listener.local_addr()?);
        tokio::spawn(laravel::axum::serve(listener, router(&app)).into_future());

        assert!(!app.routes().iter().any(|route| route.uri == "/internal/iam/{version}/{message}"));
        app.post("/internal/iam/1/grants").await.assert_not_found();

        let body = json!({ "payload": { "user_id": 42 } }).to_string();
        app.scope(async || -> laravel::Result<()> {
            let roles = testing::rpc::fake().await;
            roles.answer::<Roles>(Some(vec!["admin".to_owned()]));

            assert_eq!(client::post(format!("{rpc}/api/v1/login")).await?.status().as_u16(), 404);
            assert_eq!(client::get(format!("{rpc}/up")).await?.status().as_u16(), 404);
            assert_eq!(client::get(format!("{rpc}/internal/iam/1/grants")).await?.status().as_u16(), 405);
            assert_eq!(client::post(format!("{rpc}/internal/iam/1/grants")).await?.status().as_u16(), 403);

            let context = r#"{"call-id":"a","context.tenant":"{\"id\":7,\"name\":\"acme\"}"}"#;
            let timestamp = laravel::now().timestamp().as_second().to_string();
            let signature = crate::signature::sign("test-secret", &timestamp, "/internal/iam/1/grants", &body, context)?;
            let response = client::post(format!("{rpc}/internal/iam/1/grants"))
                .header("x-rpc-timestamp", timestamp)
                .header("x-rpc-context", context)
                .header("x-rpc-signature", signature)
                .body(body.clone(), "application/json")
                .await?;
            assert_eq!(response.status().as_u16(), 200);
            assert_eq!(response.json::<Vec<String>>()?, ["analytics.signups.read", "admin", "iam", "acme"]);
            let sent = roles.sent();
            assert_eq!(sent[0].headers.get("context.tenant").map(String::as_str), Some(r#"{"id":7,"name":"acme"}"#));
            roles.assert_sent::<Roles>(|roles| roles.user_id == 42);
            assert_eq!(laravel::cache::get::<i64>("grants:last-user").await?, Some(42));
            Ok(())
        })
        .await
    }
}
