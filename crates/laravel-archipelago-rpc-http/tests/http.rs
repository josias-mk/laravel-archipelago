use std::future::IntoFuture;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use hmac::{Hmac, Mac};
use laravel::Application;
use laravel::config::redis::ConnectionConfig;
use laravel::config::{Config, Env};
use laravel::foundation::ApplicationBuilder;
use laravel::http::client;
use laravel::redis::{self, Commands};
use laravel::time::ToSpan;
use laravel::validation::Validate;
use laravel_archipelago::rpc::{self, Message, RejectReplays, Unavailable, answers};
use laravel_archipelago::{Archipelago, ArchipelagoServiceProvider};
use laravel_archipelago_rpc_http::{RpcHttp, RpcHttpServiceProvider};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uuid::Uuid;

const SECRET: &str = "a-secret-every-service-shares";

#[derive(Debug, Message, Serialize, Deserialize, Validate)]
#[rpc(service = "iam", answer = Vec<String>)]
struct Grants {
    #[validate(min_value(1))]
    user_id: i64,
}

// iam: Ada (42) is an analyst, Bob (7) has no role, nobody else exists
#[answers(interceptors = [RejectReplays])]
async fn grants(message: Grants) -> laravel::Result<Option<Vec<String>>> {
    Ok(match message.user_id {
        42 => Some(vec!["analytics.signups.read".to_owned()]),
        7 => Some(vec![]),
        _ => None,
    })
}

#[tokio::test]
async fn analytics_asks_iam_for_the_permissions_of_ada_and_bob() -> laravel::Result<()> {
    let (iam, _server) = serve_iam().await;
    let analytics = analytics(&iam, []);

    let (ada, bob, nobody) = analytics
        .scope(async || {
            (
                rpc::send(Grants { user_id: 42 }).await,
                rpc::send(Grants { user_id: 7 }).await,
                rpc::send(Grants { user_id: 99 }).await,
            )
        })
        .await;

    assert_eq!(ada?, Some(vec!["analytics.signups.read".to_owned()]));
    assert_eq!(bob?, Some(vec![]));
    assert_eq!(nobody?, None);

    Ok(())
}

#[tokio::test]
async fn a_call_written_by_hand_follows_the_documented_format() {
    let (iam, _server) = serve_iam().await;
    let analytics = analytics(&iam, []);
    let now = || laravel::now().timestamp().as_second();

    let statuses = analytics
        .scope(async || {
            let ada = json!({ "user_id": 42 });
            let first = post(&iam, "grants", &ada, "call-1", now()).await;
            let answer: Value = first.json().expect("iam answers JSON");

            (
                first.status().as_u16(),
                answer,
                post(&iam, "grants", &ada, "call-1", now()).await.status().as_u16(),
                post(&iam, "grants", &ada, "call-2", now() - 120)
                    .await
                    .status()
                    .as_u16(),
                post(&iam, "grants", &json!({ "user_id": 99 }), "call-3", now())
                    .await
                    .status()
                    .as_u16(),
                post(&iam, "grants", &json!({ "user_id": 0 }), "call-4", now())
                    .await
                    .status()
                    .as_u16(),
                post(&iam, "roles", &ada, "call-5", now()).await.status().as_u16(),
                client::post(format!("{iam}/iam/rpc/1/grants"))
                    .body(json!({ "payload": ada }).to_string(), "application/json")
                    .await
                    .expect("iam answers")
                    .status()
                    .as_u16(),
            )
        })
        .await;

    assert_eq!(
        statuses,
        (200, json!(["analytics.signups.read"]), 403, 403, 404, 422, 400, 403)
    );
}

#[tokio::test]
async fn a_service_with_another_secret_is_refused() {
    let (iam, _server) = serve_iam().await;
    let analytics = analytics(&iam, [("RPC_SECRET", "another-secret")]);

    let error = analytics
        .scope(async || rpc::send(Grants { user_id: 42 }).await)
        .await
        .expect_err("iam refuses the signature");

    assert_eq!(error.status().as_u16(), 500);
    assert!(error.to_string().contains("403"), "{error}");
}

#[tokio::test]
async fn iam_down_answers_503() {
    let iam = {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");

        format!("http://{}", listener.local_addr().expect("an address"))
    };
    let analytics = analytics(&iam, []);

    let error = analytics
        .scope(async || rpc::send(Grants { user_id: 42 }).await)
        .await
        .expect_err("nobody listens");

    assert!(error.is::<Unavailable>(), "{error}");
    assert_eq!(error.status().as_u16(), 503);
}

#[tokio::test]
async fn iam_too_slow_answers_503() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let iam = format!("http://{}", listener.local_addr().expect("an address"));
    let _server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((connection, _)) = listener.accept().await {
            held.push(connection);
        }
    });
    let analytics = analytics(&iam, [("RPC_TIMEOUT", "1")]);

    let error = analytics
        .scope(async || rpc::send(Grants { user_id: 42 }).await)
        .await
        .expect_err("iam never answers");

    assert_eq!(error.status().as_u16(), 503);
}

#[tokio::test]
async fn after_five_failures_iam_is_put_aside() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let iam = format!("http://{}", listener.local_addr().expect("an address"));
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    let _server = tokio::spawn(async move {
        while let Ok((connection, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            drop(connection);
        }
    });
    let analytics = analytics(&iam, []);

    let statuses = analytics
        .scope(async || {
            let mut statuses = Vec::new();
            for _ in 0..7 {
                let error = rpc::send(Grants { user_id: 42 }).await.expect_err("iam fails");
                statuses.push(error.status().as_u16());
            }

            statuses
        })
        .await;

    assert_eq!(statuses, vec![503; 7]);
    assert_eq!(attempts.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn once_put_aside_iam_is_tried_again_by_a_single_call() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let iam = format!("http://{}", listener.local_addr().expect("an address"));
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    let _server = tokio::spawn(async move {
        while let Ok((connection, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            drop(connection);
        }
    });
    let analytics = analytics(&iam, []);

    analytics
        .scope(async || {
            for _ in 0..5 {
                let _ = rpc::send(Grants { user_id: 42 }).await;
            }
        })
        .await;
    analytics.travel(11.seconds());
    let (first, second, third) = analytics
        .scope(async || {
            tokio::join!(
                rpc::send(Grants { user_id: 42 }).into_future(),
                rpc::send(Grants { user_id: 7 }).into_future(),
                rpc::send(Grants { user_id: 99 }).into_future(),
            )
        })
        .await;

    for error in [first, second, third].map(|answer| answer.expect_err("iam is still down")) {
        assert!(error.is::<Unavailable>(), "{error}");
        assert_eq!(error.status().as_u16(), 503);
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 6);
}

#[tokio::test]
async fn a_remembered_answer_still_answers_when_iam_is_down() -> laravel::Result<()> {
    let (iam, server) = serve_iam().await;
    let analytics = analytics(&iam, []);

    let first = analytics
        .scope(async || {
            rpc::send(Grants { user_id: 42 })
                .remember("iam:grants:42", 7.days())
                .await
        })
        .await?;
    server.abort();
    let _ = server.await;

    let (remembered, asked) = analytics
        .scope(async || {
            (
                rpc::send(Grants { user_id: 42 })
                    .remember("iam:grants:42", 7.days())
                    .await,
                rpc::send(Grants { user_id: 42 }).await,
            )
        })
        .await;

    assert_eq!(first, Some(vec!["analytics.signups.read".to_owned()]));
    assert_eq!(remembered?, first);
    assert_eq!(asked.expect_err("iam is down").status().as_u16(), 503);

    analytics.scope(async || rpc::forget("iam:grants:42").await).await
}

// what another program reads and deletes, as `Les réponses gardées` documents it...
#[tokio::test]
async fn a_remembered_answer_is_json_under_its_prefixed_key_until_forgotten() -> laravel::Result<()> {
    let (iam, _server) = serve_iam().await;
    let analytics = analytics(&iam, []);

    let (kept, forgotten) = analytics
        .scope(async || -> laravel::Result<_> {
            let key = format!(
                "{}iam:grants:42",
                laravel::config().section::<Archipelago>().rpc_cache_prefix
            );
            let mut shared = redis::connection("inspect")?;

            rpc::send(Grants { user_id: 42 })
                .remember("iam:grants:42", 7.days())
                .await?;
            let kept = shared.get(&key).await?;
            rpc::forget("iam:grants:42").await?;
            let forgotten = shared.get(&key).await?;

            Ok((kept, forgotten))
        })
        .await?;

    assert_eq!(kept.as_deref(), Some(r#"["analytics.signups.read"]"#));
    assert_eq!(forgotten, None);

    Ok(())
}

// a signature accepted 120 s before and after its time: a copied call could come back after iam forgot its ID
#[tokio::test]
async fn iam_does_not_start_when_it_forgets_a_call_before_its_signature_expires() {
    let error = service("iam")
        .with_env("RPC_HTTP_SIGNATURE_TTL", "120")
        .create()
        .boot()
        .await
        .expect_err("iam remembers a call 60 s, its signature stays accepted 240 s")
        .to_string();

    assert!(
        error.contains("RPC_REJECT_REPLAYS_TIME is 60 s, shorter than the 240 s a signature stays accepted"),
        "{error}"
    );
}

#[tokio::test]
async fn iam_starts_when_it_remembers_a_call_as_long_as_its_signature_is_accepted() {
    service("iam")
        .with_envs([("RPC_HTTP_SIGNATURE_TTL", "120"), ("RPC_REJECT_REPLAYS_TIME", "240")])
        .create()
        .boot()
        .await
        .expect("iam remembers a call 240 s");
}

fn service(name: &str) -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", name),
            ("RPC_SECRET", SECRET),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ("RPC_CACHE_DRIVER", "memory"),
        ])
        .with_providers(|providers| {
            providers.add(ArchipelagoServiceProvider);
            providers.add(RpcHttpServiceProvider);
        })
}

async fn serve_iam() -> (String, JoinHandle<()>) {
    let iam = service("iam").create();
    iam.boot().await.expect("iam boots");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let address = format!("http://{}", listener.local_addr().expect("an address"));
    let server = tokio::spawn(async move {
        laravel::axum::serve(listener, iam.into_router())
            .await
            .expect("iam serves");
    });

    (address, server)
}

// the local Redis stands for the one every service sees
const SHARED: &str = "redis://127.0.0.1:6379/5";

// each test keeps its answers under its own prefix...
fn analytics<const N: usize>(iam: &str, envs: [(&str, &str); N]) -> Application {
    let iam = iam.to_owned();
    let prefix = format!("laravel-archipelago-tests:{}:", Uuid::new_v4());

    service("analytics")
        .with_env("RPC_CACHE_DRIVER", "redis")
        .with_env("RPC_CACHE_URL", SHARED)
        .with_env("RPC_CACHE_PREFIX", prefix)
        .with_envs(envs)
        .with_config(move |config: &mut Config, _env: &Env| {
            config.redis.add_connection("inspect", ConnectionConfig::new(SHARED));
            config.section_mut::<RpcHttp>().service("iam", iam);
        })
        .create()
}

// a call signed as `Appels en HTTP` documents it, without the package...
async fn post(iam: &str, message: &str, payload: &Value, id: &str, timestamp: i64) -> client::Response {
    let path = format!("/iam/rpc/1/{message}");
    let body = json!({ "payload": payload }).to_string();
    let context = json!({ "call-id": id }).to_string();
    let timestamp = timestamp.to_string();
    let mut mac = Hmac::<Sha256>::new_from_slice(SECRET.as_bytes()).expect("any key fits");
    mac.update([timestamp.as_str(), &path, &body, &context].join("\n").as_bytes());

    client::post(format!("{iam}{path}"))
        .accept_json()
        .header("x-rpc-timestamp", timestamp)
        .header("x-rpc-context", context)
        .header("x-rpc-signature", hex::encode(mac.finalize().into_bytes()))
        .body(body, "application/json")
        .await
        .expect("iam answers")
}
