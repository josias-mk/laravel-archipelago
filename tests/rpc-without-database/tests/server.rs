use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use app::FindUserByToken;
use laravel::Application;
use laravel::config::{Config, Env};
use laravel::http::client;
use laravel::time::ToSpan;
use laravel_archipelago::rpc::{self, Unavailable};
use laravel_archipelago_rpc_http::RpcHttp;

const SECRET: &str = "a-secret-for-tests";

struct Server {
    child: Child,
    address: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rpc-without-database"));
    command.envs([
        ("SERVICE_NAME", "iam"),
        ("SERVER_HOST", "127.0.0.1"),
        ("RPC_SECRET", SECRET),
        ("RPC_CACHE_DRIVER", "memory"),
        ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
        ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
        ("APP_ENV", "production"),
        ("APP_URL", "http://127.0.0.1"),
        ("APP_DEBUG", "true"),
    ]);
    command.env_remove("RPC_HTTP_HOST");
    command.env_remove("RPC_HTTP_PORT");
    command.env_remove("RPC_HTTP_PATH");
    command
}

fn port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn start(mut command: Command, port: u16) -> Server {
    let mut server = Server {
        child: command.spawn().expect("the service starts"),
        address: format!("http://127.0.0.1:{port}"),
    };
    let started = Instant::now();
    loop {
        assert!(
            server.child.try_wait().unwrap().is_none(),
            "the service stopped before listening"
        );
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return server;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "the service did not start");
        std::thread::sleep(Duration::from_millis(10));
    }
}

async fn status(request: client::PendingRequest) -> laravel::Result<u16> {
    Ok(request.await?.status().as_u16())
}

fn output(command: &mut Command) -> (bool, String) {
    let output = command.output().unwrap();
    let text = format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    (output.status.success(), text)
}

fn caller(address: &str, path: &str) -> Application {
    let (address, path) = (address.to_owned(), path.to_owned());
    app::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("SERVICE_NAME", "gateway"),
            ("RPC_SECRET", SECRET),
            ("RPC_CACHE_DRIVER", "memory"),
            ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
            ("EVENT_STREAM_TRANSPORT_DRIVER", "memory"),
        ])
        .with_config(move |config: &mut Config, _env: &Env| {
            let http = config.section_mut::<RpcHttp>();
            http.path = path;
            http.service("iam", address);
        })
        .create()
}

#[tokio::test]
async fn the_web_server_refuses_calls_even_without_a_configured_rpc_port() -> laravel::Result<()> {
    let port = port();
    let mut process = command();
    process.env("SERVER_PORT", port.to_string());
    let server = start(process, port);
    caller(&server.address, "{service}/rpc/{version}/{message}")
        .scope(async || -> laravel::Result<()> {
            let error = app::user_of_token("ada-token").await.expect_err("the web server is no RPC receiver");
            assert!(error.to_string().contains("without being an Archipelago receiver"), "{error}");
            assert_eq!(status(client::post(format!("{}/iam/rpc/1/find-user-by-token", server.address))).await?, 404);
            assert_eq!(status(client::post(format!("{}/api/v1/login", server.address))).await?, 200);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn only_the_rpc_process_accepts_signed_calls() -> laravel::Result<()> {
    let (api_port, rpc_port) = (port(), port());
    let path = "internal/{service}/{version}/{message}";
    let mut api = command();
    api.env("SERVER_PORT", api_port.to_string())
        .env("RPC_HTTP_PORT", rpc_port.to_string())
        .env("RPC_HTTP_PATH", path);
    let api = start(api, api_port);
    let mut rpc = command();
    rpc.arg("rpc:serve")
        .env("SERVER_HOST", "192.0.2.1")
        .env("RPC_HTTP_HOST", "127.0.0.1")
        .env("SERVER_PORT", api_port.to_string())
        .env("RPC_HTTP_PORT", rpc_port.to_string())
        .env("RPC_HTTP_PATH", path);
    let rpc = start(rpc, rpc_port);

    caller(&rpc.address, path)
        .scope(async || -> laravel::Result<()> {
            assert_eq!(app::user_of_token("ada-token").await?, Some(42));
            assert_eq!(app::user_of_token("unknown-token").await?, None);
            assert_eq!(status(client::post(format!("{}/api/v1/login", api.address))).await?, 200);
            assert_eq!(status(client::post(format!("{}/api/v1/login", rpc.address))).await?, 404);
            assert_eq!(status(client::get(format!("{}/up", rpc.address))).await?, 404);
            assert_eq!(status(client::get(format!("{}/up", api.address))).await?, 200);
            assert_eq!(
                status(
                    client::post(format!("{}/internal/iam/1/find-user-by-token", api.address))
                        .header("host", format!("127.0.0.1:{rpc_port}"))
                        .header("x-forwarded-port", rpc_port.to_string())
                )
                .await?,
                404
            );
            assert_eq!(
                status(client::post(format!("{}/internal/iam/1/find-user-by-token", rpc.address))).await?,
                403
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn a_remembered_answer_still_answers_when_iam_is_down() -> laravel::Result<()> {
    let port = port();
    let mut process = command();
    process.arg("rpc:serve").env("RPC_HTTP_PORT", port.to_string());
    let iam = start(process, port);
    let gateway = caller(&iam.address, "{service}/rpc/{version}/{message}");
    let find_ada = || rpc::send(FindUserByToken { token: "ada-token".to_owned() });

    let first = gateway
        .scope(async || find_ada().remember("iam:users:ada-token", 7.days()).await)
        .await?;
    drop(iam);
    let (remembered, asked) = gateway
        .scope(async || {
            (
                find_ada().remember("iam:users:ada-token", 7.days()).await,
                find_ada().await,
            )
        })
        .await;

    assert_eq!(first, Some(42));
    assert_eq!(remembered?, first);
    let error = asked.expect_err("iam is down");
    assert!(error.is::<Unavailable>(), "{error}");
    assert_eq!(error.status().as_u16(), 503);
    Ok(())
}

#[test]
fn the_separate_server_requires_a_configured_nonzero_port() {
    let (succeeded, message) = output(command().arg("rpc:serve"));
    assert!(!succeeded);
    assert!(message.contains("rpc:serve requires RPC_HTTP_PORT"), "{message}");

    let (succeeded, message) = output(command().arg("rpc:serve").env("RPC_HTTP_PORT", "0"));
    assert!(!succeeded);
    assert!(message.contains("RPC_HTTP_PORT"), "{message}");
}
