use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use laravel::Application;
use laravel::config::redis::ConnectionConfig;
use laravel::config::{Config, Env};
use laravel::container::Inject;
use laravel::redis::client::streams::{StreamPendingReply, StreamRangeReply};
use laravel::redis::{self, Connection};
use laravel::testing::prelude::*;
use laravel_microservice::stream::{Event, Published, StreamTransport, stream_handler};
use laravel_microservice::testing::streams;
use laravel_microservice::{Microservice, MicroserviceServiceProvider};
use laravel_microservice_stream_transport_redis::{RedisStream, RedisStreamServiceProvider, RedisStreamTransport};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use uuid::Uuid;

// the local Redis stands for the shared one
const SHARED: &str = "redis://127.0.0.1:6379/5";

#[derive(Debug, Clone, PartialEq, Event, Serialize, Deserialize)]
#[event(name = "iam.user.registered")]
pub struct UserRegistered {
    pub user_id: i64,
}

// what analytics records, in the order it receives the registrations; its database may be down for someone
#[derive(Default)]
pub struct Signups {
    recorded: Mutex<Vec<i64>>,
    down_for: Mutex<HashMap<i64, u32>>,
    slow_for: Mutex<HashMap<i64, Duration>>,
}

impl Signups {
    fn all(&self) -> Vec<i64> {
        self.recorded.lock().expect("signups").clone()
    }

    fn down_for(&self, user_id: i64, times: u32) {
        self.down_for.lock().expect("signups").insert(user_id, times);
    }

    fn slow_for(&self, user_id: i64, takes: Duration) {
        self.slow_for.lock().expect("signups").insert(user_id, takes);
    }
}

#[stream_handler]
pub async fn record_signup(event: UserRegistered, signups: Inject<Signups>) -> laravel::Result<()> {
    if let Some(times) = signups.down_for.lock().expect("signups").get_mut(&event.user_id)
        && *times > 0
    {
        *times -= 1;
        return Err(laravel::Error::msg("the analytics database is down"));
    }
    let takes = signups.slow_for.lock().expect("signups").get(&event.user_id).copied();
    if let Some(takes) = takes {
        tokio::time::sleep(takes).await;
    }
    signups.recorded.lock().expect("signups").push(event.user_id);

    Ok(())
}

// each test writes its own stream, and its services carry their own names
struct Bench {
    key: String,
    services: Vec<String>,
}

impl Bench {
    fn new() -> Self {
        Self {
            key: format!("microservice-tests:{}:events", Uuid::new_v4()),
            services: Vec::new(),
        }
    }

    async fn service<const N: usize>(&mut self, name: &str, envs: [(&str, &str); N]) -> laravel::Result<Application> {
        let name = format!("{name}-{}", &Uuid::new_v4().simple().to_string()[..8]);

        self.instance(&name, envs).await
    }

    // one more process of a service already on the bench, under the same SERVICE_NAME
    async fn instance<const N: usize>(&mut self, name: &str, envs: [(&str, &str); N]) -> laravel::Result<Application> {
        if !self.services.iter().any(|service| service == name) {
            self.services.push(name.to_owned());
        }
        let app = Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_envs([
                ("SERVICE_NAME", name),
                ("DATABASE_URL", "sqlite::memory:"),
                ("EVENT_STREAM_TRANSPORT_DRIVER", "redis"),
                // these tests are about the transport: the event leaves at the commit, without an outbox
                ("EVENT_STREAM_PUBLISHER_DRIVER", "direct"),
                ("EVENT_STREAM_TRANSPORT_REDIS_KEY", self.key.as_str()),
                ("EVENT_STREAM_CONSUMER_WAIT_TIME", "1"),
            ])
            .with_envs(envs)
            .with_providers(|providers| {
                providers.add(MicroserviceServiceProvider);
                providers.add(RedisStreamServiceProvider);
            })
            .with_config(|config: &mut Config, _env: &Env| {
                config.redis.add_connection("shared", ConnectionConfig::new(SHARED));
                // the test looks into Redis on its own connection, never behind the consumer's blocking read
                config.redis.add_connection("inspect", ConnectionConfig::new(SHARED));
                // nothing listens there: a Redis that doesn't answer
                config
                    .redis
                    .add_connection("down", ConnectionConfig::new("redis://127.0.0.1:1/5"));
                config.section_mut::<Microservice>().discover(env!("CARGO_CRATE_NAME"));
            })
            .with_services(|app| {
                app.instance(Signups::default());
            })
            .create();
        app.boot().await?;

        Ok(app)
    }

    // nothing stays in Redis after a test
    async fn clean(&self, app: &Application) -> laravel::Result<()> {
        let key = self.key.clone();
        let services = self.services.clone();

        app.scope(async move || -> laravel::Result<()> {
            let redis = shared()?;
            let _: u64 = redis.command("DEL").arg(&key).await?;
            for service in services {
                let _: u64 = redis.command("DEL").arg(format!("{key}:reader:{service}")).await?;
                let index = format!("microservice:failed:{service}");
                let members: Vec<String> = redis.command("ZRANGE").arg(&index).arg(0).arg(-1).await?;
                for member in members {
                    let _: u64 = redis.command("DEL").arg(format!("{index}:{member}")).await?;
                }
                let _: u64 = redis.command("DEL").arg(&index).arg(format!("{index}:lock")).await?;
            }

            Ok(())
        })
        .await
    }
}

fn shared() -> laravel::Result<Connection> {
    redis::connection("inspect")
}

async fn emit(iam: &Application, user_ids: &[i64]) -> laravel::Result<()> {
    let user_ids = user_ids.to_vec();

    iam.scope(async move || -> laravel::Result<()> {
        for user_id in user_ids {
            UserRegistered { user_id }.emit().await?;
        }

        Ok(())
    })
    .await
}

async fn signups(app: &Application) -> laravel::Result<Inject<Signups>> {
    app.scope(async || laravel::resolve::<Signups>().await).await
}

// `stream:consume` runs until the test stops it
fn consume(app: &Application) -> JoinHandle<()> {
    let command = app.command("stream:consume");

    tokio::spawn(async move {
        command.await;
    })
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> laravel::Result<bool>) -> laravel::Result<()> {
    for _ in 0..200 {
        if check().await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    panic!("still not true after 10 s: {what}");
}

async fn pending(app: &Application, key: &str, group: &str) -> laravel::Result<usize> {
    let (key, group) = (key.to_owned(), group.to_owned());

    app.scope(async move || -> laravel::Result<usize> {
        let reply: laravel::Result<StreamPendingReply> = shared()?.command("XPENDING").arg(&key).arg(&group).await;

        match reply {
            Ok(reply) => Ok(reply.count()),
            // `stream:consume` hasn't created the group yet
            Err(error) if error.to_string().contains("NOGROUP") => Ok(0),
            Err(error) => Err(error),
        }
    })
    .await
}

async fn entries(app: &Application, key: &str) -> laravel::Result<StreamRangeReply> {
    let key = key.to_owned();

    app.scope(async move || -> laravel::Result<StreamRangeReply> {
        shared()?.command("XRANGE").arg(&key).arg("-").arg("+").await
    })
    .await
}

#[tokio::test]
async fn ada_is_written_as_the_documented_entry() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;

    emit(&iam, &[42]).await?;

    let entries = entries(&iam, &bench.key).await?;
    assert_eq!(entries.ids.len(), 1);
    let envelope: Value = serde_json::from_str(&entries.ids[0].get::<String>("envelope").expect("an envelope field"))?;
    let mut fields: Vec<_> = envelope.as_object().expect("an object").keys().cloned().collect();
    fields.sort();
    assert_eq!(
        fields,
        [
            "emitted_at",
            "emitter",
            "headers",
            "id",
            "name",
            "payload",
            "recipients",
            "stream",
            "version"
        ]
    );
    assert_eq!(envelope["emitter"], json!(bench.services[0]));
    assert_eq!(envelope["name"], json!("iam.user.registered"));
    assert_eq!(envelope["payload"], json!({ "user_id": 42 }));

    bench.clean(&iam).await
}

// several events of one stream, sent through the transport of the service in one call
async fn publish(iam: &Application, user_ids: &[i64]) -> laravel::Result<Published> {
    let user_ids = user_ids.to_vec();

    iam.scope(async move || -> laravel::Result<Published> {
        let envelopes = user_ids
            .into_iter()
            .map(|user_id| streams::envelope(&UserRegistered { user_id }))
            .collect::<laravel::Result<Vec<_>>>()?;
        let transport = RedisStreamTransport::new(laravel::config().section::<RedisStream>().clone());

        Ok(transport.publish(&envelopes).await)
    })
    .await
}

#[tokio::test]
async fn a_batch_reaches_redis_in_order_with_the_entry_ids_redis_gave() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;

    let published = publish(&iam, &[42, 7, 9]).await?;

    assert!(published.error.is_none(), "{:?}", published.error);
    let entries = entries(&iam, &bench.key).await?;
    let user_ids: Vec<Value> = entries
        .ids
        .iter()
        .map(|entry| {
            let envelope: Value =
                serde_json::from_str(&entry.get::<String>("envelope").expect("an envelope field")).expect("JSON");
            envelope["payload"]["user_id"].clone()
        })
        .collect();
    assert_eq!(user_ids, [json!(42), json!(7), json!(9)]);
    let positions: Vec<Option<String>> = entries.ids.iter().map(|entry| Some(entry.id.clone())).collect();
    assert_eq!(
        published.positions, positions,
        "each event keeps the entry ID Redis gave it"
    );

    bench.clean(&iam).await
}

#[tokio::test]
async fn a_batch_redis_refuses_sends_nothing_after_the_refusal() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let key = bench.key.clone();
    // the key holds something else than a stream: Redis refuses the first event
    iam.scope(async move || -> laravel::Result<()> { shared()?.command("SET").arg(&key).arg("not a stream").await })
        .await?;

    let published = publish(&iam, &[42, 7]).await?;

    assert!(published.positions.is_empty());
    let error = published.error.expect("Redis refuses").to_string();
    assert!(error.contains("WRONGTYPE"), "{error}");

    bench.clean(&iam).await
}

#[tokio::test]
async fn notifications_and_analytics_each_read_every_registration_even_those_before_them() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    emit(&iam, &[42, 7]).await?;
    let analytics = bench.service("analytics", []).await?;
    let notifications = bench.service("notifications", []).await?;

    let consumers = [consume(&analytics), consume(&notifications)];
    let (recorded, sent) = (signups(&analytics).await?, signups(&notifications).await?);
    eventually("both services read Ada then Bob", async || {
        Ok(recorded.all() == [42, 7] && sent.all() == [42, 7])
    })
    .await?;
    consumers.iter().for_each(JoinHandle::abort);

    bench.clean(&iam).await
}

#[tokio::test]
async fn with_block_bob_waits_until_ada_is_recorded() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let analytics = bench.service("analytics", []).await?;
    let recorded = signups(&analytics).await?;
    recorded.down_for(42, 1);
    emit(&iam, &[42, 7]).await?;

    let consumer = consume(&analytics);
    let group = bench.services[1].clone();
    // one read takes Ada and Bob; Ada fails, and Bob stays pending behind her
    eventually("Ada was tried once", async || {
        Ok(pending(&analytics, &bench.key, &group).await? == 2)
    })
    .await?;
    assert!(recorded.all().is_empty(), "Bob went past Ada: {:?}", recorded.all());

    // the second try comes 2 s later
    eventually("Ada, then Bob", async || Ok(recorded.all() == [42, 7])).await?;
    consumer.abort();

    bench.clean(&iam).await
}

#[tokio::test]
async fn with_skip_ada_is_acknowledged_and_dropped() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let analytics = bench
        .service("analytics", [("EVENT_STREAM_CONSUMER_ON_FAILURE", "skip")])
        .await?;
    let recorded = signups(&analytics).await?;
    recorded.down_for(42, u32::MAX);
    emit(&iam, &[42, 7]).await?;

    let consumer = consume(&analytics);
    eventually("Bob is recorded", async || Ok(recorded.all() == [7])).await?;
    consumer.abort();

    assert_eq!(pending(&analytics, &bench.key, &bench.services[1]).await?, 0);
    analytics
        .command("stream:failed")
        .await
        .assert_error_output_contains("No failed events.");

    bench.clean(&iam).await
}

#[tokio::test]
async fn with_defer_ada_is_noted_in_redis_then_retried_alone() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let analytics = bench
        .service("analytics", [("EVENT_STREAM_CONSUMER_ON_FAILURE", "defer")])
        .await?;
    let recorded = signups(&analytics).await?;
    recorded.down_for(42, 1);
    emit(&iam, &[42, 7]).await?;
    let ada: Value = serde_json::from_str(
        &entries(&iam, &bench.key).await?.ids[0]
            .get::<String>("envelope")
            .expect("an envelope field"),
    )?;
    let ada_id = ada["id"].as_str().expect("an id").to_owned();

    let consumer = consume(&analytics);
    eventually("Bob is recorded", async || Ok(recorded.all() == [7])).await?;
    consumer.abort();
    assert_eq!(pending(&analytics, &bench.key, &bench.services[1]).await?, 0);

    let index = format!("microservice:failed:{}", bench.services[1]);
    let (members, note) = analytics
        .scope({
            let index = index.clone();
            async move || -> laravel::Result<(Vec<String>, HashMap<String, String>)> {
                let redis = shared()?;
                let members: Vec<String> = redis.command("ZRANGE").arg(&index).arg(0).arg(-1).await?;
                let note = redis.command("HGETALL").arg(format!("{index}:{}", members[0])).await?;

                Ok((members, note))
            }
        })
        .await?;
    assert_eq!(members.len(), 1);
    assert!(members[0].starts_with(&format!("{ada_id}:")), "{members:?}");
    assert!(note["handler_name"].ends_with("::record_signup"), "{note:?}");
    assert_eq!(serde_json::from_str::<Value>(&note["envelope"])?, ada);
    assert_eq!(note["last_error"], "the analytics database is down");
    assert_eq!(note["failure_count"], "1");
    assert_eq!(note["first_failed_at"], note["last_failed_at"]);

    analytics.command("stream:retry all").await.assert_successful();

    assert_eq!(recorded.all(), [7, 42]);
    let left: u64 = analytics
        .scope(async move || -> laravel::Result<u64> { shared()?.command("EXISTS").arg(&index).await })
        .await?;
    assert_eq!(left, 0);

    bench.clean(&iam).await
}

#[tokio::test]
async fn ada_failing_twice_keeps_one_note_with_two_failures() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let analytics = bench
        .service("analytics", [("EVENT_STREAM_CONSUMER_ON_FAILURE", "defer")])
        .await?;
    signups(&analytics).await?.down_for(42, u32::MAX);
    let index = format!("microservice:failed:{}", bench.services[0]);

    let (count, failure_count) = analytics
        .scope(async move || -> laravel::Result<(u64, String)> {
            let ada = streams::envelope(&UserRegistered { user_id: 42 })?;
            streams::receive(&ada).await?;
            streams::receive(&ada).await?;
            let redis = shared()?;
            let members: Vec<String> = redis.command("ZRANGE").arg(&index).arg(0).arg(-1).await?;
            let failure_count = redis
                .command("HGET")
                .arg(format!("{index}:{}", members[0]))
                .arg("failure_count")
                .await?;

            Ok((members.len() as u64, failure_count))
        })
        .await?;

    assert_eq!((count, failure_count.as_str()), (1, "2"));

    bench.clean(&analytics).await
}

#[tokio::test]
async fn a_renamed_handler_is_reported_and_its_note_stays() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let analytics = bench.service("analytics", []).await?;
    let index = format!("microservice:failed:{}", bench.services[0]);
    let ada = analytics
        .scope(async || streams::envelope(&UserRegistered { user_id: 42 }))
        .await?;
    let member = format!("{}:analytics::handlers::old_record_signup", ada.id);
    let note = format!("{index}:{member}");

    analytics
        .scope({
            let (index, note) = (index.clone(), note.clone());
            async move || -> laravel::Result<()> {
                let redis = shared()?;
                let _: u64 = redis
                    .command("HSET")
                    .arg(&note)
                    .arg("handler_name")
                    .arg("analytics::handlers::old_record_signup")
                    .arg("envelope")
                    .arg(serde_json::to_string(&ada)?)
                    .arg("last_error")
                    .arg("the analytics database is down")
                    .arg("first_failed_at")
                    .arg("2026-12-04T10:12:03Z")
                    .arg("last_failed_at")
                    .arg("2026-12-04T10:12:03Z")
                    .arg("failure_count")
                    .arg(1)
                    .await?;
                let _: u64 = redis.command("ZADD").arg(&index).arg(1).arg(&member).await?;

                Ok(())
            }
        })
        .await?;

    analytics
        .command("stream:retry all")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("no such handler");
    let kept: u64 = analytics
        .scope(async move || -> laravel::Result<u64> { shared()?.command("EXISTS").arg(&note).await })
        .await?;
    assert_eq!(kept, 1);

    bench.clean(&analytics).await
}

#[tokio::test]
async fn one_retry_at_a_time() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let analytics = bench.service("analytics", []).await?;
    let lock = format!("microservice:failed:{}:lock", bench.services[0]);
    analytics
        .scope(async move || -> laravel::Result<()> {
            let _: String = shared()?.command("SET").arg(&lock).arg("another").await?;

            Ok(())
        })
        .await?;

    analytics
        .command("stream:retry all")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("another stream:retry is running");

    bench.clean(&analytics).await
}

#[tokio::test]
async fn what_a_vanished_instance_left_is_taken_over() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let analytics = bench
        .service("analytics", [("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", "0")])
        .await?;
    let group = bench.services[1].clone();
    emit(&iam, &[42]).await?;
    // an instance reads Ada, then vanishes before acknowledging her
    analytics
        .scope({
            let (key, group) = (bench.key.clone(), group.clone());
            async move || -> laravel::Result<()> {
                let redis = shared()?;
                let _: String = redis
                    .command("XGROUP")
                    .arg("CREATE")
                    .arg(&key)
                    .arg(&group)
                    .arg("0")
                    .await?;
                let _: laravel::redis::client::Value = redis
                    .command("XREADGROUP")
                    .arg("GROUP")
                    .arg(&group)
                    .arg(format!("{group}:vanished"))
                    .arg("STREAMS")
                    .arg(&key)
                    .arg(">")
                    .await?;

                Ok(())
            }
        })
        .await?;
    assert_eq!(pending(&analytics, &bench.key, &group).await?, 1);

    let recorded = signups(&analytics).await?;
    let consumer = consume(&analytics);
    eventually("Ada is recorded", async || Ok(recorded.all() == [42])).await?;
    consumer.abort();
    assert_eq!(pending(&analytics, &bench.key, &group).await?, 0);

    bench.clean(&iam).await
}

#[tokio::test]
async fn skip_sets_aside_ada_then_everything_up_to_an_entry() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let analytics = bench.service("analytics", []).await?;
    let group = bench.services[1].clone();
    let recorded = signups(&analytics).await?;
    recorded.down_for(42, u32::MAX);
    emit(&iam, &[42]).await?;

    let consumer = consume(&analytics);
    eventually("Ada was tried", async || {
        Ok(pending(&analytics, &bench.key, &group).await? == 1)
    })
    .await?;
    consumer.abort();

    analytics
        .command("stream:skip")
        .await
        .assert_successful()
        .assert_error_output_contains("iam.user.registered");
    assert_eq!(pending(&analytics, &bench.key, &group).await?, 0);

    emit(&iam, &[7, 8]).await?;
    let bob = entries(&iam, &bench.key).await?.ids[1].id.clone();
    analytics
        .command(&format!("stream:skip --until={bob}"))
        .await
        .assert_successful()
        .assert_error_output_contains("1 events skipped.");

    let consumer = consume(&analytics);
    eventually("only the last one is recorded", async || Ok(recorded.all() == [8])).await?;
    consumer.abort();

    bench.clean(&iam).await
}

#[tokio::test]
async fn status_shows_what_analytics_has_not_read_yet() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let analytics = bench.service("analytics", []).await?;
    let group = bench.services[1].clone();
    analytics
        .scope({
            let key = bench.key.clone();
            async move || -> laravel::Result<()> {
                let _: String = shared()?
                    .command("XGROUP")
                    .arg("CREATE")
                    .arg(&key)
                    .arg(&group)
                    .arg("0")
                    .arg("MKSTREAM")
                    .await?;

                Ok(())
            }
        })
        .await?;
    emit(&iam, &[42, 7, 8]).await?;

    analytics
        .command("stream:status")
        .await
        .assert_successful()
        .assert_output_contains("3");

    bench.clean(&iam).await
}

async fn lead_taken(app: &Application, key: &str, service: &str) -> laravel::Result<bool> {
    let lead = format!("{key}:reader:{service}");

    app.scope(async move || -> laravel::Result<bool> {
        let exists: u64 = shared()?.command("EXISTS").arg(&lead).await?;

        Ok(exists == 1)
    })
    .await
}

#[tokio::test]
async fn a_single_reader_keeps_ada_before_carla_across_a_crash() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let alone = [
        ("EVENT_STREAM_CONSUMER_SINGLE", "true"),
        ("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", "1"),
        ("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", "0"),
    ];
    let analytics = bench.service("analytics", alone).await?;
    let group = bench.services[1].clone();
    let recorded = signups(&analytics).await?;
    recorded.down_for(42, u32::MAX);
    emit(&iam, &[42, 7]).await?;

    // the process dies while Ada keeps failing: it never hands the lead back
    let crashed = consume(&analytics);
    eventually("Ada and Bob are held", async || {
        Ok(pending(&analytics, &bench.key, &group).await? == 2)
    })
    .await?;
    crashed.abort();
    assert!(recorded.all().is_empty());

    // Ada's database is back, Carla registers, and the service restarts under a new reader name
    recorded.down_for(42, 0);
    emit(&iam, &[9]).await?;
    let restarted = consume(&analytics);
    eventually("Ada, Bob, then Carla", async || Ok(recorded.all() == [42, 7, 9])).await?;
    restarted.abort();

    bench.clean(&iam).await
}

// Redis refuses a key that lives 0 ms: the lead lives at least 1 ms, as Laravel Rust counts lifetimes
#[tokio::test]
async fn a_single_reader_reads_with_a_takeover_time_of_zero() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let alone = [
        ("EVENT_STREAM_CONSUMER_SINGLE", "true"),
        ("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", "0"),
    ];
    let analytics = bench.service("analytics", alone).await?;
    let recorded = signups(&analytics).await?;

    let reading = consume(&analytics);
    emit(&iam, &[42]).await?;
    eventually("Ada is recorded", async || Ok(recorded.all() == [42])).await?;
    reading.abort();

    bench.clean(&iam).await
}

#[tokio::test]
async fn a_second_process_waits_while_the_first_reads_then_takes_over() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let alone = [
        ("EVENT_STREAM_CONSUMER_SINGLE", "true"),
        ("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", "1"),
    ];
    let first = bench.service("analytics", alone).await?;
    let name = bench.services[1].clone();
    let second = bench.instance(&name, alone).await?;
    let (by_first, by_second) = (signups(&first).await?, signups(&second).await?);

    let reading = consume(&first);
    eventually("the first process leads", async || {
        lead_taken(&first, &bench.key, &name).await
    })
    .await?;
    let waiting = consume(&second);
    emit(&iam, &[42, 7]).await?;
    eventually("the first records Ada and Bob", async || Ok(by_first.all() == [42, 7])).await?;
    assert!(by_second.all().is_empty());

    reading.abort();
    emit(&iam, &[8]).await?;
    eventually("the second takes over", async || Ok(by_second.all() == [8])).await?;
    waiting.abort();

    bench.clean(&iam).await
}

#[tokio::test]
async fn several_readers_never_take_what_a_living_one_holds() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    let short_takeover = [("EVENT_STREAM_CONSUMER_TAKEOVER_TIME", "1")];
    let first = bench.service("analytics", short_takeover).await?;
    let name = bench.services[1].clone();
    let second = bench.instance(&name, short_takeover).await?;
    let (by_first, by_second) = (signups(&first).await?, signups(&second).await?);
    // recording Ada takes three times as long as the takeover time
    by_first.slow_for(42, Duration::from_secs(3));
    by_second.slow_for(42, Duration::from_secs(3));

    let readers = [consume(&first), consume(&second)];
    emit(&iam, &[42]).await?;
    eventually("Ada is recorded", async || {
        Ok(by_first.all().len() + by_second.all().len() == 1)
    })
    .await?;
    tokio::time::sleep(Duration::from_secs(4)).await;
    readers.iter().for_each(JoinHandle::abort);

    assert_eq!(
        by_first.all().len() + by_second.all().len(),
        1,
        "Ada was recorded twice"
    );

    bench.clean(&iam).await
}

#[tokio::test]
async fn the_wait_between_tries_follows_the_setting() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let iam = bench.service("iam", []).await?;
    // with the default 2, 4 then 8 s, three failures would take 14 s: longer than `eventually` waits
    let analytics = bench
        .service("analytics", [("EVENT_STREAM_CONSUMER_BACKOFF_TIMES", "0")])
        .await?;
    let recorded = signups(&analytics).await?;
    recorded.down_for(42, 3);
    emit(&iam, &[42, 7]).await?;

    let consumer = consume(&analytics);
    eventually("Ada, then Bob", async || Ok(recorded.all() == [42, 7])).await?;
    consumer.abort();

    bench.clean(&iam).await
}

#[tokio::test]
async fn an_unreachable_redis_doesnt_stop_consume() -> laravel::Result<()> {
    let mut bench = Bench::new();
    let analytics = bench
        .service("analytics", [("EVENT_STREAM_TRANSPORT_REDIS_CONNECTION", "down")])
        .await?;

    let consumer = consume(&analytics);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let stopped = consumer.is_finished();
    consumer.abort();

    assert!(!stopped, "stream:consume stopped on the first Redis error");

    bench.clean(&analytics).await
}
