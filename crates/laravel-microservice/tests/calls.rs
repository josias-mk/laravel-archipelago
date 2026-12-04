mod common;

use laravel::testing::prelude::*;
use laravel::time::ToSpan;
use laravel_microservice::WithInterceptors;
use laravel_microservice::rpc::{self, Call, Message, RpcInterceptor, Unavailable};
use laravel_microservice::testing;

use crate::common::{Grants, GrantsV2, grants, service};

fn analytics() -> Application {
    service("analytics").create()
}

#[laravel::test(app = analytics)]
async fn iam_tells_the_permissions_of_ada_and_bob(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    assert_eq!(
        rpc::send(Grants { user_id: 42 }).await?,
        Some(vec!["analytics.signups.read".to_owned()])
    );
    assert_eq!(rpc::send(Grants { user_id: 7 }).await?, Some(vec![]));
    assert_eq!(rpc::send(Grants { user_id: 99 }).await?, None);

    calls.assert_sent::<Grants>(|message| message.user_id == 42);
    calls.assert_sent_count(3);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_message_that_breaks_its_rules_does_not_leave(_app: Application) {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    let error = rpc::send(Grants { user_id: 0 })
        .await
        .expect_err("user 0 breaks min_value(1)");

    assert_eq!(error.status().as_u16(), 422);
    calls.assert_nothing_sent();
}

#[laravel::test(app = analytics)]
async fn a_remembered_answer_is_not_asked_again_until_forgotten(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    for _ in 0..2 {
        let answer = rpc::send(Grants { user_id: 42 })
            .remember("iam:grants:42", 7.days())
            .await?;

        assert_eq!(answer, Some(vec!["analytics.signups.read".to_owned()]));
    }
    calls.assert_sent_count(1);

    rpc::forget("iam:grants:42").await?;
    rpc::send(Grants { user_id: 42 })
        .remember("iam:grants:42", 7.days())
        .await?;
    calls.assert_sent_count(2);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_remembered_answer_is_asked_again_once_its_time_is_over(app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    rpc::send(Grants { user_id: 42 })
        .remember("iam:grants:42", 7.days())
        .await?;
    app.travel(6.days());
    rpc::send(Grants { user_id: 42 })
        .remember("iam:grants:42", 7.days())
        .await?;
    calls.assert_sent_count(1);

    app.travel(2.days());
    rpc::send(Grants { user_id: 42 })
        .remember("iam:grants:42", 7.days())
        .await?;
    calls.assert_sent_count(2);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_remembered_answer_outlives_the_fake_that_answered_it(_app: Application) -> laravel::Result<()> {
    {
        let calls = testing::rpc::fake().await;
        calls.answer::<Grants>(grants);
        rpc::send(Grants { user_id: 42 })
            .remember("iam:grants:42", 7.days())
            .await?;
    }

    let calls = testing::rpc::fake().await;
    let answer = rpc::send(Grants { user_id: 42 })
        .remember("iam:grants:42", 7.days())
        .await?;

    assert_eq!(answer, Some(vec!["analytics.signups.read".to_owned()]));
    calls.assert_nothing_sent();

    Ok(())
}

#[laravel::test(app = analytics)]
async fn an_empty_list_is_remembered(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    for _ in 0..2 {
        let answer = rpc::send(Grants { user_id: 7 })
            .remember("iam:grants:7", 7.days())
            .await?;

        assert_eq!(answer, Some(vec![]));
    }
    calls.assert_sent_count(1);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn no_answer_is_not_remembered(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    for _ in 0..2 {
        let answer = rpc::send(Grants { user_id: 99 })
            .remember("iam:grants:99", 7.days())
            .await?;

        assert_eq!(answer, None);
    }
    calls.assert_sent_count(2);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn an_answer_kept_for_no_time_is_not_kept_and_answers_nothing(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    for _ in 0..2 {
        let answer = rpc::send(Grants { user_id: 42 })
            .remember_until("iam:grants:42", |_| 0.seconds())
            .await?;

        assert_eq!(answer, None);
    }
    calls.assert_sent_count(2);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_second_fake_hands_back_to_the_first_when_dropped(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);
    {
        let inner = testing::rpc::fake().await;
        inner.answer::<Grants>(|_: &Grants| Some(vec![]));

        assert_eq!(rpc::send(Grants { user_id: 42 }).await?, Some(vec![]));
    }

    assert_eq!(
        rpc::send(Grants { user_id: 42 }).await?,
        Some(vec!["analytics.signups.read".to_owned()])
    );
    calls.assert_sent_count(1);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn after_ada_loses_her_role_iam_answers_an_empty_list(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(
        testing::rpc::sequence()
            .push(Some(vec!["analytics.signups.read".to_owned()]))
            .push(Some(vec![])),
    );

    for _ in 0..2 {
        let answer = rpc::send(Grants { user_id: 42 })
            .remember("iam:grants:42", 7.days())
            .await?;

        assert_eq!(answer, Some(vec!["analytics.signups.read".to_owned()]));
    }
    rpc::forget("iam:grants:42").await?;
    let answer = rpc::send(Grants { user_id: 42 })
        .remember("iam:grants:42", 7.days())
        .await?;

    assert_eq!(answer, Some(vec![]));
    calls.assert_sent_count(2);

    Ok(())
}

#[laravel::test(app = analytics)]
async fn a_sequence_without_answers_left_fails_the_call(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(testing::rpc::sequence().push(Some(vec![])));

    rpc::send(Grants { user_id: 7 }).await?;
    let error = rpc::send(Grants { user_id: 7 })
        .await
        .expect_err("the sequence has one answer");

    assert!(error.to_string().contains("no answers left"), "{error}");

    Ok(())
}

#[laravel::test(app = analytics)]
async fn iam_down_makes_the_call_unavailable(_app: Application) {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(testing::rpc::unavailable());

    let error = rpc::send(Grants { user_id: 42 }).await.expect_err("iam is down");

    assert!(error.is::<Unavailable>(), "{error}");
    assert_eq!(error.status().as_u16(), 503);
}

#[laravel::test(app = analytics)]
async fn bob_is_not_asked_when_only_ada_signs_in(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    rpc::send(Grants { user_id: 42 }).await?;

    calls.assert_not_sent::<Grants>(|message| message.user_id == 7);

    Ok(())
}

// stamps the calls leaving analytics, as a tracing interceptor would...
struct StampService;

impl RpcInterceptor for StampService {
    fn outgoing(&self, call: &mut Call) {
        call.headers.insert("x-caller".to_owned(), "analytics".to_owned());
    }
}

fn analytics_stamping_calls() -> Application {
    service("analytics")
        .with_interceptors(|interceptors| {
            interceptors.rpc(|rpc| {
                rpc.append(StampService);
            });
        })
        .create()
}

#[laravel::test(app = analytics_stamping_calls)]
async fn a_faked_call_still_goes_through_the_interceptors(_app: Application) -> laravel::Result<()> {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    rpc::send(Grants { user_id: 42 }).await?;

    assert_eq!(
        calls.sent()[0].headers.get("x-caller").map(String::as_str),
        Some("analytics")
    );

    Ok(())
}

#[laravel::test(app = analytics)]
#[should_panic(expected = "calls without a fake answer: iam grants version 2")]
async fn a_call_without_a_fake_answer_fails_the_test(_app: Application) {
    let calls = testing::rpc::fake().await;
    calls.answer::<Grants>(grants);

    let error = rpc::send(GrantsV2 {
        user_id: 42,
        service: "analytics".to_owned(),
    })
    .await;

    assert!(error.is_err());
}

#[laravel::test]
fn a_message_is_addressed_by_its_service_its_name_and_its_version() {
    assert_eq!((Grants::SERVICE, Grants::NAME, Grants::VERSION), ("iam", "grants", 1));
    assert_eq!(
        (GrantsV2::SERVICE, GrantsV2::NAME, GrantsV2::VERSION),
        ("iam", "grants", 2)
    );
}
