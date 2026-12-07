use common::iam::events::UserRegistered;
use laravel::testing::prelude::*;
use laravel_archipelago::testing::streams;
use serde_json::json;

#[laravel::test]
async fn registering_announces_the_user(app: Application) {
    let streams = streams::fake().await;

    app.post("/api/v1/register")
        .json(json!({ "name": "Ada", "email": "ada@example.com", "password": "correct-horse" }))
        .await
        .assert_created();

    streams.assert_emitted_where::<UserRegistered>(|event| event.user_id > 0);
}
