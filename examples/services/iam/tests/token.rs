use app::actions::issue_token::token_hash;
use app::models::AccessToken;
use app::rpc::find_user_by_token::find_user_by_token;
use common::iam::rpc::FindUserByToken;
use laravel::model::create;
use laravel::testing::prelude::*;
use laravel::time::ToSpan;
use serde_json::{Value, json};

async fn register_ada(app: &Application) -> i64 {
    let body: Value = app
        .post("/api/v1/register")
        .json(json!({ "name": "Ada", "email": "ada@example.com", "password": "correct-horse" }))
        .await
        .assert_created()
        .json();

    body["id"].as_i64().expect("the id of Ada")
}

async fn owner(token: &str) -> laravel::Result<Option<i64>> {
    find_user_by_token(FindUserByToken { token: token.to_owned() }).await
}

#[laravel::test]
async fn a_token_given_at_login_finds_its_user(app: Application) -> laravel::Result<()> {
    let ada = register_ada(&app).await;

    let body: Value = app
        .post("/api/v1/login")
        .json(json!({ "email": "ada@example.com", "password": "correct-horse" }))
        .await
        .assert_ok()
        .json();
    let token = body["token"].as_str().expect("a token");

    assert_eq!(token.len(), 40);
    assert_eq!(owner(token).await?, Some(ada));

    Ok(())
}

#[laravel::test]
async fn a_wrong_password_or_an_unknown_address_gets_no_token(app: Application) {
    register_ada(&app).await;

    app.post("/api/v1/login")
        .json(json!({ "email": "ada@example.com", "password": "wrong-horse" }))
        .await
        .assert_status(401);
    app.post("/api/v1/login")
        .json(json!({ "email": "bob@example.com", "password": "correct-horse" }))
        .await
        .assert_status(401);
}

#[laravel::test]
async fn an_unknown_token_has_no_user(_app: Application) -> laravel::Result<()> {
    assert_eq!(owner("never-given").await?, None);

    Ok(())
}

#[laravel::test]
async fn an_expired_token_has_no_user(app: Application) -> laravel::Result<()> {
    let ada = register_ada(&app).await;
    let expires_at = laravel::now().timestamp().checked_sub(1.hours())?;
    create!(AccessToken { user_id: ada, token_hash: token_hash("old-token"), expires_at }).await?;

    assert_eq!(owner("old-token").await?, None);

    Ok(())
}
