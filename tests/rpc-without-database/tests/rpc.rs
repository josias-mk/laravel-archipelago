use app::{FindUserByToken, user_of_token};
use laravel::testing::prelude::*;
use laravel_archipelago::testing::rpc;

#[laravel::test]
async fn the_gateway_asks_iam_without_a_database(_app: Application) -> laravel::Result<()> {
    let calls = rpc::fake().await;
    calls.answer::<FindUserByToken>(|_message: &FindUserByToken| Some(42));

    assert_eq!(user_of_token("ada-token").await?, Some(42));
    calls.assert_sent::<FindUserByToken>(|message| message.token == "ada-token");

    Ok(())
}
