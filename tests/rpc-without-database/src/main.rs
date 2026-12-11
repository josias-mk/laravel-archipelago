use app::FindUserByToken;
use laravel_archipelago::rpc::answers;

#[answers]
async fn find_user_by_token(message: FindUserByToken) -> laravel::Result<Option<i64>> {
    Ok((message.token == "ada-token").then_some(42))
}

fn main() -> std::process::ExitCode {
    app::configure()
        .with_routing(|routing, _| {
            routing.health("/up");
            routing.routes(|route| {
                route.post("/api/v1/login", || async { "application route" });
            });
        })
        .run()
}
