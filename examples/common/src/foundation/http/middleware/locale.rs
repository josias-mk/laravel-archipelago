use laravel::context;
use laravel::http::{Next, Request, Response, middleware};

#[middleware]
pub async fn set_locale(request: Request, next: Next) -> laravel::Result<Response> {
    // "fr-FR,fr;q=0.9,en;q=0.8" resolves to "fr".
    let locale = request
        .header("accept-language")
        .and_then(|header| header.split([',', ';', '-']).next())
        .map(str::trim)
        .filter(|tag| !tag.is_empty())
        .unwrap_or("en");

    context::add("locale", locale);

    Ok(next.run(request).await)
}
