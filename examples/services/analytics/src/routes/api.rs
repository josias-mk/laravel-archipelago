use common::foundation::auth::TrustedIdentity;
use laravel::auth::Authenticate;
use laravel::prelude::*;

use crate::http::handlers::metrics;

pub fn routes(route: &mut Router) {
    route.middleware(Authenticate::via::<TrustedIdentity>()).group(|route| {
        route.get("/v1/metrics", metrics::show);
    });
}
