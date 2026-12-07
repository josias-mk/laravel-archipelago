use laravel::config::Section;

#[derive(Clone, Section)]
pub struct Gateway {
    #[env("GATEWAY_SECRET", required)]
    pub secret: String,
}
