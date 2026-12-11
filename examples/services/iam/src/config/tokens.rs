use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct Tokens {
    // Token lifetime.
    #[env("IAM_TOKEN_TIME", seconds, default = 2_592_000)]
    pub time: ExactDuration,
}
