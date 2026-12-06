mod config;
mod console;
mod container;
mod foundation;
pub mod rpc;
pub mod stream;
pub mod testing;

pub use config::Microservice;
pub use container::registrar::RegistrarExt;
pub use foundation::provider::MicroserviceServiceProvider;
pub use foundation::{Interceptors, WithInterceptors};

#[doc(hidden)]
pub mod __private {
    pub use inventory;
    pub use serde_json;

    pub use crate::config::backoff_times;
}
