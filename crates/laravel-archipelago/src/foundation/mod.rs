pub(crate) mod provider;

use laravel::foundation::ApplicationBuilder;

use crate::rpc::RpcInterceptors;
use crate::stream::StreamInterceptors;

#[derive(Default)]
pub struct Interceptors {
    rpc: RpcInterceptors,
    stream: StreamInterceptors,
}

impl Interceptors {
    pub fn rpc(&mut self, configure: impl FnOnce(&mut RpcInterceptors)) -> &mut Self {
        configure(&mut self.rpc);

        self
    }

    pub fn stream(&mut self, configure: impl FnOnce(&mut StreamInterceptors)) -> &mut Self {
        configure(&mut self.stream);

        self
    }
}

pub trait WithInterceptors {
    #[must_use]
    fn with_interceptors(self, configure: impl FnOnce(&mut Interceptors) + 'static) -> Self;
}

impl WithInterceptors for ApplicationBuilder {
    fn with_interceptors(self, configure: impl FnOnce(&mut Interceptors) + 'static) -> Self {
        self.with_services(move |app| {
            let mut interceptors = Interceptors::default();
            configure(&mut interceptors);

            app.instance(interceptors.rpc);
            app.instance(interceptors.stream);
        })
    }
}
