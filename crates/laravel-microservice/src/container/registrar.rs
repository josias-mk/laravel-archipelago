use std::sync::MutexGuard;

use laravel::container::Registrar;

use crate::rpc::RpcDrivers;
use crate::rpc::drivers::rpc_drivers;
use crate::stream::StreamDrivers;
use crate::stream::drivers::stream_drivers;

pub trait RegistrarExt {
    fn rpc(&mut self) -> MutexGuard<'static, RpcDrivers>;

    fn stream(&mut self) -> MutexGuard<'static, StreamDrivers>;
}

impl RegistrarExt for Registrar {
    fn rpc(&mut self) -> MutexGuard<'static, RpcDrivers> {
        rpc_drivers()
    }

    fn stream(&mut self) -> MutexGuard<'static, StreamDrivers> {
        stream_drivers()
    }
}
