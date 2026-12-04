use std::sync::MutexGuard;

use laravel::container::Registrar;

use crate::rpc::RpcDrivers;
use crate::rpc::drivers::rpc_drivers;

pub trait RegistrarExt {
    fn rpc(&mut self) -> MutexGuard<'static, RpcDrivers>;
}

impl RegistrarExt for Registrar {
    fn rpc(&mut self) -> MutexGuard<'static, RpcDrivers> {
        rpc_drivers()
    }
}
