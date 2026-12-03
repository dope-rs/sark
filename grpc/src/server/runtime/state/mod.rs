use crate::server::Lease;

mod error;
pub(in crate::server) mod lanes;
pub mod raw;
pub(in crate::server) mod storage;
mod store;
pub use error::Error;
pub use store::Store;

pub struct State<'bank, 'd, Route, P: Iterator, T = ()> {
    pub(in crate::server) storage: storage::raw::Lazy<Store<'d, Route, P, T>>,
    pub(in crate::server) active: Lease<'bank>,
}
