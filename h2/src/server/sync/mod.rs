//! Zero-copy synchronous HTTP/2 execution.

pub use dope::core::BranchError;
use o3::alloc;

use crate::{
    conn::{Build, Error},
    frame::numbers,
};

pub mod book;
mod conn;
mod dispatch;
mod endpoint;
mod route;

pub use book::{
    Book,
    driver::{committed, guarded, removed},
    ingress::Input,
    phase::{Entry as InputSlot, HEAD, INPUT, InputVacant, Phase},
};
pub use conn::Conn;
pub use dispatch::{Budget, Dispatch};
pub use endpoint::Endpoint;
#[doc(hidden)]
pub use route::Route;

#[derive(Eq, PartialEq, Debug)]
pub enum Create {
    Connection(Build),
    Book(alloc::Error),
}

pub fn response<O: Copy>(
    error: BranchError<Error, numbers::ErrorCode>,
    owner: O,
    report: &mut impl crate::server::app::Diagnostic<std::convert::Infallible, O>,
) -> numbers::ErrorCode {
    match error {
        BranchError::First(error) => {
            let code = numbers::ErrorCode::from(&error);
            report.diagnostic(owner, crate::server::app::Error::Connection(error));
            code
        }
        BranchError::Second(code) => code,
    }
}
