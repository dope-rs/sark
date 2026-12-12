//! Generation-bound, driver-local gRPC client capabilities.

use dope::manifold::client::session::codec::staging;
use dope::manifold::network::client::topology::plan::{External, Plan, Standard};

type Setup<ID> = Plan<ID, { u32::MAX as usize }, Standard, External<staging::Direct>>;

pub mod channel;
#[doc(hidden)]
pub mod conn;
mod driver;
mod error;
pub mod handle;
pub mod ops;
pub mod settings;

pub use driver::Driver;
pub use error::Error;
