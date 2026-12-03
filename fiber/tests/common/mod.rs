pub mod chunks;
pub mod client;
pub mod h1;
pub mod h2;
pub mod h3;
pub mod route;
pub mod server;
pub mod support;

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
