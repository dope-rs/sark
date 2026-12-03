pub mod codec;
pub mod grpc;
pub mod headers;
pub mod messages;

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

type Reported = <Arena as host::raw::Drain>::Reported;
