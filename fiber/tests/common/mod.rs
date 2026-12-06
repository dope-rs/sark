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

pub fn expect<B: std::fmt::Debug, T, E: std::fmt::Debug, X: std::fmt::Debug, Report>(
    _: &mut Report,
    outcome: dope::core::client::provider::Finished<'_, B, T, E, X>,
) -> T {
    outcome
        .map_err(|failure| failure.cause)
        .expect("server execution")
}
