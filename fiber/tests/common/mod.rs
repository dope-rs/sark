pub mod chunks;
pub mod client;
pub mod h1;
pub mod h2;
pub mod h3;
pub mod route;
pub mod server;
pub mod support;

use dope::core::dope_sys::table::token::host;
use dope::core::driver::{retained::flight::Arena, route::{Identity, KeyTag}};
use o3::base::cell::region::Seed;
use sark_fiber::Throughput;
use sark_h1::server::run;
use server::{DATE_UPDATER_ID, HTTP_LISTENER_ID};

type Reported = <Arena as host::raw::Drain>::Reported;
type Grant<'d, const ID: u8> = Seed<'d, <KeyTag<ID> as Identity>::Path>;

type Topology = run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>;
