dope_fiber::probe!(dope_fiber);

pub mod chunks;
pub mod client;
pub mod h1;
pub mod h2;
pub mod h3;
pub mod route;
pub mod server;
pub mod support;

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::ring::{Engine, Spec};
use o3::base::cell::region::Seed;
use sark_fiber::Throughput;
use sark_h1::server::run;
use server::{DATE_UPDATER_ID, HTTP_LISTENER_ID};

type Reported = <Engine as Spec>::Reported;
type Grant<'d, const ID: u8> = Seed<'d, <KeyTag<ID> as Identity>::Path>;

type Topology = run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>;
