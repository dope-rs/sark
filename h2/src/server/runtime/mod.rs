//! Typed HTTP/2 listener topology.

use o3::buffer::storage::Shared;
use crate::server::app::Spec;
use dope::manifold::network::{connection::egress::exec, listener::conn::Ctx};
use o3::buffer::resident;
use sark_http::field::metadata::section::rules;

use crate::conn::{self, event, machine};

#[doc(hidden)]
pub mod app;
pub mod cleartext;
pub(in crate::server) mod input;
pub use input::{Calls, Drain, Event, Read};

#[doc(hidden)]
pub mod modes;
pub mod output;
mod plan;

pub mod startup;

pub use plan::{
    Plan,
    tasks::{Prepared, Tasks},
};

pub type Connection<'d, A, E = event::Ignore, R = ()> = machine::Connection<
    'd,
    crate::ServerRole,
    <A as Spec<'d, R>>::Fields,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;

type Context<'a, 'w, 'd, ID, A, W, B, G = ()> =
    Ctx<'a, 'w, 'd, ID, W, B, (), exec::Guaranteed<<A as Spec<'d, G>>::Egress>>;

#[derive(Debug, Eq, PartialEq)]
pub enum Build<E> {
    Connection(conn::Build),
    App(E),
}
