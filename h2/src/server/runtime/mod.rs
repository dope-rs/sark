//! Typed HTTP/2 listener topology.

use crate::server::app::Spec;
use dope::manifold::network::{connection::egress::exec, listener::conn::Ctx};
use o3::buffer::resident;
use sark_http::field::metadata::section::rules;

use crate::conn::{self, event, machine};

#[doc(hidden)]
pub mod app;
pub mod cleartext;
pub(in crate::server) mod input;

#[doc(hidden)]
pub mod modes;
pub mod output;
mod plan;

pub mod startup;


pub use plan::{
    Plan,
    tasks::{Prepared, Tasks},
};


pub type Connection<'d, A, E = event::Ignore> = machine::Connection<
    'd,
    crate::ServerRole,
    <A as Spec<'d>>::Fields,
    resident::Shared<'d>,
    rules::RejectPush,
    E,
>;

type Context<'a, 'w, 'd, ID, A, W, B> = Ctx<
    'a, 'w, 'd, ID, W, B, (), exec::Guaranteed<<A as Spec<'d>>::Egress>,
>;

#[derive(Debug, Eq, PartialEq)]
pub enum Build<E> {
    Connection(conn::Build),
    App(E),
}
