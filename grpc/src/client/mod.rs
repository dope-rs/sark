use crate::protocol::section;
use o3::buffer::{resident, storage::Shared};
use sark_h2::{ClientRole, conn::machine};

type Connection<'d> =
    machine::Connection<'d, ClientRole, section::Plan, Shared<resident::State<'d>>>;

pub(crate) mod state;

pub mod config;
pub mod io;
pub mod manifold;
pub mod receive;
pub mod session;
