//! Production-topology HTTP/2 task execution tests.

use std::{net::SocketAddr, ops::ControlFlow, time::Duration};

use o3::depot::arena::slab;
use sark::{Guard, Head};
use sark_core::http::field::{Entry, Pseudo};
use sark_h2::stream;

type Key = slab::raw::Packed<stream::Id, stream::Issuer>;

pub mod apps;
pub mod plain;

pub mod facts;

pub mod server;

pub mod events;
pub mod peer;
pub mod tls;

mod session;
