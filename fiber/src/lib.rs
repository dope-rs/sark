//! Fiber application, transport, and scheduling over Sark protocol crates.

pub use dope_fiber::{self, dope};
#[doc(hidden)]
pub use o3;

#[doc(hidden)]
pub use sark_core;
pub use sark_core::{manifold::EmptyState, request};
#[doc(hidden)]
pub use sark_h1;
#[doc(hidden)]
pub use sark_http;
pub use sark_task;

mod config;
pub mod fiber;
pub mod files;
pub mod manifold;
pub mod run;
pub mod server;

pub use config::Config;
pub use dope::{
    core::driver::{
        self,
        route::{Identity, KeyTag},
    },
    manifold::timing::{Balanced, Policy, Throughput},
    net::{tcp, tcp::Tcp},
};
pub use dope_fiber::fiber;
pub use sark_gen::{
    define_cleartext_route, define_route, define_router, define_task_route, duplex, handler,
    header_name, request, response, serve, static_response,
};

use dope::core::ring::{Engine, Spec};

type Reported = <Engine as Spec>::Reported;
