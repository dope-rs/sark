//! Linear H1 application binding after listener validation.

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::handler;
use dope::manifold::network::wire;
use dope::net::link::egress::data;
use o3::alloc;
use sark_core::duplex;

use crate::server::deadline::{self, policies};
use sark_http::field::date;

#[derive(Clone, Copy, Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Deadline(deadline::BindError),
}

/// A cold generated application that becomes runnable for one exact driver.
pub trait Bind<'w, 'd: 'w, ID: Identity>: Sized {
    type Wire: wire::Spec;
    type Input;
    type Egress: data::raw::Payload<'d> + 'd;
    type Error;
    type Application<'c, D>: handler::Application<
            'w,
            'd,
            ID,
            Wire = Self::Wire,
            Input = Self::Input,
            Egress = Self::Egress,
        > + duplex::Application<'d>
    where
        'd: 'c,
        D: policies::Policy<'d, ID>;

    fn try_bind<'c, D>(
        self,
        binding: driver::Binding<'d>,
        deadline: D,
        clock: &'c date::Clock,
    ) -> Result<Self::Application<'c, D>, Self::Error>
    where
        'd: 'c,
        D: policies::Policy<'d, ID>;
}
