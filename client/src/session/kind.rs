use std::convert::Infallible;

use dope::core::driver::route::Identity;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;

use crate::{
    channel::{
        Port,
        dynamic::{self, origin},
    },
    config::report,
};

#[doc(hidden)]
pub trait Kind<'d, ID: Identity> {
    type Error;
    type Failure;
    type State;
    type Tag;
}

impl<'w, 'd, ID: Identity, W: wire::Spec + 'w, F: 'w> Kind<'d, ID> for Port<'w, 'd, ID, W, F>
where
    F: report::raw::Policy<terminal::Error<'w, W>>,
{
    type Error = terminal::Error<'w, W>;
    type Failure = F;
    type State = F::State<'d>;
    type Tag = ();
}

impl<'d, ID: Identity> Kind<'d, ID> for dynamic::Port<'d, ID> {
    type Error = Infallible;
    type Failure = report::Never;
    type State = <report::Never as report::raw::Policy<Infallible>>::State<'d>;
    type Tag = origin::Index<ID>;
}
