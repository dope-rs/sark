use std::{convert::Infallible, marker::PhantomData};

use dope::core::driver::route::Identity;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;

use o3::depot;

use crate::{
    channel::{Port, dynamic},
    config::report,
};

#[doc(hidden)]
pub trait Kind<'d, ID: Identity> {
    type Error;
    type Failure;
    type State;
    type Tag;
}

impl<'w, 'd, ID: Identity, W: wire::Spec + 'w, F, P: 'd> Kind<'d, ID> for Port<'w, 'd, ID, W, F, P>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Error = terminal::Error<'w, W>;
    type Failure = F;
    type State = F::State<'d>;
    type Tag = PhantomData<P>;
}

impl<'d, ID: Identity, P: 'd, N: 'd> Kind<'d, ID> for dynamic::Port<'d, ID, P, N> {
    type Error = Infallible;
    type Failure = report::Never;
    type State = <report::Never as report::Policy<Infallible>>::State<'d>;
    type Tag = depot::raw::Published<'d, (P, N)>;
}
