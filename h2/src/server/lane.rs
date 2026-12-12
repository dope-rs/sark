use std::marker::PhantomData;

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::map;
use sark_core::{
    deadline::control::Transitions,
    life::{self, session::report::Report},
    manifold::lane,
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{Error, event},
    stream,
};

type Family<T> = PhantomData<fn() -> T>;

pub struct Bundle<'d, ID, M, P, F, E>(Family<(&'d (), ID, M, P, F, E)>);

impl<'d, ID, M, P, F, E> lane::Spec<'d> for Bundle<'d, ID, M, P, F, E>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
    P: Report<conn::Id<'d, ID>, stream::Key, Error>,
    F: rules::Policy,
    E: event::Evidence,
{
    type Conn = conn::Id<'d, ID>;
    type Wire = stream::Key;
    type Key = stream::Key;
    type Fault = Error;
    type Mode = M;
    type Report = P;
    type Timers = M::Observer;
    type Streams = map::Plan;
}

pub trait Plan<'d>:
    lane::Spec<
        'd,
        Wire = stream::Key,
        Key = stream::Key,
        Fault = Error,
        Streams = map::Plan,
        Mode: life::Mode<
            <Self as lane::Spec<'d>>::Conn,
            stream::Key,
            Observer = <Self as lane::Spec<'d>>::Timers,
        >,
        Timers: Transitions<stream::Key>,
    >
{
    type Fields: rules::Policy;
    type Evidence: event::Evidence;
}

impl<'d, ID, M, P, F, E> Plan<'d> for Bundle<'d, ID, M, P, F, E>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
    P: Report<conn::Id<'d, ID>, stream::Key, Error>,
    F: rules::Policy,
    E: event::Evidence,
{
    type Fields = F;
    type Evidence = E;
}
