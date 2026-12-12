use std::marker::PhantomData;

use dope_quic::{
    conn::id,
    stream::{Recv, release},
    wire::stream::Id,
};
use o3::depot::{arena::slab::key, map};
use sark_core::{
    deadline::control,
    life::{self, session::report::Report},
    manifold::lane,
};

use crate::{
    conn::Error,
    manifold::{requests, server},
};

type Family<T> = PhantomData<fn() -> T>;

pub(super) struct Bundle<'d, A, L, D, B, const ID: u8>(Family<(&'d (), A, L, D, B)>);

impl<'d, A, L, D, B, const ID: u8> lane::Spec<'d> for Bundle<'d, A, L, D, B, ID>
where
    L: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + Report<id::Handle<id::Driver<'d>, ID>, Id, Error>,
{
    type Conn = id::Handle<id::Driver<'d>, ID>;
    type Wire = Id;
    type Key = key::Handle<requests::Tag>;
    type Fault = Error;
    type Mode = L;
    type Report = L;
    type Timers = D;
    type Streams = map::Plan;
}

pub trait Plan<'d, const ID: u8>:
    lane::Spec<
        'd,
        Conn = id::Handle<id::Driver<'d>, ID>,
        Wire = Id,
        Key = key::Handle<requests::Tag>,
        Fault = Error,
        Streams = map::Plan,
        Mode: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = Self::Retention>
                  + Report<id::Handle<id::Driver<'d>, ID>, Id, Error>,
        Report = <Self as lane::Spec<'d>>::Mode,
        Timers: control::State<'d, key::Handle<requests::Tag>>,
    >
{
    type App: server::raw::Application<'d, ID>;
    type Recv: Recv;
    type Retention: release::Mode;
}

impl<'d, A, L, D, B, const ID: u8> Plan<'d, ID> for Bundle<'d, A, L, D, B, ID>
where
    A: server::raw::Application<'d, ID>,
    L: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention: release::Mode>
        + Report<id::Handle<id::Driver<'d>, ID>, Id, Error>,
    D: control::State<'d, key::Handle<requests::Tag>>,
    B: Recv,
{
    type App = A;
    type Recv = B;
    type Retention = L::Retention;
}
