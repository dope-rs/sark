use core::mem;

use o3::buffer::{segments, storage};
use sark_http::{
    payload,
    payload::response::{declared, dispatch},
};

use crate::route;

pub mod client;
pub mod raw;
pub mod schedule;
pub mod server;
pub mod stream;
pub mod task;

#[doc(hidden)]
pub enum Content<'d, S = core::convert::Infallible> {
    Owned(storage::NonEmpty<Vec<u8>>),
    Retained(segments::Source<'d>),
    Frozen(payload::compress::Frozen),
    Fixed(payload::fixed::Body<'d>),
    Stream(S),
}

pub struct EmptyState;

impl EmptyState {
    pub const REF: &'static Self = &Self;
}

/// The built-in unit request and its input-independent declared reply.
pub struct Declaration<R: ?Sized>(core::marker::PhantomData<fn(&R) -> &R>);

pub trait Route<State>: Sized {
    type Request: route::Project;
    type Kind;
    type Stream<'d>;

    const DECLARATION: Option<Declaration<Self>> = None;

    type Response<'req, 'd>: dispatch::Response<
        'req,
        'd,
        Self,
        Kind = Self::Kind,
        Stream = Self::Stream<'d>,
    >
    where
        'd: 'req,
        State: 'req;

    fn invoke<'req, 'd, 'state>(
        request: <Self::Request as route::Project>::View<'req, 'd>,
        state: &'state State,
    ) -> Self::Response<'req, 'd>
    where
        'state: 'req,
        'd: 'req;
}

impl<D: declared::Spec, State> Route<State> for D {
    type Request = ();
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;

    const DECLARATION: Option<Declaration<Self>> = Some(Declaration(core::marker::PhantomData));

    type Response<'req, 'd>
        = declared::Reply<D>
    where
        'd: 'req,
        State: 'req;

    fn invoke<'req, 'd, 'state>((): (), _: &'state State) -> declared::Reply<D>
    where
        'state: 'req,
        'd: 'req,
    {
        declared::Reply::VALUE
    }
}

const _: [(); 0] = [(); mem::size_of::<EmptyState>()];
