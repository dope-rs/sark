use core::{convert::Infallible, marker::PhantomData, mem};

use o3::buffer::{resident::bound, segments, storage};
use sark_http::{
    payload::response::{declared, dispatch},
    payload::{compress, fixed},
    request,
};

use crate::route;

pub mod client;
pub mod raw;
pub mod schedule;
pub mod server;
pub mod stream;
pub mod task;

#[doc(hidden)]
pub enum Content<'d, S = Infallible> {
    Owned(storage::NonEmpty<Vec<u8>>),
    Allocated(storage::NonEmpty<storage::Owned>),
    Complete(storage::Exact),
    Retained(segments::raw::Data<'d>),
    Frozen(compress::Frozen),
    Fixed(fixed::Body<'d>),
    Stream(S),
}

pub struct EmptyState;

impl EmptyState {
    pub const REF: &'static Self = &Self;
}

/// The built-in unit request and its input-independent declared reply.
pub struct Declaration<R: ?Sized>(PhantomData<fn(&R) -> &R>);

pub trait Route<State>: Sized {
    type Request: route::Schema;
    type Kind;
    type Stream<'d>: dispatch::Extent<Self::Kind>;
    type Bound<'d>: bound::Bound + 'd;

    const DECLARATION: Option<Declaration<Self>> = None;
}

pub trait Invoke<'d, State, B, Ranges: Copy + 'd = ()>:
    Route<State, Request: route::Project<'d, B, Ranges>>
{
    type Response<'req>: dispatch::Emit<
            'req,
            'd,
            Self,
            Ranges,
            Kind = Self::Kind,
            Stream = Self::Stream<'d>,
            Bound = Self::Bound<'d>,
        >
    where
        'd: 'req,
        State: 'req;

    fn invoke<'req, 'state, O: request::Source + 'req>(
        request: <Self::Request as route::Schema>::View<'req, 'd, O, B>,
        state: &'state State,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req;
}

impl<D: declared::Spec, State> Route<State> for D {
    type Request = ();
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = <declared::Reply<D> as dispatch::Emit<'d, 'd, D>>::Bound;

    const DECLARATION: Option<Declaration<Self>> = Some(Declaration(PhantomData));
}

impl<'d, D: declared::Spec, State, Ranges: Copy + 'd>
    Invoke<'d, State, &mut crate::body::Len, Ranges> for D
{
    type Response<'req>
        = declared::Reply<D>
    where
        'd: 'req,
        State: 'req;

    fn invoke<'req, 'state, O: request::Source + 'req>(
        (): (),
        _: &'state State,
    ) -> declared::Reply<D>
    where
        'state: 'req,
        'd: 'req,
    {
        declared::Reply::VALUE
    }
}

const _: [(); 0] = [(); mem::size_of::<EmptyState>()];
