use core::mem;

use o3::{
    buffer::resident::bound,
    depot::{
        self,
        arena::slab::{self, key},
        map::keyed::exact,
    },
};
use sark_http::{
    payload::response::{
        declared,
        dispatch::{self, route::PolicyOf},
    },
    request,
};

use crate::{request::Projection, route};

pub mod client;
pub mod lane;
pub mod schedule;
pub mod server;
pub mod stream;
pub mod task;

/// One-word generation-bearing identity for a connection-local slot.
pub trait Key: depot::raw::Key<Raw = u64> + exact::Index {
    fn slot(self) -> usize {
        depot::raw::Address::index(self)
    }
}

impl<Tag, const MAX: u32> Key for key::Handle<Tag, MAX> {}

impl<I: Copy + Eq, D: Copy + Eq> Key for slab::raw::Packed<I, D> {}

pub struct EmptyState;

impl EmptyState {
    pub const REF: &'static Self = &Self;
}

pub trait Route<State>: Sized + PolicyOf {
    type Request: route::Schema;
    type Kind;
    type Stream<'d>: dispatch::Extent<Self::Kind>;
    type Bound<'d>: bound::Bound + 'd;
}

type ProjectionError<'d, 'body, R, B, P> = <R as route::Project<'d, B, P>>::Error<'body>;
type Served<T, E, W> = Result<T, (E, W)>;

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

    fn try_invoke<'req, 'body: 'req, O>(
        view: &'req <<Self::Request as route::Schema>::Head as Projection<Self::Request>>::Data<O>,
        body: B,
        app: &'req State,
    ) -> Result<Self::Response<'req>, ProjectionError<'d, 'body, Self::Request, B, Ranges>>
    where
        'd: 'body,
        B: 'body,
        O: request::Source + 'req,
    {
        let request = <Self::Request as route::Project<'d, B, Ranges>>::try_view::<O>(view, body)?;
        Ok(Self::invoke::<O>(request, app))
    }

    fn serve<'req, 'body: 'req, O, W>(
        view: &'req <<Self::Request as route::Schema>::Head as Projection<Self::Request>>::Data<O>,
        body: B,
        app: &'req State,
        writer: W,
    ) -> Served<W::Done, ProjectionError<'d, 'body, Self::Request, B, Ranges>, W>
    where
        'd: 'body,
        B: 'body,
        O: request::Source + 'req,
        W: dispatch::Transaction<'req, 'd, Self::Stream<'d>, Ranges, Self::Kind>,
    {
        match Self::try_invoke::<O>(view, body, app) {
            Ok(reply) => Ok(dispatch::Emit::<'req, 'd, Self, Ranges>::consume(
                reply, writer,
            )),
            Err(error) => Err((error, writer)),
        }
    }
}

impl<D: declared::Spec, State> Route<State> for D {
    type Request = ();
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = <declared::Reply<D> as dispatch::Emit<'d, 'd, D>>::Bound;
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
