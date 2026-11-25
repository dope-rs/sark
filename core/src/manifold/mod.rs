use o3::base::Either;
use core::mem;

use o3::buffer::{Residency, resident, segments};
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
pub enum Bytes<'d> {
    Owned(Vec<u8>),
    Retained(resident::Shared<'d>),
    Frozen(payload::compress::Frozen),
    Fixed(payload::fixed::Body<'d>),
}

impl AsRef<[u8]> for Bytes<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Retained(bytes) => bytes.as_ref(),
            Self::Frozen(bytes) => bytes.as_ref(),
            Self::Fixed(bytes) => bytes.as_slice(),
        }
    }
}

impl Residency for Bytes<'_> {
    fn resident(&self) -> usize {
        match self {
            Self::Owned(bytes) => bytes.capacity(),
            Self::Retained(bytes) => bytes.resident(),
            Self::Frozen(bytes) => bytes.resident(),
            Self::Fixed(_) => 0,
        }
    }
}

#[doc(hidden)]
pub type Content<'d> = Either<Bytes<'d>, segments::Chain<resident::Shared<'d>>>;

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
