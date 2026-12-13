//! Protocol-neutral contracts for accepted byte streams.
use core::convert::Infallible;
use o3::buffer::{segments, write};
use sark_http::field::metadata::{block, section::storage::Bytes};
use sark_http::request;

pub mod input;
pub mod machine;

type Prepared<'t, 'o, 'd, D, L> =
    Result<Option<machine::Emission<'t, 'o, 'd, D, L>>, machine::Violation>;

use crate::{
    body::flow,
    request::Projection,
    route::{self, Project, Schema},
};

/// Failure before a carrier committed its successful establishment response.
#[repr(u8)]
pub enum OpenError<E> {
    InvalidRequest(E),
    Length,
    Unsupported,
}

/// Directional disposition causally adjacent to one session action.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Directive {
    Wait,
    Activate,
    FinishOutput,
    FinishSession,
}

/// Established byte-stream owner retained without type erasure.
pub trait Session<'d> {
    fn receive(
        &mut self,
        input: segments::raw::Data<'d, (), Infallible>,
        output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive;

    /// Observes the peer's orderly end of the input direction exactly once.
    fn finish(
        &mut self,
        output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive;

    fn activate(
        &mut self,
        output: write::raw::Slice<'_, &mut usize>,
        scratch: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive;
}

/// Uninhabited session used by generated applications with no duplex routes.
pub enum Never {}

impl<'d> Session<'d> for Never {
    fn receive(
        &mut self,
        _: segments::raw::Data<'d, (), Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        match *self {}
    }

    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        match *self {}
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Directive {
        match *self {}
    }
}

/// Exact duplex constructor consumed by multiplexed carriers.
pub trait Application<'d> {
    type Duplex: Session<'d>;

    /// Extended CONNECT capability of the route language.
    const CONNECT: block::Connect = block::Connect::Disabled;
}

pub trait Construct<S, const FAMILY: usize> {
    type Output;
    fn construct(session: S) -> Self::Output;
}

/// Synchronous admission whose session depends only on the state lifetime.
pub trait Route<'state, State>: Sized {
    type Request: Schema;
    type Session: 'state;

    fn open<'req, 'd, O: request::Source + 'req, B, Ranges: Copy + 'd>(
        request: <Self::Request as Schema>::View<'req, 'd, O, B>,
        state: &'state State,
    ) -> Self::Session
    where
        'd: 'req + 'state,
        Self::Request: Project<'d, B, Ranges>,
        Self::Session: Session<'d>;

    fn try_open<'req, 'd, O: request::Source + 'req, B: 'req, Ranges: Copy + 'd>(
        parsed: &'req <<Self::Request as Schema>::Head as Projection<Self::Request>>::Data<O>,
        body: B,
        state: &'state State,
    ) -> Result<Self::Session, route::Reject>
    where
        'd: 'req + 'state,
        Self::Request: Project<'d, B, Ranges>,
        Self::Session: Session<'d>,
    {
        let view = <Self::Request as Project<'d, B, Ranges>>::try_view::<O>(parsed, body)
            .map_err(<Self::Request as Project<'d, B, Ranges>>::reject)?;
        Ok(Self::open::<O, B, Ranges>(view, state))
    }

    fn try_empty<'d: 'state>(
        head: &<<Self::Request as Schema>::Head as Projection<Self::Request>>::Data<Bytes>,
        state: &'state State,
    ) -> Result<Self::Session, route::Reject>
    where
        for<'value> Self::Request: Project<
                'd,
                &'value mut <<Self::Request as Schema>::Body as flow::Buffer<'d>>::Ready<'state>,
                Infallible,
            >,
        Self::Session: Session<'d>,
    {
        use flow::Buffer;

        let mut body: <<Self::Request as Schema>::Body as Buffer<'d>>::Ready<'state> =
            <<Self::Request as Schema>::Body as Buffer<'d>>::empty_at(&[]);
        Self::try_open::<Bytes, _, Infallible>(head, &mut body, state)
    }
}

const _: () = {
    assert!(core::mem::size_of::<OpenError<Infallible>>() == core::mem::size_of::<u8>());
};
