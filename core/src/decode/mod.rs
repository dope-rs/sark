//! Request decoding plans and response encoding contracts.
use core::convert::Infallible;
use std::ops::ControlFlow;

use o3::buffer::{
    pool,
    resident::bound,
};
use sark_http::{
    field::{
        metadata::{
            packed,
            section::{
                self, rules,
                state::{RetainedHead, Selected},
                storage::Fault,
            },
        },
        text,
    },
    method,
    payload::response::status::Code,
};

use crate::{decode::state::admit, route};
use sark_http::request as header;


pub mod dispatch;
pub mod exec;
pub mod request;
pub mod state;

/// Terminal semantic failure while preparing a request head.
#[derive(PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum HeadError<C = Infallible> {
    BadRequest,
    ContentLength(text::IntError),
    Method(method::Error),
    Bind(crate::request::BindError),
    Storage(Fault),
    Slot(header::Tag),
    NotFound,
    Schema(C),
}

impl<C> HeadError<C> {
    pub const fn status(&self) -> Code {
        match self {
            Self::BadRequest
            | Self::ContentLength(_)
            | Self::Method(method::Error::Syntax(_))
            | Self::Bind(_)
            | Self::Storage(_)
            | Self::Slot(_)
            | Self::Schema(_) => Code::BAD_REQUEST,
            Self::NotFound => Code::NOT_FOUND,
            Self::Method(method::Error::Allocation(_)) => Code::INTERNAL_SERVER_ERROR,
        }
    }
}

pub trait Decode<'d> {
    type Prepared: request::Prepared<'d>;
    type Guarded<F: state::Set>: state::body::Flow<F>;
    type Head: request::Head<'d,
            Prepared = Self::Prepared,
            Start: request::Selection<Routed = Self::Guarded<state::Routed>>,
        >;
    type Plan: rules::Policy;
    type Cause;
    type Error<'req>;

    /// Response backing bound; executable adapters require it to outlive their driver.
    type Egress: bound::Bound;

    fn reject<'req>(error: Self::Error<'req>) -> route::Reject;

    fn defer_guarded<G: admit::Payload>(
        request: Self::Guarded<state::Routed>,
    ) -> Self::Guarded<G>;

    fn finish_guarded<F: admit::End>(
        request: Self::Guarded<F>,
    ) -> Result<Self::Guarded<F>, Self::Guarded<F>>;

    /// Routes an admitted request while retaining every decoded field.
    fn try_full(
        &self,
        head: RetainedHead<packed::Decoded, Selected<rules::RetainRaw>>,
    ) -> Result<Self::Head, HeadError<Self::Cause>>;

    fn try_head(
        &self,
        head: RetainedHead<<Self::Plan as section::Policy>::Block, Selected<Self::Plan>>,
    ) -> Result<Self::Head, HeadError<Self::Cause>>;

    fn try_dispatch<D: dispatch::Destination<'d>>(
        &self,
        ready: state::Ready<'d, Self::Prepared>,
        destination: D,
    ) -> Result<D::Output, D::Failure>;
}

/// Routes a native raw head while preserving its compile-time storage prefix.
pub trait Full<'d>: Decode<'d> {
    fn try_prefixed<const PREFIX: usize>(
        &self,
        head: RetainedHead<packed::Decoded<pool::Span, PREFIX>, Selected<rules::RetainRaw<PREFIX>>>,
    ) -> Result<Self::Head, HeadError<Self::Cause>>;
}

/// Decoder capability implemented only by applications with guarded routes.
pub trait Guarded<'d>: Decode<'d> {
    fn try_admit<E, F, G>(
        &self,
        request: request::Guarded<Self::Guarded<F>>,
        encoder: E,
    ) -> Admission<'d, Self, E, F, G>
    where
        E: dispatch::Destination<'d>,
        F: admit::Bodies,
        G: admit::Resolve<F>;
}

#[doc(hidden)]
pub type Admission<'d, D, E, F, G> = ControlFlow<
    <G as admit::Resolve<F>>::Stopped<request::admit::Encoded<'d, E>>,
    <<<D as Decode<'d>>::Prepared as request::Prepared<'d>>::Family as state::Family<
        'd,
        <D as Decode<'d>>::Prepared,
    >>::State<G>,
>;
