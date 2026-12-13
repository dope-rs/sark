use core::{convert::Infallible, mem};

use crate::http::{chunk, codec::canned};
use o3::{
    alloc,
    buffer::{
        hold::ranges,
        segments::assembly::{self, total},
    },
};
use ranges::retain;
use sark_core::http::payload::fixed::Body;
use sark_core::{
    body::{self, credit, ingress},
    request, route,
};
use sark_ws::{server, upgrade};

use crate::wire::{InputError, body::Decode, output, parsing::Reason};

#[derive(Debug)]
pub enum Failure {
    BadRequest,
    PayloadTooLarge,
    Admission(body::Error),
    Assembly(assembly::Error),
    Bind(request::BindError),
    Route(route::Reject),
    Upgrade(upgrade::Error),
    Fixed(ingress::Error),
    Chunk(Decode),
    View(retain::Error),
    Ingress(ingress::Error),
    Input(InputError),
    Output(output::Error),
    Pump(crate::pump::Reject),
}

impl From<Infallible> for Failure {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

impl From<upgrade::Error> for Failure {
    fn from(error: upgrade::Error) -> Self {
        Self::Upgrade(error)
    }
}

impl From<ingress::Error> for Failure {
    fn from(error: ingress::Error) -> Self {
        Self::Fixed(error)
    }
}

impl From<Decode> for Failure {
    fn from(error: Decode) -> Self {
        Self::Chunk(error)
    }
}

impl Failure {
    pub fn task_credit<'d>(error: credit::Error) -> Reason<'d> {
        match error {
            credit::Error::ByteLimit { .. } | credit::Error::ChunkLimit { .. } => {
                Reason::capacity(canned::PAYLOAD_TOO_LARGE)
            }
            credit::Error::ByteOverflow { .. }
            | credit::Error::ChunkOverflow { .. }
            | credit::Error::ByteUnderflow { .. }
            | credit::Error::ChunkUnderflow { .. } => {
                Reason::application(canned::INTERNAL_SERVER_ERROR)
            }
        }
    }

    pub fn task_body<'d>(error: body::Error) -> Reason<'d> {
        match error {
            body::Error::TooLarge { .. } | body::Error::Overflow { .. } => {
                Reason::protocol(canned::PAYLOAD_TOO_LARGE)
            }
            body::Error::LengthMismatch { .. }
            | body::Error::InputFinished
            | body::Error::SegmentMismatch => Reason::protocol(canned::BAD_REQUEST),
            body::Error::Credit(error) => Self::task_credit(error),
        }
    }

    pub fn reason<'d>(&self) -> Reason<'d> {
        match self {
            Self::Bind(request::BindError::Retain(_)) => Reason::capacity(canned::BAD_REQUEST),
            Self::Bind(request::BindError::Body(body::Error::Credit(error)))
            | Self::Admission(body::Error::Credit(error)) => Reason {
                body: canned::BAD_REQUEST,
                ..Self::task_credit(*error)
            },
            Self::BadRequest
            | Self::Bind(_)
            | Self::Admission(
                body::Error::LengthMismatch { .. }
                | body::Error::InputFinished
                | body::Error::SegmentMismatch,
            ) => Reason::protocol(canned::BAD_REQUEST),
            Self::Route(error) => Reason::application(match error {
                route::Reject::BadRequest => canned::BAD_REQUEST,
                route::Reject::PayloadTooLarge => canned::PAYLOAD_TOO_LARGE,
                route::Reject::Internal => canned::INTERNAL_SERVER_ERROR,
                route::Reject::Unavailable => canned::SERVICE_UNAVAILABLE,
            }),
            Self::Upgrade(_) => Reason::protocol(Body::new(server::Response::REJECTION)),
            Self::PayloadTooLarge
            | Self::Admission(body::Error::TooLarge { .. } | body::Error::Overflow { .. }) => {
                Reason::protocol(canned::PAYLOAD_TOO_LARGE)
            }
            Self::Fixed(error) | Self::Ingress(error) => Self::ingress(error),
            Self::Chunk(error) => Self::chunk(error),
            Self::Assembly(error) => Self::assembly(error),
            Self::View(error) => Self::view(error),
            Self::Input(error) => Self::input(error),
            Self::Output(error) => error.reason(),
            Self::Pump(_) => Reason::capacity(canned::INTERNAL_SERVER_ERROR),
        }
    }

    fn assembly<'d>(error: &assembly::Error) -> Reason<'d> {
        match error {
            assembly::Error::Metadata(alloc::Error::Exhausted)
            | assembly::Error::Nodes {
                allocation: alloc::Error::Exhausted,
                ..
            }
            | assembly::Error::Descriptors {
                allocation: alloc::Error::Exhausted,
                ..
            }
            | assembly::Error::Total(total::Error::Resident(_)) => {
                Reason::capacity(canned::SERVICE_UNAVAILABLE)
            }
            assembly::Error::Metadata(alloc::Error::Overflow)
            | assembly::Error::Nodes {
                allocation: alloc::Error::Overflow,
                ..
            }
            | assembly::Error::Descriptors {
                allocation: alloc::Error::Overflow,
                ..
            } => Reason::application(canned::INTERNAL_SERVER_ERROR),
            assembly::Error::Total(total::Error::Count(_) | total::Error::Logical(_)) => {
                Reason::protocol(canned::PAYLOAD_TOO_LARGE)
            }
        }
    }

    fn chunk<'d>(error: &Decode) -> Reason<'d> {
        match error {
            Decode::Wire(
                chunk::Error::Limit {
                    axis: chunk::Axis::Body,
                    ..
                }
                | chunk::Error::Overflow {
                    axis: chunk::Axis::Body | chunk::Axis::Size,
                    ..
                },
            )
            | Decode::Range { .. } => Reason::protocol(canned::PAYLOAD_TOO_LARGE),
            Decode::Framing | Decode::Ranges(_) => Reason::protocol(canned::BAD_REQUEST),
            Decode::Wire(
                chunk::Error::Syntax { .. }
                | chunk::Error::Forbidden { .. }
                | chunk::Error::Limit { .. }
                | chunk::Error::Overflow { .. },
            ) => Reason::protocol(canned::BAD_REQUEST),
            Decode::Ingress(error) => Self::ingress(error),
            Decode::Reserve(_) => Reason::capacity(canned::SERVICE_UNAVAILABLE),
        }
    }

    fn view<'d>(error: &retain::Error) -> Reason<'d> {
        match error {
            retain::Error::Metadata(_) | retain::Error::Retain(_) => {
                Reason::capacity(canned::SERVICE_UNAVAILABLE)
            }
        }
    }

    fn ingress<'d>(error: &ingress::Error) -> Reason<'d> {
        match error {
            ingress::Error::Ranges(_) => Reason::protocol(canned::BAD_REQUEST),
            ingress::Error::Storage(_)
            | ingress::Error::Assembly(_)
            | ingress::Error::Metadata(_)
            | ingress::Error::Reserve(_) => Reason::capacity(canned::SERVICE_UNAVAILABLE),
        }
    }

    fn input<'d>(error: &InputError) -> Reason<'d> {
        match error {
            InputError::Range(_) => Reason::protocol(canned::BAD_REQUEST),
            InputError::Storage(_) | InputError::Share(_) => {
                Reason::capacity(canned::SERVICE_UNAVAILABLE)
            }
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Failure>() <= 6 * mem::size_of::<usize>());
    assert!(!mem::needs_drop::<Failure>());
};
