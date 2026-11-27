//! Poll-scoped ingress and egress owned by one streaming fiber.
use std::{mem, task::Poll};


use crate::{
    message, metadata,
    server::service::{
        self,
        handler::OutputState,
        task::stream::{Finish, Input, Shape},
    },
};

#[derive(Clone, Copy, Eq, PartialEq)]
enum IngressCardinality {
    Streaming,
    Empty,
    One,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum EgressCardinality {
    Streaming,
    Empty,
    One,
    Excess,
}

#[derive(Default)]
enum Tail {
    #[default]
    Open,
    Ready(metadata::Decoded),
    Seen,
}

pub(super) enum Phase {
    Running,
    Finished(Finish),
    Drained,
}

#[derive(Clone, Copy, Default)]
#[repr(u8)]
pub(in crate::server) enum Events {
    #[default]
    None,
    Input,
    Output,
    Both,
}

pub(in crate::server) struct Exchange<Request, Response, Codec> {
    ingress_cardinality: IngressCardinality,
    message: Option<Request>,
    tail: Tail,
    egress_cardinality: EgressCardinality,
    response: Option<Response>,
    codec: Codec,
    events: Events,
    pub(super) phase: Phase,
}

impl Events {
    const fn input(self) -> Self {
        match self {
            Self::None | Self::Input => Self::Input,
            Self::Output | Self::Both => Self::Both,
        }
    }

    const fn output(self) -> Self {
        match self {
            Self::None | Self::Output => Self::Output,
            Self::Input | Self::Both => Self::Both,
        }
    }
}

impl<Request, Response, Codec> Exchange<Request, Response, Codec> {
    pub(in crate::server) const fn new(codec: Codec, shape: Shape) -> Self {
        Self {
            ingress_cardinality: match shape {
                Shape::Client | Shape::Bidi => IngressCardinality::Streaming,
                Shape::Unary | Shape::Server => IngressCardinality::Empty,
            },
            message: None,
            tail: Tail::Open,
            egress_cardinality: match shape {
                Shape::Server | Shape::Bidi => EgressCardinality::Streaming,
                Shape::Unary | Shape::Client => EgressCardinality::Empty,
            },
            response: None,
            codec,
            events: Events::None,
            phase: Phase::Running,
        }
    }

    pub(in crate::server) fn push<'d>(
        &mut self,
        frame: message::Frame<'d>,
    ) -> Result<(), crate::Status>
    where
        Codec: crate::Codec<Owned<'d> = Request>,
    {
        if self.message.is_some() || !matches!(self.tail, Tail::Open) {
            return Err(crate::Status::from_code(crate::Code::Internal));
        }
        if self.ingress_cardinality == IngressCardinality::One {
            return Err(crate::Status::from_code(crate::Code::InvalidArgument));
        }
        let message = Codec::decode_frame(&mut self.codec, frame)?;
        if self.ingress_cardinality == IngressCardinality::Empty {
            self.ingress_cardinality = IngressCardinality::One;
        }
        self.message = Some(message);
        Ok(())
    }

    pub(in crate::server) fn close(
        &mut self,
        trailers: metadata::Decoded,
    ) -> Result<(), crate::Status> {
        if !matches!(self.tail, Tail::Open)
            || self.ingress_cardinality == IngressCardinality::Empty
        {
            return Err(crate::Status::from_code(crate::Code::InvalidArgument));
        }
        self.tail = Tail::Ready(trailers);
        Ok(())
    }

    pub(in crate::server) fn drive(
        &mut self,
        ready: Poll<()>,
        reply: &mut service::Response<'_>,
    ) -> OutputState
    where
        Codec: crate::Codec<Encode = Response>,
    {
        let Some(message) = self.response.as_ref() else {
            return match mem::replace(&mut self.phase, Phase::Drained) {
                Phase::Finished(finish) => {
                    match self.egress_cardinality {
                        EgressCardinality::Excess => {
                            drop(finish);
                            reply.finish_with(crate::Status::from_code(crate::Code::Internal));
                        }
                        EgressCardinality::Empty if finish.status.code() == crate::Code::Ok => {
                            drop(finish);
                            reply.finish_with(crate::Status::from_code(crate::Code::Internal));
                        }
                        EgressCardinality::Streaming
                        | EgressCardinality::Empty
                        | EgressCardinality::One => {
                            *reply.trailers_mut() = finish.trailers;
                            reply.finish_with(finish.status);
                        }
                    }
                    OutputState::Complete
                }
                phase @ (Phase::Running | Phase::Drained) => {
                    self.phase = phase;
                    OutputState::Pending
                }
            };
        };
        if self.egress_cardinality == EgressCardinality::Excess {
            self.response = None;
            reply.finish_with(crate::Status::from_code(crate::Code::Internal));
            return OutputState::Complete;
        }
        if ready.is_pending() {
            return OutputState::Blocked;
        }
        match reply.try_encode(&mut self.codec, message) {
            Ok(Poll::Ready(())) => {
                self.response = None;
                OutputState::Produced
            }
            Ok(Poll::Pending) => OutputState::Blocked,
            Err(status) => {
                self.response = None;
                reply.finish_with(status);
                OutputState::Complete
            }
        }
    }

    pub(in crate::server) fn receive(&mut self) -> Poll<Input<Request>> {
        if let Some(message) = self.message.take() {
            self.events = self.events.input();
            return Poll::Ready(Input::Message(message));
        }
        match mem::take(&mut self.tail) {
            Tail::Open => Poll::Pending,
            Tail::Ready(trailers) => {
                self.tail = Tail::Seen;
                Poll::Ready(Input::Closed(trailers))
            }
            Tail::Seen => {
                self.tail = Tail::Seen;
                Poll::Pending
            }
        }
    }

    pub(in crate::server) fn send(&mut self, message: Response) -> Result<(), Response> {
        if self.response.is_some() {
            return Err(message);
        }
        let next = match self.egress_cardinality {
            EgressCardinality::Streaming => EgressCardinality::Streaming,
            EgressCardinality::Empty => EgressCardinality::One,
            EgressCardinality::One | EgressCardinality::Excess => EgressCardinality::Excess,
        };
        self.response = Some(message);
        self.egress_cardinality = next;
        self.events = self.events.output();
        Ok(())
    }

    pub(in crate::server) fn wake(&mut self) {
        self.events = self.events.output();
    }

    pub(in crate::server) fn take_events(&mut self) -> Events {
        mem::take(&mut self.events)
    }
}

const _: () = assert!(core::mem::size_of::<Events>() == core::mem::size_of::<bool>());
