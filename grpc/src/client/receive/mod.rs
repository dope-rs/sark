//! Client response values and receive-side assembly.
use std::mem::{align_of, replace, size_of};

use dope::core::driver::schedule::ready::wake::table;
use o3::depot::arena::slab::{self, key};

use crate::{
    Reason,
    client::state::{
        calls,
        ticket::{Consume, Ticket},
    },
    message, metadata,
};

pub(in crate::client) mod assemble;
pub(crate) mod budget;
mod claims;
mod sealed;

pub(in crate::client) use claims::Claims;
pub(crate) use claims::Error;
use claims::{Completion, EventTag, Node, Stream, Tail};
pub(in crate::client) use sealed::{Progress, Sealed};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::client) struct Index(usize);

impl Index {
    pub(in crate::client) const fn index(self) -> usize {
        self.0
    }
}

const _: () = {
    assert!(size_of::<Index>() == size_of::<usize>());
    assert!(align_of::<Index>() == align_of::<usize>());
};

pub struct UnaryResult<'d> {
    pub metadata: metadata::Decoded,
    pub message: Option<message::Frame<'d>>,
    pub status: crate::Status,
}

impl<'d> UnaryResult<'d> {
    fn take_payload(&mut self) -> Result<message::Frame<'d>, crate::Status> {
        if self.status.code() != crate::Code::Ok {
            return Err(replace(&mut self.status, crate::Status::ok()));
        }
        match self.message.take() {
            Some(frame) => Ok(frame),
            None => Err(crate::Status::new(
                crate::Code::Internal,
                Reason::UnaryResponse,
            )),
        }
    }
}

pub trait Decode<'d, D: crate::Codec>: Sealed {
    type Output;

    fn into_decoded(self, codec: &mut D) -> Result<Self::Output, crate::Status>;
}

impl<'d, D: crate::Codec> Decode<'d, D> for UnaryResult<'d> {
    type Output = D::Decode<'d>;

    fn into_decoded(mut self, codec: &mut D) -> Result<Self::Output, crate::Status> {
        let frame = self.take_payload()?;
        drop(self);
        codec.decode(frame)
    }
}

type Response<'d> = Decoded<message::Frame<'d>>;

/// One value delivered by an affine response stream.
pub enum Decoded<T> {
    Headers { metadata: metadata::Decoded },
    Message { message: T },
    Trailers { status: crate::Status },
}

impl<'d, D: crate::Codec> Decode<'d, D> for Decoded<message::Frame<'d>> {
    type Output = Decoded<D::Decode<'d>>;

    fn into_decoded(self, codec: &mut D) -> Result<Self::Output, crate::Status> {
        Ok(match self {
            Self::Headers { metadata } => Decoded::Headers { metadata },
            Self::Message { message } => Decoded::Message {
                message: codec.decode(message)?,
            },
            Self::Trailers { status } => {
                if status.code() != crate::Code::Ok {
                    return Err(status);
                }
                Decoded::Trailers { status }
            }
        })
    }
}

#[derive(Debug)]
pub(crate) enum UnaryTag {}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct UnaryKey(key::Handle<UnaryTag>);

impl UnaryKey {
    pub(in crate::client) const fn slot(self) -> Index {
        Index(self.0.index() as usize)
    }
}

#[derive(Debug)]
pub(crate) enum StreamTag {}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct StreamKey(key::Handle<StreamTag>);

impl StreamKey {
    pub(in crate::client) const fn slot(self, offset: usize) -> Index {
        Index(offset + self.0.index() as usize)
    }
}

pub(in crate::client) enum Cancel {
    Missing,
    Complete(Index),
}

const _: () = {
    assert!(size_of::<UnaryKey>() == size_of::<key::Handle<UnaryTag>>());
    assert!(align_of::<UnaryKey>() == align_of::<key::Handle<UnaryTag>>());
    assert!(size_of::<StreamKey>() == size_of::<key::Handle<StreamTag>>());
    assert!(align_of::<StreamKey>() == align_of::<key::Handle<StreamTag>>());
};

impl<'d> Ticket<'d> for UnaryKey {
    type Ready<'a>
        = slab::raw::Occupied<'a, claims::Delivery<UnaryResult<'d>>, claims::ReadyTag>
    where
        'd: 'a;

    fn consumed<const SEND: bool>() -> crate::Reason {
        crate::Reason::UnaryConsumed
    }

    fn reserve(claims: &mut Claims<'d>) -> Result<(Self, calls::Target), crate::Status> {
        let slot = slab::raw::Vacant::try_new(&mut claims.completions)
            .map_err(|cause| crate::Status::claim(Error::UnaryCapacity(cause)))?;
        let key = Self(slot.insert(Completion::Pending(None)));
        Ok((key, calls::Target::Unary(key)))
    }

    fn poll<'a, 'wait, const LIVE: bool>(
        self,
        input: &'a mut assemble::Assembler<'d>,
        waiters: &'wait table::Table<'d>,
    ) -> Result<Progress<'wait, 'd, Self::Ready<'a>>, crate::Status> {
        let claims = &mut input.claims;
        let fault = &mut input.fault;
        let claim = match slab::raw::Occupied::try_new(&mut claims.completions, self.0) {
            Ok(claim) => claim,
            Err(_) if !LIVE => return Ok(Progress::Missing),
            Err(cause) => return Err(crate::Status::claim(Error::Completion(cause))),
        };
        let ready = match claim.get() {
            Completion::Pending(None) if LIVE => {
                return sealed::pending(waiters, self.slot(), fault);
            }
            Completion::Pending(None) => {
                claim.discard();
                return Ok(Progress::Disconnected);
            }
            Completion::Pending(Some(reason)) => {
                let reason = *reason;
                claim.discard();
                return Err(sealed::shutdown::<LIVE>(reason, fault));
            }
            Completion::Ready(ready) => *ready,
        };
        let mut ready = slab::raw::Occupied::try_new(&mut claims.ready, ready)
            .map_err(|cause| crate::Status::claim(Error::Ready(cause.value().index() as usize)))?;
        claim.remove();
        if let Err(status) = fault.settle::<LIVE>(&mut claims.budget, ready.get_mut().charge.take())
        {
            ready.discard();
            return Err(status);
        }
        Ok(Progress::Ready(ready))
    }
}

impl<'d> Consume<'d> for UnaryKey {
    type Output = UnaryResult<'d>;

    fn consume(
        ready: Self::Ready<'_>,
        call: &mut Option<(crate::Key, Self)>,
        _: (),
    ) -> Result<Self::Output, crate::Status> {
        let value = ready.remove().value;
        if value.is_ok() {
            *call = None;
        }
        value
    }
}

impl<'a, 'd, D: crate::Codec> Consume<'d, &'a mut D> for UnaryKey {
    type Output = D::Decode<'d>;

    fn consume(
        mut ready: Self::Ready<'_>,
        call: &mut Option<(crate::Key, Self)>,
        codec: &'a mut D,
    ) -> Result<Self::Output, crate::Status> {
        let frame = match &mut ready.get_mut().value {
            Ok(value) => {
                *call = None;
                value.take_payload()
            }
            Err(status) => Err(replace(status, crate::Status::ok())),
        };
        ready.discard();
        codec.decode(frame?)
    }
}

impl<'d> Ticket<'d> for StreamKey {
    type Ready<'a>
        = slab::raw::Occupied<'a, Node<'d>, EventTag>
    where
        'd: 'a;

    fn consumed<const SEND: bool>() -> crate::Reason {
        if SEND {
            crate::Reason::BidiConsumed
        } else {
            crate::Reason::ResponseCancelled
        }
    }

    fn reserve(claims: &mut Claims<'d>) -> Result<(Self, calls::Target), crate::Status> {
        let slot = slab::raw::Vacant::try_new(&mut claims.streams)
            .map_err(|cause| crate::Status::claim(Error::StreamCapacity(cause)))?;
        let key = Self(slot.insert(Stream::Empty(None)));
        Ok((key, calls::Target::Streaming(key)))
    }

    fn poll<'a, 'wait, const LIVE: bool>(
        self,
        input: &'a mut assemble::Assembler<'d>,
        waiters: &'wait table::Table<'d>,
    ) -> Result<Progress<'wait, 'd, Self::Ready<'a>>, crate::Status> {
        let claims = &mut input.claims;
        let fault = &mut input.fault;
        let Claims {
            streams,
            events,
            offset,
            ..
        } = claims;
        let mut stream = match slab::raw::Occupied::try_new(streams, self.0) {
            Ok(stream) => stream,
            Err(_) if !LIVE => return Ok(Progress::Missing),
            Err(cause) => return Err(crate::Status::claim(Error::Stream(cause))),
        };
        let (head, tail) = match stream.get() {
            Stream::Empty(None) if LIVE => {
                return sealed::pending(waiters, self.slot(*offset), fault);
            }
            Stream::Empty(None) => {
                stream.discard();
                return Ok(Progress::Disconnected);
            }
            Stream::Empty(Some(reason)) => {
                let reason = *reason;
                stream.discard();
                return Err(sealed::shutdown::<LIVE>(reason, fault));
            }
            Stream::Open { head, tail } => (*head, *tail),
        };
        let mut node = slab::raw::Occupied::try_new(events, head)
            .map_err(|cause| crate::Status::claim(Error::Event(cause)))?;
        match (node.get().next, tail) {
            (Some(head), tail) => *stream.get_mut() = Stream::Open { head, tail },
            (None, Tail::Open(_)) => *stream.get_mut() = Stream::Empty(None),
            (None, Tail::Closed(Some(reason))) => *stream.get_mut() = Stream::Empty(Some(reason)),
            (None, Tail::Closed(None)) => {
                stream.remove();
            }
        }
        if let Err(status) =
            fault.settle::<LIVE>(&mut claims.budget, node.get_mut().delivery.charge.take())
        {
            node.discard();
            return Err(status);
        }
        Ok(Progress::Ready(node))
    }
}

impl<'d> Consume<'d> for StreamKey {
    type Output = Response<'d>;

    fn consume(
        node: Self::Ready<'_>,
        _: &mut Option<(crate::Key, Self)>,
        _: (),
    ) -> Result<Self::Output, crate::Status> {
        node.remove().delivery.value
    }
}
