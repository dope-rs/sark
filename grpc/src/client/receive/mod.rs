//! Client response values and receive-side assembly.
use std::{
    mem::{align_of, replace, size_of},
    ptr,
};

use o3::depot::arena::slab::{self, key};
use sark_h2::stream;

use crate::{
    Reason,
    client::state::{
        calls,
        ticket::{Consume, Ticket},
    },
    message, metadata,
};

mod assemble;
pub(crate) mod budget;
mod claims;

pub(in crate::client) use assemble::Assembler;
pub(crate) use claims::Error;
pub(in crate::client) use claims::{Claims, Fault};
use claims::{Completion, EventTag, Node, Stream, Tail};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::client) struct Index(usize);

/// The pending index is retained from the same checked claim as the poll.
pub(in crate::client) enum Progress<T> {
    Ready(T),
    Pending(Index),
}

impl Index {
    const fn new(index: usize) -> Self {
        Self(index)
    }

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
    pub(in crate::client) fn take_payload(&mut self) -> Result<message::Frame<'d>, crate::Status> {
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

    pub fn into_decoded<D: crate::Codec>(
        mut self,
        codec: &mut D,
    ) -> Result<D::Owned<'d>, crate::Status> {
        let frame = self.take_payload()?;
        drop(self);
        codec.decode_frame(frame)
    }
}

type Response<'d> = Decoded<message::Frame<'d>>;

/// One value delivered by an affine response stream.
pub enum Decoded<T> {
    Headers { metadata: metadata::Decoded },
    Message { message: T },
    Trailers { status: crate::Status },
}

impl<'d> Decoded<message::Frame<'d>> {
    pub fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Decoded<D::Owned<'d>>, crate::Status> {
        Ok(match self {
            Self::Headers { metadata } => Decoded::Headers { metadata },
            Self::Message { message } => Decoded::Message {
                message: codec.decode_frame(message)?,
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
        Index::new(self.0.index() as usize)
    }
}

#[derive(Debug)]
pub(crate) enum StreamTag {}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct StreamKey(key::Handle<StreamTag>);

impl StreamKey {
    pub(in crate::client) const fn slot(self, offset: usize) -> Index {
        Index::new(offset + self.0.index() as usize)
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

    fn reserve(claims: &mut Claims<'d>) -> Result<(Self, calls::Target), crate::Status> {
        let slot = slab::raw::Vacant::try_new(&mut claims.completions)
            .map_err(|cause| crate::Status::claim(Error::UnaryCapacity(cause)))?;
        let key = Self(slot.insert(Completion::Pending));
        Ok((key, calls::Target::Unary(key)))
    }

    fn poll<'a>(
        self,
        claims: &'a mut Claims<'d>,
        fault: &mut Fault,
    ) -> Result<Progress<Self::Ready<'a>>, crate::Status> {
        let claim = slab::raw::Occupied::try_new(&mut claims.completions, self.0)
            .map_err(|cause| crate::Status::claim(Error::Completion(cause)))?;
        let ready = match claim.get() {
            Completion::Pending => return Ok(Progress::Pending(self.slot())),
            Completion::Ready(ready) => *ready,
        };
        let mut ready = slab::raw::Occupied::try_new(&mut claims.ready, ready)
            .map_err(|_| crate::Status::claim(Error::Ready(ready.index() as usize)))?;
        claim.remove();
        fault.release(&mut claims.budget, ready.get_mut().charge.take());
        if let Some(error) = fault.take() {
            let status = error.take().0;
            ready.discard();
            return Err(status);
        }
        Ok(Progress::Ready(ready))
    }
}

impl<'d> Consume<'d> for UnaryKey {
    type Output = UnaryResult<'d>;

    fn consume(
        mut ready: Self::Ready<'_>,
        call: &mut Option<(stream::Key, Self)>,
        _: (),
    ) -> Result<Self::Output, crate::Status> {
        // SAFETY: poll consumed the charge. The value is the only remaining
        // owner; it transfers once before retiring the same exclusive slot.
        let value = unsafe { ptr::read(&raw const ready.get_mut().value) };
        unsafe { ready.release() };
        if value.is_ok() {
            *call = None;
        }
        value
    }
}

impl<'a, 'd, D: crate::Codec> Consume<'d, &'a mut D> for UnaryKey {
    type Output = D::Owned<'d>;

    fn consume(
        mut ready: Self::Ready<'_>,
        call: &mut Option<(stream::Key, Self)>,
        codec: &'a mut D,
    ) -> Result<Self::Output, crate::Status> {
        let value = match &mut ready.get_mut().value {
            Ok(value) => value,
            Err(status) => {
                // SAFETY: this queued error is the refunded slot's sole owner.
                let status = unsafe { ptr::read(status) };
                unsafe { ready.release() };
                return Err(status);
            }
        };
        *call = None;
        let frame = value.take_payload();
        ready.discard();
        match frame {
            Ok(frame) => codec.decode_frame(frame),
            Err(status) => Err(status),
        }
    }
}

impl<'d> Ticket<'d> for StreamKey {
    type Ready<'a>
        = slab::raw::Occupied<'a, Node<'d>, EventTag>
    where
        'd: 'a;

    fn reserve(claims: &mut Claims<'d>) -> Result<(Self, calls::Target), crate::Status> {
        let slot = slab::raw::Vacant::try_new(&mut claims.streams)
            .map_err(|cause| crate::Status::claim(Error::StreamCapacity(cause)))?;
        let key = Self(slot.insert(Stream::Empty));
        Ok((key, calls::Target::Streaming(key)))
    }

    fn poll<'a>(
        self,
        claims: &'a mut Claims<'d>,
        fault: &mut Fault,
    ) -> Result<Progress<Self::Ready<'a>>, crate::Status> {
        let Claims {
            streams,
            events,
            offset,
            ..
        } = claims;
        let mut stream = slab::raw::Occupied::try_new(streams, self.0)
            .map_err(|cause| crate::Status::claim(Error::Stream(cause)))?;
        let (head, tail) = match stream.get() {
            Stream::Empty => return Ok(Progress::Pending(self.slot(*offset))),
            Stream::Open { head, tail } => (*head, *tail),
        };
        let mut node = slab::raw::Occupied::try_new(events, head)
            .map_err(|cause| crate::Status::claim(Error::Event(cause)))?;
        match (node.get().next, tail) {
            (Some(head), tail) => *stream.get_mut() = Stream::Open { head, tail },
            (None, Tail::Open(_)) => *stream.get_mut() = Stream::Empty,
            (None, Tail::Closed) => {
                stream.remove();
            }
        }
        fault.release(&mut claims.budget, node.get_mut().delivery.charge.take());
        if let Some(error) = fault.take() {
            let status = error.take().0;
            node.discard();
            return Err(status);
        }
        Ok(Progress::Ready(node))
    }
}

impl<'d> Consume<'d> for StreamKey {
    type Output = Response<'d>;

    fn consume(
        mut node: Self::Ready<'_>,
        _: &mut Option<(stream::Key, Self)>,
        _: (),
    ) -> Result<Self::Output, crate::Status> {
        // SAFETY: poll consumed the charge and detached this node from its
        // stream. Copy next owns nothing; value transfers before slot retirement.
        let value = unsafe { ptr::read(&raw const node.get_mut().delivery.value) };
        unsafe { node.release() };
        value
    }
}
