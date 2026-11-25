//! Client response values and receive-side assembly.
use o3::{
    buffer::{self, storage},
    depot::arena::slab::key,
};

use crate::{Reason, message, metadata};

mod assemble;
pub(crate) mod budget;
pub(crate) mod claims;
mod data;
pub(in crate::client) mod policies;
mod turn;

pub(super) use assemble::Assembler;
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::client) struct Index(usize);

/// The pending index is retained from the same checked claim as the poll.
pub(in crate::client) enum Progress<T> {
    Ready(T),
    Pending(Index),
}

impl<T> Progress<T> {
    pub(in crate::client) fn into_option(self) -> Option<T> {
        match self {
            Self::Ready(value) => Some(value),
            Self::Pending(_) => None,
        }
    }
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
    assert!(core::mem::size_of::<Index>() == core::mem::size_of::<usize>());
    assert!(core::mem::align_of::<Index>() == core::mem::align_of::<usize>());
};

pub struct UnaryResult<C: buffer::raw::Segment = storage::Shared> {
    pub metadata: metadata::Decoded,
    pub message: Option<message::Frame<C>>,
    pub status: crate::Status,
}

impl<C: buffer::raw::Segment> UnaryResult<C> {
    pub fn into_payload(self) -> Result<message::Payload<C>, crate::Status> {
        Ok(self.into_frame()?.payload)
    }

    fn into_frame(self) -> Result<message::Frame<C>, crate::Status> {
        if self.status.code() != crate::Code::Ok {
            return Err(self.status);
        }
        self.message.ok_or_else(|| {
            crate::Status::new(crate::Code::Internal, Reason::UnaryResponse)
        })
    }
}

pub trait Unary {
    type Storage: buffer::raw::Segment;
    type Decoded<D: crate::Codec>;

    fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Self::Decoded<D>, crate::Status>;
}

impl<C: buffer::raw::Segment> Unary for UnaryResult<C> {
    type Storage = C;
    type Decoded<D: crate::Codec> = D::Owned<C>;

    fn into_decoded<D: crate::Codec>(self, codec: &mut D) -> Result<D::Owned<C>, crate::Status> {
        codec.decode_frame(self.into_frame()?)
    }
}

/// One value delivered by an affine response stream.
pub enum Response<C: buffer::raw::Segment = storage::Shared> {
    Headers { metadata: metadata::Decoded },
    Message { message: message::Frame<C> },
    Trailers { status: crate::Status },
}

pub enum Decoded<T> {
    Headers { metadata: metadata::Decoded },
    Message { message: T },
    Trailers { status: crate::Status },
}

pub trait Event {
    type Storage: buffer::raw::Segment;
    type Decoded<D: crate::Codec>;

    fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Self::Decoded<D>, crate::Status>;
}

impl<C: buffer::raw::Segment> Event for Response<C> {
    type Storage = C;
    type Decoded<D: crate::Codec> = Decoded<D::Owned<C>>;

    fn into_decoded<D: crate::Codec>(
        self,
        codec: &mut D,
    ) -> Result<Decoded<D::Owned<C>>, crate::Status> {
        Ok(match self {
            Self::Headers { metadata } => Decoded::Headers { metadata },
            Self::Message { message } => Decoded::Message {
                message: codec.decode_frame(message)?,
            },
            Self::Trailers { status } => Decoded::Trailers { status },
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

struct Fault(Option<crate::Status>);

impl Fault {
    const fn new() -> Self {
        Self(None)
    }

    fn release(&mut self, budget: &mut budget::Budget, charge: Option<budget::Charge>) {
        let Some(charge) = charge else {
            return;
        };
        if let Err(error) = budget.release(charge) {
            self.store(crate::Status::from(error));
        }
    }

    fn store(&mut self, error: crate::Status) {
        if self.0.is_none() {
            self.0 = Some(error);
        }
    }

    fn take(&mut self) -> Result<(), crate::Status> {
        match self.0.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    const fn has_error(&self) -> bool {
        self.0.is_some()
    }
}

const _: () = {
    assert!(core::mem::size_of::<UnaryKey>() == core::mem::size_of::<key::Handle<UnaryTag>>());
    assert!(core::mem::align_of::<UnaryKey>() == core::mem::align_of::<key::Handle<UnaryTag>>());
    assert!(core::mem::size_of::<StreamKey>() == core::mem::size_of::<key::Handle<StreamTag>>());
    assert!(core::mem::align_of::<StreamKey>() == core::mem::align_of::<key::Handle<StreamTag>>());
};

