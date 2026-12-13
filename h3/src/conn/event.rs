use core::{hash, mem};
use o3::{buffer::segments, depot::queue::ring};
use std::convert::Infallible;
use std::num;

use dope_quic::{errors, wire, wire::stream::Id};
use sark_core::http::field::metadata::{
    block,
    section::{self, rules, state::decode::Head},
};
use sark_core::manifold::stream::Boundary;

use crate::frame;

pub enum Event<'d, I: Identity = Token, P: section::Policy = rules::RetainRaw, C = block::Response>
{
    Settings(frame::Settings),
    Headers {
        message: Message<I>,
        head: Head<P, C>,
    },
    Trailers {
        message: Message<I>,
        head: Head<P, ()>,
    },
    Data {
        message: Message<I>,
        data: Option<segments::raw::Data<'d, (), Infallible>>,
    },
    PushPromise {
        message: Message<I>,
        push_id: u64,
        head: Head<P, ()>,
    },
    CancelPush {
        push_id: u64,
    },
    Finished {
        stream_id: I,
    },
    Reset {
        stream_id: I,
        error_code: errors::Code,
        origin: Origin,
        /// Receive credit already removed from parser storage.
        released: usize,
    },
    /// Malformed message isolated to its original stream; the consumer must cancel it.
    Rejected {
        stream_id: I,
        error: Rejection,
    },
    Stopped {
        stream_id: I,
        error_code: errors::Code,
        origin: Origin,
    },
    /// Decoder feedback naming an abandoned field-section carrier. Resolve its
    /// application lifetime before further output; this is a wire identity.
    QpackCancelled {
        cancel: I::Cancellation,
    },
    PushHeaders {
        message: Message<I>,
        push_id: u64,
        head: Head<P, block::Response>,
    },
    PushTrailers {
        message: Message<I>,
        push_id: u64,
        head: Head<P, ()>,
    },
    PushData {
        message: Message<I>,
        push_id: u64,
        data: Option<segments::raw::Data<'d, (), Infallible>>,
    },
    GoAway {
        id: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    Malformed { kind: super::Kind },
    Content(block::ContentError),
}

impl Rejection {
    pub fn into_error(self, stream: Id) -> super::Error {
        let id = stream.get();
        match self {
            Self::Malformed { kind } => super::Error::Malformed {
                stream_id: id,
                kind,
            },
            Self::Content(error) => super::Error::Content {
                stream_id: id,
                error,
            },
        }
    }
}

/// Provenance of a terminal event's identity before projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Transport,
    Wire,
}

#[derive(Clone, Copy)]
pub struct Cancellation {
    stream: Id,
    settled: bool,
}

impl Cancellation {
    pub(super) const fn retired(stream: Id) -> Self {
        Self {
            stream,
            settled: false,
        }
    }

    pub const fn stream(self) -> Id {
        self.stream
    }

    pub(crate) const fn is_settled(self) -> bool {
        self.settled
    }

    pub(super) fn claim(&mut self) -> Self {
        mem::replace(
            self,
            Self {
                settled: true,
                ..*self
            },
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Completion<I = Id> {
    More,
    End(I),
    Reset { stream: I, code: errors::Code },
    Stopped { stream: I, code: errors::Code },
}

impl<P: section::Policy, H> Event<'_, Token, P, H> {
    /// Returns discarded DATA bytes and parser-consumed receive credit, respectively.
    pub fn try_discard(
        events: &mut ring::Fifo<Self>,
        token: Token,
    ) -> Result<(usize, usize), super::Error> {
        Self::select::<false>(events, token, Origin::Transport)
    }

    pub(super) fn select<const INPUT: bool>(
        events: &mut ring::Fifo<Self>,
        token: Token,
        origin: Origin,
    ) -> Result<(usize, usize), super::Error> {
        let mut held = Ok((0usize, 0usize));
        let mut scan = ring::raw::Scan::new(events);
        while let Some(mut front) = scan.front() {
            let event = front.get_mut();
            let keep = event.stream_id() != Some(token)
                || INPUT
                    && match event {
                        Self::Stopped { .. } => true,
                        Self::Reset { origin: stored, .. } => *stored != origin,
                        _ if origin == Origin::Wire => true,
                        Self::PushPromise { message, .. } => {
                            *message = Message::new(token, Boundary::More);
                            true
                        }
                        _ => false,
                    };
            if keep {
                front.keep();
            } else {
                held = match (held, event) {
                    (
                        Ok((queued, released)),
                        Self::Data { data, .. } | Self::PushData { data, .. },
                    ) => super::try_add_credit(
                        queued,
                        data.as_ref().map_or(0, |data| data.len().get()),
                    )
                    .map(|queued| (queued, released)),
                    (
                        Ok((queued, released)),
                        Self::Reset {
                            released: bytes, ..
                        },
                    ) => super::try_add_credit(released, *bytes).map(|released| (queued, released)),
                    (result, _) => result,
                };
                drop(front.detach());
            }
        }
        held
    }
}

impl<I: Identity, P: section::Policy, C> Event<'_, I, P, C> {
    pub fn completion(&self) -> Completion<I> {
        match self {
            Self::Headers { message, .. }
            | Self::Trailers { message, .. }
            | Self::Data { message, .. }
            | Self::PushPromise { message, .. }
            | Self::PushHeaders { message, .. }
            | Self::PushTrailers { message, .. }
            | Self::PushData { message, .. } => match message.boundary() {
                Boundary::More => Completion::More,
                Boundary::End => Completion::End(message.stream_id()),
            },
            Self::Finished { stream_id: stream } => Completion::End(*stream),
            Self::Reset {
                stream_id: stream,
                error_code: code,
                ..
            } => Completion::Reset {
                stream: *stream,
                code: *code,
            },
            Self::Rejected { .. } => Completion::More,
            Self::Stopped {
                stream_id: stream,
                error_code: code,
                ..
            } => Completion::Stopped {
                stream: *stream,
                code: *code,
            },
            Self::Settings(_)
            | Self::CancelPush { .. }
            | Self::QpackCancelled { .. }
            | Self::GoAway { .. } => Completion::More,
        }
    }

    /// Returns the stream carrying this event, when it belongs to one.
    pub fn stream_id(&self) -> Option<I> {
        match self {
            Self::Headers { message, .. }
            | Self::Trailers { message, .. }
            | Self::Data { message, .. }
            | Self::PushPromise { message, .. }
            | Self::PushHeaders { message, .. }
            | Self::PushTrailers { message, .. }
            | Self::PushData { message, .. } => Some(message.stream_id()),
            Self::Finished { stream_id: stream }
            | Self::Reset {
                stream_id: stream, ..
            }
            | Self::Rejected {
                stream_id: stream, ..
            }
            | Self::Stopped {
                stream_id: stream, ..
            } => Some(*stream),
            Self::Settings(_)
            | Self::CancelPush { .. }
            | Self::QpackCancelled { .. }
            | Self::GoAway { .. } => None,
        }
    }
}

impl<I: Identity, P: section::Policy, C> From<(Message<I>, Head<P, C>)> for Event<'_, I, P, C> {
    fn from((message, head): (Message<I>, Head<P, C>)) -> Self {
        Self::Headers { message, head }
    }
}

impl<I: Identity, P: section::Policy, C> From<((Message<I>, u64), Head<P, block::Response>)>
    for Event<'_, I, P, C>
{
    fn from(((message, push_id), head): ((Message<I>, u64), Head<P, block::Response>)) -> Self {
        Self::PushHeaders {
            message,
            push_id,
            head,
        }
    }
}

impl<I: Identity, P: section::Policy, C> From<(Head<P, ()>, Message<I>)> for Event<'_, I, P, C> {
    fn from((head, message): (Head<P, ()>, Message<I>)) -> Self {
        Self::Trailers { message, head }
    }
}

impl<I: Identity, P: section::Policy, C> From<(Head<P, ()>, (Message<I>, u64))>
    for Event<'_, I, P, C>
{
    fn from((head, (message, push_id)): (Head<P, ()>, (Message<I>, u64))) -> Self {
        Self::PushTrailers {
            message,
            push_id,
            head,
        }
    }
}

/// One 63-bit identity supplied by a resident transport domain.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct Token(num::NonZero<u64>);

const _: () = assert!(mem::size_of::<Option<Token>>() == mem::size_of::<Token>());

impl Token {
    pub const fn new(raw: u64) -> Option<Self> {
        if raw >> 63 == 0 {
            Some(Self::from_raw(raw))
        } else {
            None
        }
    }

    const fn from_raw(raw: u64) -> Self {
        Self(num::NonZero::<u64>::MIN.saturating_add(raw))
    }

    pub const fn raw(self) -> u64 {
        self.0.get() - 1
    }
}

impl From<Id> for Token {
    fn from(id: Id) -> Self {
        Self(num::NonZero::<u64>::MIN.saturating_add(id.get()))
    }
}

/// Compact identity contract used by the packed semantic event boundary.
pub trait Identity: Copy {
    type Packed: Copy + Eq + hash::Hash;
    type Cancellation;

    fn pack(self, boundary: Boundary) -> Self::Packed;
    fn unpack(packed: Self::Packed) -> (Self, Boundary);
}

impl Identity for Id {
    type Packed = wire::Packed;
    type Cancellation = Infallible;

    fn pack(self, boundary: Boundary) -> wire::Packed {
        let mark = match boundary {
            Boundary::More => wire::Mark::Clear,
            Boundary::End => wire::Mark::Set,
        };
        wire::Packed::new(self, mark)
    }

    fn unpack(packed: wire::Packed) -> (Self, Boundary) {
        let boundary = match packed.mark() {
            wire::Mark::Clear => Boundary::More,
            wire::Mark::Set => Boundary::End,
        };
        (packed.id(), boundary)
    }
}

impl Identity for Token {
    type Packed = u64;
    type Cancellation = Cancellation;

    fn pack(self, boundary: Boundary) -> u64 {
        let marker = match boundary {
            Boundary::More => 0,
            Boundary::End => 1 << 63,
        };
        self.raw() | marker
    }

    fn unpack(packed: u64) -> (Self, Boundary) {
        let boundary = if packed >> 63 == 0 {
            Boundary::More
        } else {
            Boundary::End
        };
        (Self::from_raw(packed & !(1 << 63)), boundary)
    }
}

/// Resident identity and graceful boundary packed into one word.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct Message<I: Identity = Id> {
    packed: I::Packed,
}

impl<I: Identity> Message<I> {
    pub(crate) fn new(identity: I, boundary: Boundary) -> Self {
        Self {
            packed: identity.pack(boundary),
        }
    }

    pub fn stream_id(self) -> I {
        I::unpack(self.packed).0
    }

    pub fn boundary(self) -> Boundary {
        I::unpack(self.packed).1
    }
}

#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Role {
    Client,
    Server,
}

impl Role {
    pub(in crate::conn) const fn for_head<H: block::Initial>() -> Self {
        if H::REQUEST {
            Self::Server
        } else {
            Self::Client
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Phase {
    #[default]
    Idle,
    Headers,
    Data,
    Trailers,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Site {
    Control,
    Request(Phase),
    Push(Phase),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Frame {
    pub stream_id: u64,
    pub kind: u64,
    pub role: Role,
    pub site: Site,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Violation {
    Receive(Frame),
    PromiseFromClient { stream_id: u64, push_id: u64 },
    MaxPushFromServer { push_id: u64 },
}

const _: () = {
    assert!(core::mem::size_of::<Message>() == core::mem::size_of::<Id>());
    assert!(core::mem::size_of::<Message<Token>>() == core::mem::size_of::<Token>());
    assert!(core::mem::size_of::<Completion>() <= 3 * core::mem::size_of::<u64>());
};
const _: () = assert!(core::mem::size_of::<Boundary>() == 1);
const _: () = assert!(core::mem::size_of::<Frame>() <= 3 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Violation>() <= 3 * core::mem::size_of::<usize>());
