use entries::status;
use o3::depot::{
    arena::{hash::runtime, slab::key},
    queue::{indexed::keyed, links},
};
use sark_http::payload::response::{Method, status::Code};

use crate::manifold::{
    Phase, encoder, requests,
    requests::{
        duplex, entries,
        entries::{Detached, Member, Occupied, Tag},
        task,
    },
};

/// Allocation-free state of one resident HTTP/3 request.
#[repr(u8)]
pub(in crate::manifold) enum Entry<I = (), C = (), D = (), T = (), R = ()> {
    Reserved,
    Incoming(I),
    Responding(C),
    Duplex(D),
    Active(T),
    Response(R),
    Closing(R),
    Stopped,
}

pub(super) type Storage<'d, A, M, const ID: u8> = Entry<
    <A as crate::manifold::server::Application<'d, ID>>::Incoming,
    Code,
    duplex::State<'d, <A as sark_core::duplex::Application<'d>>::Duplex>,
    task::Active<'d, <A as crate::manifold::server::Application<'d, ID>>::Task, M>,
    encoder::Pending<'d, M>,
>;

// The unit specialization publishes only the repr(u8) leading discriminant.
const _: [(); 1] = [(); std::mem::size_of::<Entry>()];
const _: [(); 1] = [(); std::mem::align_of::<Entry>()];

impl<I, C, D, T, R> Entry<I, C, D, T, R> {
    pub(in crate::manifold::requests) const fn phase(&self) -> Phase {
        match self {
            Self::Reserved => Phase::Reserved,
            Self::Incoming(_) => Phase::Incoming,
            Self::Responding(_) | Self::Response(_) | Self::Closing(_) => Phase::Responding,
            Self::Duplex(_) => Phase::Duplex,
            Self::Active(_) => Phase::Active,
            Self::Stopped => Phase::Stopped,
        }
    }
}

pub(in crate::manifold::requests::entries) struct Slot<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    pub(super) identity: requests::Identity,
    pub(super) finished: bool,
    pub(super) method: Method,
    pub(super) queue: status::Queue,
    pub(super) entry: Storage<'d, A, M, ID>,
    pub(super) ready: keyed::Link<key::Handle<runtime::Domain<Tag>>, runtime::Indexed>,
}

impl<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Slot<'d, A, M, ID>
{
    pub(super) fn new(
        identity: requests::Identity,
        index: links::Index,
        entry: Storage<'d, A, M, ID>,
    ) -> Self {
        Self {
            identity,
            finished: false,
            method: Method::Other,
            queue: status::Queue::Idle,
            entry,
            ready: keyed::Link::from(index),
        }
    }
}

pub(in crate::manifold::requests::entries) enum State<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    Ready(Member<'a, 'd, A, M, ID>),
    Blocked(Member<'a, 'd, A, M, ID>),
    Idle(Detached<'a, 'd, A, M, ID>),
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> State<'a, 'd, A, M, ID>
{
    pub(super) fn key(&self) -> key::Handle<runtime::Domain<Tag>> {
        self.owner().entry.key()
    }

    pub(super) fn get(&self) -> &Slot<'d, A, M, ID> {
        self.owner().entry.get()
    }

    pub(super) fn get_mut(&mut self) -> &mut Slot<'d, A, M, ID> {
        match self {
            Self::Ready(member) | Self::Blocked(member) => member.owner.entry.get_mut(),
            Self::Idle(vacant) => vacant.owner.entry.get_mut(),
        }
    }

    pub(super) fn remove(self) {
        self.idle().owner.entry.discard();
    }

    pub(super) fn stop(self) {
        if self.get().finished {
            self.remove();
        } else {
            self.idle();
        }
    }

    pub(super) fn ready(self) -> Member<'a, 'd, A, M, ID> {
        match self {
            Self::Ready(member) => member,
            Self::Idle(vacant) => vacant.push::<false>(),
            Self::Blocked(member) => member.remove().route().push::<false>(),
        }
    }

    pub(super) fn wake_if_idle(self) {
        if let Self::Idle(vacant) = self {
            vacant.push::<false>();
        }
    }

    pub(super) fn block(self) {
        let detached = match self {
            Self::Blocked(_) => return,
            Self::Ready(member) => member.remove(),
            Self::Idle(vacant) => vacant,
        };
        detached.route().push::<true>();
    }

    pub(super) fn idle(self) -> Detached<'a, 'd, A, M, ID> {
        match self {
            Self::Ready(member) => member.remove(),
            Self::Blocked(member) => member.remove().route(),
            Self::Idle(vacant) => vacant,
        }
    }

    pub(super) fn owner(&self) -> &Occupied<'a, 'd, A, M, ID> {
        match self {
            Self::Ready(member) | Self::Blocked(member) => &member.owner,
            Self::Idle(vacant) => &vacant.owner,
        }
    }
}
