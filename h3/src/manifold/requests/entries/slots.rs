use sark_core::manifold::task::app;

use entries::status;
use o3::depot::{
    arena::{hash::runtime, slab::key},
    queue::{indexed::keyed, links},
};
use sark_core::{
    body::{self, Ready},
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
pub(in crate::manifold) enum Entry<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> {
    Reserved,
    Pending(entries::Buffered<'d, A::Prepared>),
    Building(A::Build),
    Built(Ready<A::Build, true>),
    Deferred(sark_core::decode::request::Admitted<
        sark_core::decode::exec::Task,
        A::Prepared,
        body::Body<o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>>,
    >),
    Responding(Code),
    Duplex(duplex::State<'d, A::Duplex>),
    Active(task::Active<'d, A::Task, M>),
    Response(encoder::Pending<'d, M>),
    Closing(encoder::Pending<'d, M>),
    Stopped = STOPPED,
}

pub(super) const STOPPED: u8 = 10;

impl<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Entry<'d, A, M> {
    pub(in crate::manifold::requests) const fn phase(&self) -> Phase {
        match self {
            Self::Reserved => Phase::Reserved,
            Self::Pending(_) => Phase::Pending,
            Self::Building(_) => Phase::Building,
            Self::Built(_) | Self::Deferred(_) => Phase::Deferred,
            Self::Responding(_) | Self::Response(_) | Self::Closing(_) => Phase::Responding,
            Self::Duplex(_) => Phase::Duplex,
            Self::Active(_) => Phase::Active,
            Self::Stopped => Phase::Stopped,
        }
    }

}

pub(in crate::manifold::requests::entries) struct Slot<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode>
{
    pub(super) identity: requests::Identity,
    pub(super) finished: bool,
    pub(super) method: Method,
    pub(super) queue: status::Queue,
    pub(super) entry: Entry<'d, A, M>,
    pub(super) ready: keyed::Link<key::Handle<runtime::Domain<Tag>>, runtime::Indexed>,
}

impl<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Slot<'d, A, M> {
    pub(super) fn new(
        identity: requests::Identity,
        index: links::Index,
        entry: Entry<'d, A, M>,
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
    A: app::Runtime<'d>,
    M: dope_quic::stream::release::Mode,
> {
    Ready(Member<'a, 'd, A, M>),
    Blocked(Member<'a, 'd, A, M>),
    Idle(Detached<'a, 'd, A, M>),
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> State<'a, 'd, A, M> {
    pub(super) fn key(&self) -> key::Handle<runtime::Domain<Tag>> {
        self.owner().entry.key()
    }

    pub(super) fn get(&self) -> &Slot<'d, A, M> {
        self.owner().entry.get()
    }

    pub(super) fn get_mut(&mut self) -> &mut Slot<'d, A, M> {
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

    pub(super) fn ready(self) -> Member<'a, 'd, A, M> {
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

    pub(super) fn idle(self) -> Detached<'a, 'd, A, M> {
        match self {
            Self::Ready(member) => member.remove(),
            Self::Blocked(member) => member.remove().route(),
            Self::Idle(vacant) => vacant,
        }
    }

    pub(super) fn owner(&self) -> &Occupied<'a, 'd, A, M> {
        match self {
            Self::Ready(member) | Self::Blocked(member) => &member.owner,
            Self::Idle(vacant) => &vacant.owner,
        }
    }
}
