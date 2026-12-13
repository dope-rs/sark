use core::{marker::PhantomData, num::NonZero};

use o3::depot::{
    map::{
        self,
        keyed::pool::{self, fifo::Queued},
    },
    queue::links,
};
use sark_core::http::{field::metadata::block::Content, payload::response::Method};
use sark_core::manifold::stream::Section;

use crate::{block::Initial, conn::registry::Store, flow, frame::numbers, stream};

const INITIAL: u8 = 4;

pub(in crate::conn) trait Kind {
    const BIT: u8;
}

pub enum Duplex {}
pub(in crate::conn) enum Terminal {}

impl Kind for Terminal {
    const BIT: u8 = 1;
}

impl Kind for Duplex {
    const BIT: u8 = 2;
}

#[repr(transparent)]
pub struct Claim<K> {
    slot: NonZero<u32>,
    kind: PhantomData<K>,
}

impl<K> Claim<K> {
    fn new(key: crate::Key) -> Self {
        Self {
            slot: links::Index::from(key).position(),
            kind: PhantomData,
        }
    }

    pub(in crate::conn) fn settle<R: Initial>(self, store: &mut Store<R>)
    where
        K: Kind,
    {
        match pool::Sight::lodged(&mut store.table, self.slot) {
            Some(map::Entry::Occupied(held)) => held.detach().active.peer &= !K::BIT,
            Some(map::Entry::Vacant((mut row, (mark, _)))) => {
                let active = &mut row.get_mut().active;
                active.peer &= !K::BIT;
                if mark == Mark::Held && !active.is_held() {
                    Queued::retire(row);
                }
            }
            None => unreachable!("claim"),
        }
    }
}

impl Claim<Terminal> {
    pub(in crate::conn) fn terminal(key: crate::Key) -> Self {
        Self::new(key)
    }
}

pub struct Active {
    pub(crate) state: stream::State,
    pub(crate) method: Option<Method>,
    pub(crate) content: Content,
    peer: u8,
    pub(crate) send_window: flow::Window,
    pub(crate) recv_window: u32,
    pub(crate) remaining: u64,
}

impl Active {
    pub fn state(&self) -> stream::State {
        self.state
    }

    pub fn send_window(&self) -> flow::Window {
        self.send_window
    }

    pub fn recv_window(&self) -> flow::Window {
        flow::Window::with(self.recv_window as i32)
    }

    pub(crate) fn section(&self) -> Section {
        match self.peer {
            INITIAL => Section::Initial,
            _ => Section::Trailing,
        }
    }

    pub(crate) fn finish_head(&mut self) {
        self.peer &= !INITIAL;
    }

    pub(crate) fn queue_end(&mut self) {
        self.peer = (self.peer & Duplex::BIT) | Terminal::BIT;
    }

    pub(in crate::conn) fn claim(&mut self, key: crate::Key) -> Claim<Duplex> {
        self.peer = (self.peer & Terminal::BIT) | Duplex::BIT;
        Claim::new(key)
    }

    pub(super) fn notify(&mut self, reset: bool) {
        if reset {
            self.peer |= Terminal::BIT;
        }
    }

    pub(super) fn is_held(&self) -> bool {
        self.peer & !INITIAL != 0
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mark {
    Held,
    Reset(numbers::ErrorCode),
}

pub(super) struct Row {
    pub(super) key: crate::Key,
    pub(super) active: Active,
}

impl From<&Row> for stream::Nonzero {
    fn from(row: &Row) -> Self {
        Self::from(row.key)
    }
}

impl Row {
    pub(super) fn new(
        key: crate::Key,
        stream: stream::Lifecycle,
        send: u32,
        recv: u32,
        left: u64,
        end: bool,
    ) -> Self {
        let active = Active {
            state: stream.state,
            method: stream.method,
            content: stream.content,
            peer: if end {
                Terminal::BIT
            } else {
                match stream.peer_section {
                    Section::Initial => INITIAL,
                    Section::Trailing => 0,
                }
            },
            send_window: flow::Window::with(send as i32),
            recv_window: recv,
            remaining: left,
        };
        Self { key, active }
    }
}
