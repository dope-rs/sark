use core::ops::ControlFlow;

use o3::depot::{
    arena::slab,
    queue::{indexed::keyed, links},
};
use sark_core::manifold::stream::Section;
use sark_http::{field::metadata::block::Content, payload::response::Method};

use crate::{conn::registry::Send, flow, frame::numbers, stream};

pub struct Active {
    pub(crate) state: stream::State,
    pub(crate) method: Option<Method>,
    pub(crate) content: Content,
    peer: Live,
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
            Live::Initial => Section::Initial,
            _ => Section::Trailing,
        }
    }

    pub(crate) fn finish_head(&mut self) {
        if matches!(self.peer, Live::Initial) {
            self.peer = Live::Trailing;
        }
    }

    pub(crate) fn queue_end(&mut self) {
        self.peer = match self.peer {
            Live::Duplex | Live::DuplexEnd => Live::DuplexEnd,
            _ => Live::End,
        };
    }

    pub(super) fn hold(&mut self) {
        self.peer = match self.peer {
            Live::End | Live::DuplexEnd => Live::DuplexEnd,
            _ => Live::Duplex,
        };
    }

    pub(super) fn retire(&self, reset: bool) -> Closed {
        match (self.peer, reset) {
            (Live::Initial | Live::Trailing, false) => Closed::None,
            (Live::Duplex, false) => Closed::Duplex,
            (Live::End, false) => Closed::End,
            (Live::DuplexEnd, false) => Closed::DuplexEnd,
            (Live::Initial | Live::Trailing | Live::End, true) => Closed::Reset,
            (Live::Duplex | Live::DuplexEnd, true) => Closed::DuplexReset,
        }
    }
}

#[repr(u8)]
pub(super) enum State {
    Active(Active),
    Reset(ResetState, Closed),
    Closed(Closed),
}

#[repr(u8)]
#[derive(Clone, Copy)]
enum Live {
    Initial,
    Trailing,
    Duplex,
    End,
    DuplexEnd,
}

#[repr(u8)]
#[derive(Clone, Copy)]
pub(super) enum Closed {
    None,
    Duplex,
    End,
    DuplexEnd,
    Reset,
    DuplexReset,
}

#[derive(Clone, Copy)]
pub(super) struct ResetState {
    pub(super) error: numbers::ErrorCode,
    pub(super) next: Option<stream::Key>,
}

#[derive(Clone, Copy)]
pub(crate) enum Notice {
    End,
    Reset,
    Cancel,
}

pub(super) enum Release {
    Event(Notice),
    Duplex,
}

impl Release {
    pub(super) fn apply(self, mut slot: slab::raw::Occupied<'_, Row>) {
        match &mut slot.get_mut().state {
            State::Active(active) => {
                active.peer = match (active.peer, self) {
                    (Live::End, Self::Event(Notice::End | Notice::Cancel)) => Live::Trailing,
                    (Live::DuplexEnd, Self::Event(Notice::End | Notice::Cancel)) => Live::Duplex,
                    (Live::Duplex, Self::Duplex) => Live::Trailing,
                    (Live::DuplexEnd, Self::Duplex) => Live::End,
                    (phase, _) => phase,
                };
            }
            State::Reset(_, owner) => {
                if owner.release(self).is_break() {
                    *owner = Closed::None;
                }
            }
            State::Closed(owner) => {
                if owner.release(self).is_break() {
                    slot.discard();
                }
            }
        }
    }
}

impl Closed {
    fn release(&mut self, release: Release) -> ControlFlow<()> {
        *self = match (*self, release) {
            (Self::End, Release::Event(Notice::End | Notice::Cancel))
            | (Self::Reset, Release::Event(Notice::Reset | Notice::Cancel))
            | (Self::Duplex, Release::Duplex) => return ControlFlow::Break(()),
            (Self::DuplexEnd, Release::Event(Notice::End | Notice::Cancel))
            | (Self::DuplexReset, Release::Event(Notice::Reset | Notice::Cancel)) => Self::Duplex,
            (Self::DuplexEnd, Release::Duplex) => Self::End,
            (Self::DuplexReset, Release::Duplex) => Self::Reset,
            (phase, _) => phase,
        };
        ControlFlow::Continue(())
    }

    pub(super) fn finish(self, mut slot: slab::raw::Occupied<'_, Row>) {
        match self {
            Self::None => slot.discard(),
            owner => slot.get_mut().state = State::Closed(owner),
        }
    }
}

impl State {
    pub(super) fn active(&self) -> Option<&Active> {
        match self {
            Self::Active(active) => Some(active),
            _ => None,
        }
    }

    pub(super) fn active_mut(&mut self) -> Option<&mut Active> {
        match self {
            Self::Active(active) => Some(active),
            _ => None,
        }
    }
}

pub(super) struct Row {
    pub(super) key: stream::Key,
    pub(super) send: keyed::Link<stream::Key, Send>,
    pub(super) state: State,
}

impl Row {
    pub(super) fn occupied(
        slots: &mut slab::Store<Self>,
        key: stream::Key,
    ) -> Option<slab::raw::Occupied<'_, Self>> {
        let slot = slab::raw::Occupied::at(slots, key.slot.get())?;
        (slot.get().key == key).then_some(slot)
    }

    pub(super) fn insert(
        slot: slab::raw::Vacant<'_, Self>,
        key: stream::Key,
        stream: stream::Lifecycle,
        send: u32,
        recv: u32,
        left: u64,
        end: bool,
    ) {
        let active = Active {
            state: stream.state,
            method: stream.method,
            content: stream.content,
            peer: if end {
                Live::End
            } else {
                match stream.peer_section {
                    Section::Initial => Live::Initial,
                    Section::Trailing => Live::Trailing,
                }
            },
            send_window: flow::Window::with(send as i32),
            recv_window: recv,
            remaining: left,
        };
        slot.insert(Self {
            key,
            send: keyed::Link::from(links::Index::from(key)),
            state: State::Active(active),
        });
    }
}
