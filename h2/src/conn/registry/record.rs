use core::ops::ControlFlow;

use o3::depot::{
    map::{
        self,
        keyed::{pool, spool},
    },
    queue::{indexed::keyed, links},
};
use sark_core::manifold::stream::Section;
use sark_http::{field::metadata::block::Content, payload::response::Method};

use crate::{
    conn::registry::{self, Send},
    flow,
    frame::numbers,
    stream,
};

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

    pub(super) fn retire(&self, reset: bool) -> Option<Mark> {
        match (self.peer, reset) {
            (Live::Initial | Live::Trailing, false) => None,
            (Live::Duplex, false) => Some(Mark::Duplex),
            (Live::End, false) => Some(Mark::End),
            (Live::DuplexEnd, false) => Some(Mark::DuplexEnd),
            (Live::Initial | Live::Trailing | Live::End, true) => Some(Mark::Reset),
            (Live::Duplex | Live::DuplexEnd, true) => Some(Mark::DuplexReset),
        }
    }
}

#[repr(u8)]
pub(super) enum State {
    Active(Active),
    Reset(ResetState, Option<Mark>),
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
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mark {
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
    pub(super) fn apply(self, table: &mut registry::Table, key: stream::Key) {
        match pool::Loose::lodged(table, links::Index::from(key).position()) {
            Some(map::Entry::Occupied(held)) => {
                let row = held.detach();
                if row.key == key {
                    row.state.release(self);
                }
            }
            Some(map::Entry::Vacant((mut loose, mark))) if loose.get().key == key => {
                match mark.release(self) {
                    ControlFlow::Break(()) => loose.discard(),
                    ControlFlow::Continue(next) => loose.set(next),
                }
            }
            Some(map::Entry::Vacant(_)) | None => {}
        }
    }
}

impl Mark {
    fn release(self, release: Release) -> ControlFlow<(), Self> {
        ControlFlow::Continue(match (self, release) {
            (Self::End, Release::Event(Notice::End | Notice::Cancel))
            | (Self::Reset, Release::Event(Notice::Reset | Notice::Cancel))
            | (Self::Duplex, Release::Duplex) => return ControlFlow::Break(()),
            (Self::DuplexEnd, Release::Event(Notice::End | Notice::Cancel))
            | (Self::DuplexReset, Release::Event(Notice::Reset | Notice::Cancel)) => Self::Duplex,
            (Self::DuplexEnd, Release::Duplex) => Self::End,
            (Self::DuplexReset, Release::Duplex) => Self::Reset,
            (phase, _) => phase,
        })
    }
}

impl State {
    fn release(&mut self, release: Release) {
        match self {
            Self::Active(active) => {
                active.peer = match (active.peer, release) {
                    (Live::End, Release::Event(Notice::End | Notice::Cancel)) => Live::Trailing,
                    (Live::DuplexEnd, Release::Event(Notice::End | Notice::Cancel)) => Live::Duplex,
                    (Live::Duplex, Release::Duplex) => Live::Trailing,
                    (Live::DuplexEnd, Release::Duplex) => Live::End,
                    (phase, _) => phase,
                };
            }
            Self::Reset(_, owner) => {
                *owner = owner.and_then(|mark| mark.release(release).continue_value());
            }
        }
    }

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

impl spool::Tied<stream::Nonzero> for Row {
    fn stamp(&self) -> stream::Nonzero {
        self.key.id
    }
}

impl Row {
    pub(super) fn new(
        key: stream::Key,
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
        Self {
            key,
            send: keyed::Link::from(links::Index::from(key)),
            state: State::Active(active),
        }
    }
}
