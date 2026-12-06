use crate::{
    client::{
        self, CloseReason, Fault,
        codec::{Status, sealed},
        send::Sender,
    },
    inbound,
};
use dope::manifold::client::session::codec::storage;
use dope::{
    core::driver::route::Identity,
    manifold::client::{close, session::response},
};
use o3::buffer;
use std::{convert::Infallible, task::Poll};

pub(super) enum Phase {
    Connecting,
    Active(inbound::Inbound<inbound::ServerPeer>),
    Closed,
}

pub struct State {
    pub(super) phase: Phase,
}

impl Default for State {
    fn default() -> Self {
        Self {
            phase: Phase::Connecting,
        }
    }
}

/// The exact append-only source and its retained opening progress.
pub struct Storage<S> {
    pub(super) source: S,
    pub(super) progress: Progress,
}

pub(super) enum Progress {
    Connecting(sealed::Opening),
    Active,
    Failed(Fault),
}

impl<S> storage::Access<S> for Storage<S> {
    fn source(&self) -> &S {
        &self.source
    }

    fn edit(&mut self) -> storage::Edit<'_, S> {
        storage::Edit::new(&mut self.source)
    }
}

impl<S> Storage<S> {
    pub(super) fn new(source: S) -> Self {
        Self {
            source,
            progress: sealed::start(),
        }
    }

    pub(super) fn restart(&mut self, state: &State) {
        self.progress = match state.phase {
            Phase::Connecting => sealed::start(),
            Phase::Active(_) | Phase::Closed => Progress::Active,
        };
    }
}

impl<S: buffer::raw::Consume> Storage<S> {
    pub(super) fn eof(&self, parser: &State) -> Option<Fault> {
        if let Progress::Failed(error) = self.progress {
            return Some(error);
        }
        let actual = self.source.as_ref().len();
        match &parser.phase {
            Phase::Connecting if actual != 0 => Some(Fault::OpenTail { actual }),
            Phase::Active(_) if actual != 0 => Some(Fault::FrameTail { actual }),
            Phase::Connecting | Phase::Active(_) | Phase::Closed => None,
        }
    }

    pub(super) fn reject<ID: Identity>(
        &mut self,
        parser: &mut State,
        state: &mut Status,
        pending: &mut response::raw::Pending<Infallible>,
        error: Fault,
        close: &impl close::Request,
        sender: &mut Sender<'_, '_, ID>,
    ) -> Poll<()> {
        let sent = if matches!(parser.phase, Phase::Active(_)) {
            let bytes = (error.close_code() as u16).to_be_bytes();
            sender.reply(inbound::Reply::owed(0x8, &bytes))
        } else {
            Ok(())
        };
        match sent {
            Err(client::Error::Admission(_)) => {
                self.progress = Progress::Failed(error);
                *pending = response::raw::Pending::InputBlocked;
                Poll::Pending
            }
            Err(cause) => {
                self.progress = Progress::Active;
                state.close(close, CloseReason::Send(cause));
                Poll::Ready(())
            }
            Ok(()) => {
                self.progress = Progress::Active;
                parser.phase = Phase::Closed;
                state.close(close, CloseReason::Decode(error));
                Poll::Ready(())
            }
        }
    }
}
