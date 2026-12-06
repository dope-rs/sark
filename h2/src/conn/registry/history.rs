use core::marker;

use o3::base::marker::ThreadBound;

use crate::block::Initial;
use crate::{Endpoint, stream};

#[derive(Copy, Clone, PartialEq, Eq)]
pub(crate) enum Past {
    Closed,
    Idle,
}

#[must_use]
pub(crate) struct Peer<'a, R: Initial> {
    history: &'a mut History<R>,
    id: stream::Nonzero,
}

pub(crate) struct History<R: Initial> {
    role: marker::PhantomData<R>,
    next_local_id: stream::IdGen,
    last_peer_id: stream::Id,
    _thread: ThreadBound,
}

impl<R: Initial> History<R> {
    pub(crate) fn new() -> Self {
        let first = match crate::Endpoint::of::<R>() {
            Endpoint::Server => stream::Nonzero::FIRST_SERVER,
            Endpoint::Client => stream::Nonzero::FIRST_CLIENT,
        };
        Self {
            role: marker::PhantomData,
            next_local_id: stream::IdGen::new(first),
            last_peer_id: stream::Id::CONNECTION,
            _thread: ThreadBound::NEW,
        }
    }

    pub(crate) fn is_peer(id: stream::Id) -> bool {
        match crate::Endpoint::of::<R>() {
            Endpoint::Server => id.is_client(),
            Endpoint::Client => id.is_server(),
        }
    }

    pub(crate) fn is_local(id: stream::Id) -> bool {
        !Self::is_peer(id)
    }

    fn opening(&self, id: stream::Id) -> Result<(), Past> {
        if Self::is_peer(id) {
            if id > self.last_peer_id {
                return Ok(());
            }
        } else if self.next_local_id.peek().is_some_and(|next| id >= next) {
            return Err(Past::Idle);
        }
        Err(Past::Closed)
    }

    pub(crate) fn classify(&self, stream: stream::Nonzero) -> Past {
        self.opening(stream.get()).err().unwrap_or(Past::Idle)
    }

    pub(crate) fn peer(&mut self, id: stream::Nonzero) -> Result<Peer<'_, R>, Past> {
        self.opening(id.get())?;
        Ok(Peer { history: self, id })
    }

    pub(crate) fn last_peer_id(&self) -> stream::Id {
        self.last_peer_id
    }

    pub(crate) fn next_local(&mut self) -> Option<stream::Next<'_>> {
        self.next_local_id.claim()
    }
}

impl<R: Initial> Peer<'_, R> {
    pub(crate) fn commit(self) -> stream::Id {
        let id = self.id.get();
        self.history.last_peer_id = id;
        id
    }
}
