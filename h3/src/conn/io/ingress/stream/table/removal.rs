use dope_quic::wire::stream::{Direction, Id};
use o3::depot::map::{
    self,
    keyed::{inline, ring},
};
use sark_core::manifold::stream::Boundary;

use crate::conn::{
    self, event,
    io::ingress::{
        receive::Recv,
        stream::{
            Barrier, state,
            table::{Body, Entry, Pool, State, Table, admit, direction},
        },
        wait,
    },
};

type Cleared<'a, 'd> = (event::Token, usize, Option<&'a mut Entry<'d>>);

pub(in crate::conn::io::ingress) struct Removal<'a, 'd>(
    inline::Occupied<'a, Entry<'d>, ring::Count<'a>>,
);

impl<'a, 'd> Removal<'a, 'd> {
    pub(in crate::conn::io::ingress) fn select(
        table: &'a mut Table<'d>,
        pool: &Pool<'d>,
        id: Id,
        open: Option<event::Token>,
    ) -> Result<Option<Self>, conn::Error> {
        if table.critical.contains(id) {
            return Err(conn::Error::ClosedCriticalStream(id.get()));
        }
        let Some(token) = open else {
            return Ok(table.entries.occupied(id).map(Self));
        };
        let active = table.entries.len();
        let slot = match direction(id)? {
            Direction::Bidi => {
                let capacity = table.limit.get();
                match admit(id, active, capacity, table.entries.entry(id))? {
                    map::Entry::Occupied(slot) => slot,
                    map::Entry::Vacant(slot) => slot.insert(Body {
                        recv: Recv::try_new(pool, token)?,
                        state: State::Request(state::State::default()),
                    }),
                }
            }
            Direction::Uni => {
                let capacity = table.uni_capacity();
                let entry = table.entries.rest_mut().entry(id);
                match admit(id, active, capacity, entry)? {
                    map::Entry::Occupied(slot) => slot,
                    map::Entry::Vacant(slot) => slot.insert(Body {
                        recv: Recv::try_new(pool, token)?,
                        state: State::Uni,
                    }),
                }
                .into()
            }
        };
        Ok(Some(Self(slot)))
    }

    pub(in crate::conn::io::ingress) fn clear(
        mut self,
        budget: &mut conn::ByteBudget,
        waiters: &mut wait::Table,
        retain: bool,
    ) -> Result<Cleared<'a, 'd>, conn::Error> {
        let entry = self.0.get_mut();
        let recv = &mut entry.body.recv;
        waiters.remove(&mut recv.wait).map_err(conn::Error::Wait)?;
        let token = recv.token;
        let bytes = recv.clear(budget)?;
        let retained = if retain && matches!(recv.boundary, Boundary::More) {
            let state = entry
                .body
                .state
                .message_mut()
                .ok_or(conn::Error::RequestStream {
                    stream_id: entry.id.get(),
                })?;
            state.data_barrier = Barrier::Discarding;
            Some(self.0.detach())
        } else {
            self.0.clear();
            None
        };
        Ok((token, bytes, retained))
    }
}
