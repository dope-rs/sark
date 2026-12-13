use crate::{
    conn::{DataBlock, event},
    server::{
        Selected,
        lane::Plan,
        task::{Connection, run},
    },
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::array::Index;
use sark_core::{
    body::credit,
    life::mode::Disabled,
    manifold::{
        schedule::{ControlTurn, LANES, Report},
        stream::Boundary,
    },
};
use std::pin::Pin;

/// The running worker and the registration authorities for this connection.
pub struct Router<'a, R, S, T> {
    pub core: Pin<&'a mut R>,
    pub registry: &'a mut S,
    pub index: &'a mut T,
}

impl<R, S, T> Router<'_, R, S, T> {
    pub(super) fn dispatch<
        'd,
        ID: Identity + 'd,
        X,
        O: credit::Origin,
        const N: usize,
        const LANE: usize,
        const TASK: bool,
        const DATA: usize,
        const EVENTS: usize,
    >(
        &mut self,
        row: Selected<'_, R::Incoming<O>, N>,
        ledger: &mut credit::Ledger<'_, O>,
        conn: &mut Connection<'d, X::Fields, R::Evidence>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
        received: [([event::DataPayload<'d>; DATA], Boundary); EVENTS],
    ) -> ControlTurn<DataBlock>
    where
        [(); DATA]: event::AtMostOne,
        R: run::Select<'d, ID, N, TASK, Registry = S, Index = T>,
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = R::Evidence>,
        X::Report: run::Diagnostics<conn::Id<'d, ID>, X::Mode, R::Evidence, TASK>,
    {
        const { assert!(EVENTS <= 1) };
        let input = run::Input {
            row,
            ledger,
            native: conn,
            turn,
        };
        match received.into_iter().next() {
            Some((data, boundary)) => R::data(self, input, data, boundary),
            None => R::select::<_, _, LANE>(self, input),
        }
    }

    pub(in crate::server) fn receive<'d, ID: Identity + 'd, X, const DATA: usize>(
        &mut self,
        book: &mut run::Requests<'d, R, LANES>,
        key: crate::Key,
        conn: &mut Connection<'d, X::Fields, R::Evidence>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) where
        [(); DATA]: event::AtMostOne,
        R: run::Select<'d, ID, LANES, false, Registry = S, Index = T>,
        X: Plan<'d, Conn = conn::Id<'d, ID>, Mode = Disabled, Evidence = R::Evidence>,
        X::Report: run::Diagnostics<conn::Id<'d, ID>, Disabled, R::Evidence, false>,
    {
        book.enter(|book| {
            if let Some(row) = book.requests.entry(key) {
                let control = self.dispatch::<ID, _, _, LANES, 0, false, DATA, 1>(
                    row.into_inner(),
                    &mut book.body_credit,
                    conn,
                    turn,
                    [(data, boundary)],
                );
                book.requests.account(control);
            }
        })
    }

    pub(in crate::server) fn pump<
        'd,
        ID: Identity + 'd,
        X,
        const N: usize,
        const ROUND: bool,
        const TASK: bool,
    >(
        &mut self,
        book: &mut run::Requests<'d, R, N>,
        conn: &mut Connection<'d, X::Fields, R::Evidence>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> Report
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = R::Evidence>,
        X::Report: run::Diagnostics<conn::Id<'d, ID>, X::Mode, R::Evidence, TASK>,
        R: run::Select<'d, ID, N, TASK, Registry = S, Index = T>,
    {
        book.enter(|book| {
            let mut round = book.requests.round::<ROUND>();
            while let Some((entry, advance)) = round.next_entry() {
                if conn.protocol().queued() >= turn.limits.max_outbound_bytes {
                    break;
                }
                let Some(_permit) = turn.work.permit() else {
                    break;
                };
                let turn = self.dispatch::<ID, _, _, N, 0, TASK, 0, 0>(
                    entry,
                    &mut book.body_credit,
                    conn,
                    turn,
                    [],
                );
                advance.account(turn);
            }
            round.finish().1
        })
    }

    pub(in crate::server::task) fn lane<
        'd,
        ID: Identity + 'd,
        X,
        const N: usize,
        const LANE: usize,
        const TASK: bool,
    >(
        &mut self,
        book: &mut run::Requests<'d, R, N>,
        conn: &mut Connection<'d, X::Fields, R::Evidence>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = R::Evidence>,
        X::Report: run::Diagnostics<conn::Id<'d, ID>, X::Mode, R::Evidence, TASK>,
        R: run::Select<'d, ID, N, TASK, Registry = S, Index = T>,
    {
        book.enter(|book| {
            let Some(selected) = book.requests.front(Index::<N>::at::<LANE>()) else {
                return;
            };
            let turn = self.dispatch::<ID, _, _, N, LANE, TASK, 0, 0>(
                selected,
                &mut book.body_credit,
                conn,
                turn,
                [],
            );
            book.requests.account(turn);
        })
    }
}
