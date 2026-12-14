use crate::{
    conn::event,
    server::{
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
        schedule::{LANES, Report},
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
    pub(in crate::server) fn receive<
        'd,
        ID: Identity + 'd,
        X,
        O: credit::Origin,
        const DATA: usize,
    >(
        &mut self,
        book: &mut run::Book<'_, R::Incoming<O>, O, LANES>,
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
        if let Some(row) = book.requests.entry(key) {
            let control = R::data(
                self,
                run::Input {
                    row: row.into_inner(),
                    ledger: &mut book.body_credit,
                    native: conn,
                    turn,
                },
                data,
                boundary,
            );
            book.requests.account(control);
        }
    }

    pub(in crate::server) fn pump<
        'd,
        ID: Identity + 'd,
        X,
        O: credit::Origin,
        const N: usize,
        const ROUND: bool,
        const TASK: bool,
    >(
        &mut self,
        book: &mut run::Book<'_, R::Incoming<O>, O, N>,
        conn: &mut Connection<'d, X::Fields, R::Evidence>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> Report
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = R::Evidence>,
        X::Report: run::Diagnostics<conn::Id<'d, ID>, X::Mode, R::Evidence, TASK>,
        R: run::Select<'d, ID, N, TASK, Registry = S, Index = T>,
    {
        let mut round = book.requests.round::<ROUND>();
        while let Some((row, advance)) = round.next_entry() {
            if conn.protocol().queued() >= turn.limits.max_outbound_bytes {
                break;
            }
            let Some(_permit) = turn.work.permit() else {
                break;
            };
            let action = R::select::<_, _, 0>(
                self,
                run::Input {
                    row,
                    ledger: &mut book.body_credit,
                    native: conn,
                    turn,
                },
            );
            advance.account(action);
        }
        round.finish().1
    }

    pub(in crate::server::task) fn lane<
        'd,
        ID: Identity + 'd,
        X,
        O: credit::Origin,
        const N: usize,
        const LANE: usize,
        const TASK: bool,
    >(
        &mut self,
        book: &mut run::Book<'_, R::Incoming<O>, O, N>,
        conn: &mut Connection<'d, X::Fields, R::Evidence>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = R::Evidence>,
        X::Report: run::Diagnostics<conn::Id<'d, ID>, X::Mode, R::Evidence, TASK>,
        R: run::Select<'d, ID, N, TASK, Registry = S, Index = T>,
    {
        let Some(row) = book.requests.front(Index::<N>::at::<LANE>()) else {
            return;
        };
        let action = R::select::<_, _, LANE>(
            self,
            run::Input {
                row,
                ledger: &mut book.body_credit,
                native: conn,
                turn,
            },
        );
        book.requests.account(action);
    }
}
