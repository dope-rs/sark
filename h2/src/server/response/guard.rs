use crate::{
    conn::event,
    frame::numbers::ErrorCode,
    server::{
        Buffered, Connection, ParsedHead, RequestHead, Vacant,
        lane::Plan,
        response::opening::{Duplex, Opening},
        task::{input::guard::check, run},
    },
};
use sark_core::{
    body::credit,
    http::method::Method,
    life::Mode as _,
    manifold::{
        deadline::{control::Transitions, timeline::Transition},
        schedule::WorkClass,
    },
    request,
    route::{Schema, guard::Guard},
};
use std::ops::ControlFlow;

pub struct Selection<'row, I, V> {
    pub row: Vacant<'row, I>,
    pub input: V,
}

impl<'d, I, Q, O> Selection<'_, I, credit::Loan<Buffered<'d, ParsedHead<Q>, Q::Body>, O>>
where
    I: run::Incoming<'d>,
    Q: Schema,
    Q::Head: request::Read<Q>,
    O: credit::Origin,
{
    pub fn open<G, S, X, const CASE: usize>(
        self,
        method: &Method,
        app: &S,
        ledger: &mut credit::Ledger<'_, O>,
        carrier: &mut Connection<'d, X::Fields>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> ControlFlow<ErrorCode>
    where
        G: Guard<S>,
        I: Opening<CASE, credit::Loan<Buffered<'d, RequestHead<Q>, Q::Body>, O>>,
        X: Plan<'d, Evidence = event::Retirement>,
    {
        let ((), head, body) = self.input.into_parts();
        let (row, head, (body, _)) = match check::<I, Q, G, S, _, X>(
            self.row,
            head,
            method,
            app,
            (body, ledger),
            carrier,
            turn,
        ) {
            Ok(allowed) => allowed,
            Err(control) => return control,
        };
        row.insert(I::from_open(body.product((), head)));
        ControlFlow::Continue(())
    }
}

impl<'d, I, Q: Schema> Selection<'_, I, Duplex<ParsedHead<Q>, event::Buf<'d>>> {
    pub fn duplex<G, S, X, const CASE: usize>(
        self,
        method: &Method,
        app: &S,
        carrier: &mut Connection<'d, X::Fields>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> ControlFlow<ErrorCode>
    where
        I: run::Incoming<'d> + Opening<CASE, Duplex<RequestHead<Q>, event::Buf<'d>>>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        X: Plan<'d, Evidence = event::Retirement>,
    {
        let Self { row, input } = self;
        let (row, head, body) = match check::<I, Q, G, S, _, X>(
            row, input.head, method, app, input.body, carrier, turn,
        ) {
            Ok(allowed) => allowed,
            Err(control) => return control,
        };
        let key = row.key();
        row.insert(I::from_open(Duplex {
            head,
            nonempty_content_length: input.nonempty_content_length,
            body,
            boundary: input.boundary,
        }))
        .move_to_back(
            WorkClass::Control
                .egress_lane(carrier.protocol().queued() >= turn.limits.max_outbound_bytes),
        );
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, key, Transition::ResponseReady);
        }
        ControlFlow::Continue(())
    }
}
