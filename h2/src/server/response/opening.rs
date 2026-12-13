use crate::conn::event::Retirement;
use crate::conn::machine::streams;
use crate::{
    conn::event,
    frame::numbers,
    server::{
        Connection, Selected, Vacant, lane, payload,
        response::{
            self,
            active::{DuplexState, Held},
            status,
        },
        task::{WORK_LANES, run},
    },
};
use o3::depot::array::Index;
use sark_core::{
    body::flow,
    deadline::control::Transitions,
    duplex::{self, input, input::Buf},
    life::{self, exchange, session::report::Report},
    manifold::{schedule::ControlTurn, stream::Boundary},
    request, route,
};
use sark_http::{
    field::{
        date,
        metadata::section::{rules, storage},
    },
    payload::response::status::Code,
};
use std::{convert::Infallible, time::Instant};

pub struct Duplex<H, B> {
    pub head: H,
    pub nonempty_content_length: bool,
    pub body: B,
    pub boundary: Boundary,
}

impl<'d, H> Duplex<H, event::Buf<'d>> {
    pub fn receive<I, C: Copy, F, M, const DATA: usize>(
        mut row: Selected<'_, I, WORK_LANES>,
        select: impl FnOnce(&mut I) -> &mut Self,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
    ) where
        [(); DATA]: event::AtMostOne,
        F: rules::Policy,
        M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    {
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        if DATA != 0 {
            run::progress(call, boundary, mode);
        }
        let result = 'applied: {
            let product = select(row.get_mut());
            if product.boundary == Boundary::End {
                for data in data {
                    data.discard();
                }
                break 'applied if DATA != 0 {
                    Err(numbers::ErrorCode::ProtocolError)
                } else {
                    Ok(())
                };
            }
            for data in data {
                if let Err(error) = product.body.push(data) {
                    let (data, error) = error.into_parts();
                    M::diagnostic(mode, &error);
                    data.discard();
                    break 'applied Err(payload::Error::Segments(error).code());
                }
            }
            if boundary == Boundary::End {
                product.boundary = boundary;
            }
            Ok(())
        };
        if let Err(code) = result {
            row.retire();
            response::retire::<_, _, true, false>(carrier.egress(), owner, key, mode, code);
            call.retire(mode, life::Outcome::Rejected);
        }
    }

    pub fn reject<I, F, C: Copy, M, P>(
        mut row: Selected<'_, I, WORK_LANES>,
        status: Code,
        clock: (&date::Sampled, Instant),
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: run::Incoming<'d>,
        F: rules::Policy,
        M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
        P: Report<C, crate::Key, crate::conn::Error>,
    {
        let Some(idle) = streams::Idle::acquire(carrier.egress()) else {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        };
        *row.get_mut() = I::status(status);
        status::admitted::<I, Retirement, _, _, _, WORK_LANES, true>(
            row, status, clock, idle, owner, mode, report,
        )
    }

    pub(in crate::server) fn initialize<I>(
        row: Vacant<'_, I, WORK_LANES>,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        make: impl FnOnce(Self) -> I,
        lane: Index<WORK_LANES>,
    ) {
        row.insert(make(Self {
            head,
            nonempty_content_length: matches!(length, Some(1..)),
            body: event::Buf::new(),
            boundary,
        }))
        .move_to_back(lane);
    }

    pub fn open<'env, I, Constructor, D, Q, Route, S, X, const FAMILY: usize>(
        row: Selected<'_, I, WORK_LANES>,
        select: impl FnOnce(I) -> Self,
        app: &'env S,
        carrier: &mut Connection<'d, X::Fields>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: run::Incoming<'d> + Held<input::State<'d, D, event::Buf<'d>>>,
        'd: 'env,
        D: duplex::Session<'d>,
        Q: route::Schema,
        Q::Head: request::Projection<Q, Data<storage::Bytes> = H>,
        <Q as route::Schema>::Body: flow::Buffer<'d>,
        for<'value> Q: route::Project<
                'd,
                &'value mut <<Q as route::Schema>::Body as flow::Buffer<'d>>::Ready<'env>,
                Infallible,
            >,
        Route: duplex::Route<'env, S, Request = Q>,
        Route::Session: duplex::Session<'d>,
        Constructor: duplex::Construct<Route::Session, FAMILY, Output = D>,
        X: lane::Plan<'d>,
    {
        use crate::server::task::input::reject::close;
        let owner = turn.owner;
        let mode = &mut *turn.mode;
        let report = &mut *turn.report;
        let Some(idle) = streams::Idle::acquire(carrier.egress()) else {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        };
        let (input, vacant) = row.take();
        let opening = select(input);
        let session = if opening.nonempty_content_length {
            Err(Code::BAD_REQUEST)
        } else {
            Route::try_empty(&opening.head, app).map_err(route::Reject::status)
        };
        let session = match session {
            Ok(session) => session,
            Err(status) => {
                drop(opening);
                return status::admitted::<I, Retirement, _, _, _, WORK_LANES, true>(
                    vacant.insert(I::status(status)),
                    status,
                    (turn.clock, turn.now.into()),
                    idle,
                    owner,
                    mode,
                    report,
                );
            }
        };
        let key = vacant.key();
        drop(opening.head);
        let session = <Constructor as duplex::Construct<_, FAMILY>>::construct(session);
        let input = match opening.boundary {
            Boundary::End => input::State::finished(session, opening.body),
            Boundary::More => input::State::open(session, opening.body),
        };
        let claim = match streams::prepare_duo(idle, key) {
            Ok(claim) => claim,
            Err(error) => {
                let code = response::reported(owner, key, error, mode, report);
                drop(input);
                close::<_, _, true>(carrier.egress(), exchange::Id::new(owner, key), code, mode);
                return ControlTurn::idle();
            }
        };
        let row = vacant.insert(I::begin(DuplexState::new(input, claim)));
        DuplexState::head(row, carrier, owner, mode, report)
    }
}
