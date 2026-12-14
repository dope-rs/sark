use crate::conn::event::Retirement;
use crate::conn::machine::streams;
use crate::{
    conn::event,
    frame::numbers,
    server::{
        Connection, Selected, Vacant, lane,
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
    http::{
        field::metadata::section::{rules, storage},
        payload::response::status::Code,
    },
    life::{self, exchange},
    manifold::{
        deadline::control::Transitions,
        duplex::{
            self,
            input::{self, Buf},
        },
        schedule::ControlTurn,
        stream::Boundary,
    },
    request, route,
};
use std::convert::Infallible;

pub struct Duplex<H, B> {
    pub head: H,
    pub nonempty_content_length: bool,
    pub body: B,
    pub boundary: Boundary,
}

pub trait Opening<const CASE: usize, T>: Sized {
    fn from_open(value: T) -> Self;
    fn open_mut(&mut self) -> &mut T;
    fn into_open(self) -> T;
}

impl<'d, H> Duplex<H, event::Buf<'d>> {
    pub fn receive<I: Opening<CASE, Self>, C: Copy, F, M, const DATA: usize, const CASE: usize>(
        mut row: Selected<'_, I, WORK_LANES>,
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
            let product = row.get_mut().open_mut();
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
                    break 'applied Err(
                        numbers::ErrorCode::CODES.reject(flow::Failure::reject(&error))
                    );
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

    pub fn reject<I: run::Incoming<'d>, X: lane::Plan<'d>>(
        mut row: Selected<'_, I>,
        status: Code,
        carrier: &mut Connection<'d, X::Fields>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<crate::conn::DataBlock> {
        let Some(idle) = streams::Idle::acquire(carrier.egress()) else {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        };
        *row.get_mut() = I::status(status);
        status::admitted::<I, Retirement, _, _, _, WORK_LANES, true>(
            row,
            status,
            (turn.clock, turn.now.into()),
            idle,
            turn.owner,
            turn.mode,
            turn.report,
        )
    }

    pub(in crate::server) fn initialize<I: Opening<CASE, Self>, const CASE: usize>(
        row: Vacant<'_, I, WORK_LANES>,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        lane: Index<WORK_LANES>,
    ) {
        row.insert(I::from_open(Self {
            head,
            nonempty_content_length: matches!(length, Some(1..)),
            body: event::Buf::new(),
            boundary,
        }))
        .move_to_back(lane);
    }

    pub fn open<'env, I, Constructor, D, Q, Route, S, X, const FAMILY: usize, const CASE: usize>(
        row: Selected<'_, I>,
        app: &'env S,
        carrier: &mut Connection<'d, X::Fields>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: run::Incoming<'d> + Held<input::State<'d, D, event::Buf<'d>>> + Opening<CASE, Self>,
        'd: 'env,
        D: duplex::Session<'d>,
        Q: route::Schema,
        Q::Head: request::Projection<Q, Data<storage::Bytes> = H>,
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
        let opening = input.into_open();
        let session = match Route::try_empty(&opening.head, app) {
            Ok(session) => session,
            Err(error) => {
                drop(opening);
                let status = error.status();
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
