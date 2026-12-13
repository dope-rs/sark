use crate::{
    conn::event,
    frame::numbers::ErrorCode,
    server::{
        Vacant,
        lane::Plan,
        payload,
        response::{guard::Selection, status},
        task::{
            Buffer, Connection, Guarded, Product, WORK_LANES, identify,
            input::{admit::fields, guard, reject::Reject},
            run,
        },
    },
};
use dope::core::BranchError;
use sark_core::{
    body::{self, admit, credit, flow},
    life::Mode as _,
    request::Read,
    route::{self, guard::Guard},
};
use sark_http::{method::Method, request::Seq};
use std::{convert::Infallible, ops::ControlFlow};

type Request<'row, 'd, I, Q, P, O> =
    Result<(Vacant<'row, I>, credit::Loan<Product<'d, Q, P>, O>), ControlFlow<ErrorCode>>;

fn failed(error: credit::Error) -> ControlFlow<ErrorCode> {
    ControlFlow::Break(payload::Error::Body(body::Error::Credit(error)).code())
}

pub(in crate::server::task) fn request<'row, 'd, I, Q, G, S, O, X, P, Next>(
    Selection { row, input }: Guarded<'row, 'd, I, Q, O, P>,
    method: &Method,
    app: &S,
    ids: &Seq<'d>,
    ledger: &mut credit::Ledger<'_, O>,
    carrier: &mut Connection<'d, X::Fields>,
    turn: &mut run::Turn<'_, '_, 'd, X>,
) -> Request<'row, 'd, I, Q, Next, O>
where
    I: run::Incoming<'d>,
    Q: route::Own<'d, Infallible, Infallible>,
    Q::Head: Read<Q>,
    G: Guard<S>,
    O: credit::Origin,
    X: Plan<'d, Evidence = event::Retirement>,
    P: admit::Phase<
            Track<usize> = Next::Track<usize>,
            Storage<'d, Buffer<'d, Q>, Infallible, Infallible> =
                <Buffer<'d, Q> as flow::Buffer<'d>>::Storage<Infallible, Infallible>,
        >,
    Next: admit::Phase,
    Next::Storage<'d, Q::Codec, Infallible, Infallible>:
        From<<Q::Codec as flow::Codec<'d>>::Open<Infallible, Infallible>>,
{
    let ((), head, body) = input.into_parts();
    let (row, head, (body, ledger)) =
        guard::check::<I, Q, G, S, _, X>(row, head, method, app, (body, ledger), carrier, turn)?;
    let mode = &mut *turn.mode;
    let call = identify(turn.owner, row.key());
    let code = 'install: {
        let Ok(id) = ids.try_next() else {
            drop(head);
            (body, ledger).release(mode, call).map_err(failed)?;
            return Err(ControlFlow::Break(ErrorCode::RefusedStream));
        };
        let fields = match fields::<Q>(head, id) {
            Ok(fields) => fields,
            Err(code) => {
                (body, ledger).release(mode, call).map_err(failed)?;
                break 'install code;
            }
        };
        let (release, error) =
            match flow::Receiver::<'d, Q::Codec, Infallible, Infallible, Next>::seed(body, id) {
                Ok(body) => return Ok((row, body.product(id, fields))),
                Err(failure) => failure,
            };
        drop(fields);
        let freed = release.try_abandon(ledger, &mut mode.body(call));
        match error.into() {
            BranchError::First(error) => {
                mode.diagnostic(&error);
                let code = flow::Failure::reject(&error).status();
                drop(error);
                freed.map_err(failed)?;
                code
            }
            BranchError::Second(error) => {
                mode.diagnostic(&error);
                let code = ErrorCode::CODES.reject(flow::Failure::reject(&error));
                drop(error);
                freed.map_err(failed)?;
                return Err(ControlFlow::Break(code));
            }
        }
    };
    status::install::<I, X::Conn, _, WORK_LANES, true>(
        row,
        code,
        carrier.protocol().queued() >= turn.limits.max_outbound_bytes,
        mode,
    );
    Err(ControlFlow::Continue(()))
}
