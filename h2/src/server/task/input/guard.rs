use crate::server::response::opening::Opening;
use crate::{
    conn::{Error, event},
    frame::numbers::ErrorCode,
    server::{
        ParsedHead, RequestHead, Vacant,
        lane::Plan,
        task::{Buffered, Connection, Phase, input::reject, run, works::ADMISSION_LANE},
    },
};
use o3::depot::{array::Index, map::keyed::exact::Refusal};
use sark_core::http::{field::metadata::section::rules, method::Method};
use sark_core::{
    body::{admit, credit, flow},
    request,
    route::{
        Schema,
        guard::{Guard, Head},
    },
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

type Checked<T> = Result<T, ControlFlow<ErrorCode>>;
type Decision<T, Q> =
    ControlFlow<Result<ControlFlow<ErrorCode>, Error>, (T, RequestHead<Q>, admit::Start)>;

pub(in crate::server) fn can_write<F: rules::Policy>(
    native: &mut Connection<'_, F>,
    maximum: usize,
) -> bool {
    native.protocol().queued() < maximum && native.protocol().is_idle()
}

fn view<'head, Q: Schema>(head: &'head ParsedHead<Q>, method: &'head Method) -> Head<'head> {
    let head = head.owner();
    Head::from_parts(method, head.form(), Some(head.path()), head.authority())
}

pub(in crate::server) fn check<'row, 'd, I, Q, G, S, R, X>(
    row: Vacant<'row, I>,
    head: ParsedHead<Q>,
    method: &Method,
    app: &S,
    body: R,
    carrier: &mut Connection<'d, X::Fields, X::Evidence>,
    turn: &mut run::Turn<'_, '_, 'd, X>,
) -> Checked<(Vacant<'row, I>, RequestHead<Q>, R)>
where
    I: run::Incoming<'d>,
    Q: Schema,
    Q::Head: request::Read<Q>,
    G: Guard<S>,
    R: reject::Reject,
    X: Plan<'d>,
    X::Report: run::Diagnostics<X::Conn, X::Mode, X::Evidence, true>,
{
    'checked: {
        let reply = match G::check::<Infallible>(view::<Q>(&head, method), app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let mut place = MaybeUninit::uninit();
        let response = reject::emit::<_, _, X>(reply, row, carrier, turn, &mut place);
        drop(head);
        return Err(reject::denied(response, body, turn));
    }
    Ok((row, <Q::Head as request::Read<Q>>::project(head), body))
}

pub(in crate::server::task) fn initial<'row, 'd, I, Q, G, S, X>(
    row: Result<Vacant<'row, I>, Refusal<crate::Key>>,
    head: ParsedHead<Q>,
    method: &Method,
    app: &S,
    carrier: &mut Connection<'d, X::Fields, X::Evidence>,
    turn: &mut run::Turn<'_, '_, 'd, X>,
) -> Checked<(Vacant<'row, I>, RequestHead<Q>)>
where
    I: run::Incoming<'d>,
    Q: Schema,
    Q::Head: request::Read<Q>,
    G: Guard<S>,
    X: Plan<'d>,
    X::Report: run::Diagnostics<X::Conn, X::Mode, X::Evidence, true>,
{
    let Ok(row) = row else {
        return Err(ControlFlow::Break(ErrorCode::InternalError));
    };
    let (row, head, ()) = check::<I, Q, G, S, _, X>(row, head, method, app, (), carrier, turn)?;
    Ok((row, head))
}

pub(in crate::server::task) fn select<'row, 'd, I, Q, C, G, S, O, X, const CASE: usize>(
    row: Result<Vacant<'row, I>, Refusal<crate::Key>>,
    (native, turn): (
        &mut Connection<'d, X::Fields>,
        &mut run::Turn<'_, '_, 'd, X>,
    ),
    head: ParsedHead<Q>,
    start: admit::Start,
    method: &Method,
    ledger: &credit::Ledger<'_, O>,
    app: &S,
) -> Decision<Vacant<'row, I>, Q>
where
    I: run::Incoming<'d>,
    Q: Schema,
    Q::Head: request::Read<Q>,
    C: flow::Buffer<'d>,
    I: Opening<CASE, credit::Loan<Buffered<'d, ParsedHead<Q>, C>, O>>
        + Phase<CASE, credit::Loan<Buffered<'d, ParsedHead<Q>, C, admit::Buffered>, O>>,
    G: Guard<S>,
    O: credit::Origin,
    X: Plan<'d, Evidence = event::Retirement>,
{
    if can_write(native, turn.limits.max_outbound_bytes) {
        return match initial::<I, Q, G, S, X>(row, head, method, app, native, turn) {
            Ok((row, head)) => ControlFlow::Continue((row, head, start)),
            Err(control) => ControlFlow::Break(Ok(control)),
        };
    }
    let row = match row {
        Ok(row) => row,
        Err(failure) => return ControlFlow::Break(Err(Error::Incoming(failure))),
    };
    let value = match start {
        admit::Start::Open(track) => I::from_open(ledger.start::<C, _, _>(track).product((), head)),
        admit::Start::Finished(empty) => {
            I::from_end(ledger.empty::<C, _, _>(empty).product((), head))
        }
    };
    row.insert(value)
        .move_to_back(Index::at::<ADMISSION_LANE>());
    ControlFlow::Break(Ok(ControlFlow::Continue(())))
}
