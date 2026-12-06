use crate::{
    Cursor,
    server::deadline,
    session::{self, Completion, Full},
    switch,
    wire::{self, head::Connection, parsing::Rejection},
};
use core::{mem::take, ops::ControlFlow};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire::Spec,
    },
};
use o3::buffer::write::Sink;
use sark_core::{
    life::{
        self, exchange,
        response::{Capture, Record},
        sequence,
    },
    manifold::Content,
};
use sark_http::payload::{fixed, response::dispatch};

fn advance<'d, const HEAD: bool, const COMMITTED: bool, K: Copy, A, S, T: switch::Engine<'d>, C>(
    turn: &mut session::raw::Turn<'_, 'd, A, S, T, C, K>,
    life: &mut impl sequence::Mode<K>,
    exchange: exchange::Id<K, u64>,
    input: &mut Cursor<'_, '_>,
    consumed: usize,
    discard: usize,
    next: Connection,
) -> ControlFlow<()> {
    match turn
        .receive
        .advance(input, &mut turn.writer.connection, consumed, discard, next)
    {
        Ok(()) => {
            if HEAD {
                life.observe(life::Event::InputFinished(exchange));
            }
            ControlFlow::Continue(())
        }
        Err(error) => {
            let cause = wire::Failure::Input(error);
            if COMMITTED {
                life.diagnostic(&cause);
                turn.writer.output.reason = Some(cause.body());
            } else {
                session::reject::<_, _, HEAD>(
                    life,
                    exchange,
                    Rejection::Failed(cause),
                    &mut turn.writer.output.reason,
                );
            }
            ControlFlow::Break(())
        }
    }
}

pub(super) fn poll<
    'd,
    const HEAD: bool,
    const STREAM: bool,
    K: Copy,
    L: sequence::Mode<K>,
    A,
    T: switch::Engine<'d>,
    C,
>(
    turn: &mut session::raw::Turn<'_, 'd, A, L::Session, T, C, K>,
    life: &mut L,
    exchange: exchange::Id<K, u64>,
    input: &mut Cursor<'_, '_>,
    consumed: usize,
    next: Connection,
) -> ControlFlow<()> {
    if HEAD {
        life.observe(life::Event::InputFinished(exchange));
    }
    life.commit(
        &mut turn.writer.output.session,
        exchange,
        0,
        Default::default(),
    );
    if STREAM {
        life.observe(life::Event::TaskAdmitted(exchange));
    } else {
        exchange.retire(life, life::Outcome::Completed);
    }
    advance::<false, true, _, _, _, _, _>(turn, life, exchange, input, consumed, 0, next)
}

pub(super) fn reject<'d, const HEAD: bool, const POLLED: bool, K: Copy, Source>(
    life: &mut impl sequence::Mode<K>,
    exchange: exchange::Id<K, u64>,
    reason: &mut Option<fixed::Body<'d>>,
    cause: wire::Failure,
    source: Source,
) {
    if POLLED {
        drop(source);
        session::reject::<_, _, HEAD>(life, exchange, Rejection::Failed(cause), reason);
    } else {
        if HEAD {
            session::reject::<_, _, HEAD>(life, exchange, Rejection::Failed(cause), reason);
        }
        drop(source);
    }
}

/// # Safety
/// The request root has no borrowed input fields when its state is observed by idle.
pub(super) unsafe fn immediate<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const HEAD: bool,
    const N: usize,
    ID,
    W,
    L,
    D,
    S,
>(
    mut native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    fixed: [fixed::Body<'d>; N],
    source: S,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    position: super::super::Consumption<'_, '_, impl Sized>,
) -> session::Step<session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let state = scope.state;
    let turn = unsafe { &mut *scope.turn };
    let input = unsafe { &mut *position.input };
    let life = scope.life;
    let exchange = message.exchange;
    let next = message.response.connection();
    let consumed = position.consumed;
    let discard = position.discard;
    const {
        assert!(N <= 1);
    }
    if advance::<HEAD, false, _, _, _, _, _>(turn, life, exchange, input, consumed, discard, next)
        .is_break()
    {
        drop(source);
        turn.writer.rewind(&mut native);
        return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
    }
    match fixed.first() {
        None => session::commit_inline(
            life,
            &mut turn.writer.output.session,
            exchange,
            &mut turn.writer.capture,
        ),
        Some(body) => session::commit_fixed(
            life,
            &mut turn.writer.output.session,
            exchange,
            &mut turn.writer.capture,
            body,
        ),
    }
    session::retire(life, exchange, &mut turn.writer.capture, source);
    if let [body] = fixed.as_slice()
        && Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err()
    {
        return ControlFlow::Break(turn.complete(
            input,
            write::raw::Output::stage(native, *body),
            life,
        ));
    }
    if discard == 0 || turn.receive.discard == 0 {
        ControlFlow::Continue(native)
    } else {
        ControlFlow::Break(turn.flush(input, native))
    }
}

/// # Safety
/// The request root has no outstanding projected input borrows.
pub(super) unsafe fn external<'out, 'a, 'w, 'd: 'a + 'w, const HEAD: bool, ID, W, L, D, S>(
    native: Full<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    source: S,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    position: super::super::Consumption<'_, '_, impl Sized>,
) -> Completion
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let state = scope.state;
    let turn = unsafe { &mut *scope.turn };
    let input = unsafe { &mut *position.input };
    let life = scope.life;
    let exchange = message.exchange;
    let next = message.response.connection();
    let consumed = position.consumed;
    let discard = position.discard;
    if advance::<HEAD, false, _, _, _, _, _>(turn, life, exchange, input, consumed, discard, next)
        .is_break()
    {
        drop(source);
        let mut native = write::raw::Output::clear(native);
        turn.writer.rewind(&mut native);
        return unsafe { turn.idle(state, input, native, life) };
    }
    if let Some(record) = <L::Response as Capture<dispatch::Sync>>::record(&mut turn.writer.capture)
    {
        let fact = take(record);
        session::copied(life, exchange, fact);
        let (native, len, charge) = write::raw::Output::measure(native);
        let linked = match fact {
            Record::Linked => charge,
            Record::Copied(_) | Record::None => Default::default(),
        };
        life.commit_link(
            &mut turn.writer.output.session,
            exchange,
            len,
            charge,
            linked,
        );
        session::retire(life, exchange, &mut turn.writer.capture, source);
        return turn.complete(input, native, life);
    }
    session::retire(life, exchange, &mut turn.writer.capture, source);
    turn.complete(input, native, life)
}

/// # Safety
/// The stream key has been admitted and the request root is available to idle.
pub(super) unsafe fn stream<'out, 'a, 'w, 'd: 'a + 'w, const HEAD: bool, ID, W, L, D, Member>(
    mut native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    member: Member,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    position: super::super::Consumption<'_, '_, impl Sized>,
) -> Completion
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let state = scope.state;
    let turn = unsafe { &mut *scope.turn };
    let input = unsafe { &mut *position.input };
    let life = scope.life;
    let exchange = message.exchange;
    let next = message.response.connection();
    let consumed = position.consumed;
    if poll::<HEAD, true, _, _, _, _, _>(turn, life, exchange, input, consumed, next).is_break() {
        turn.writer.rewind(&mut native);
        drop(member);
        return unsafe { turn.idle(state, input, native, life) };
    }
    turn.writer.capture = Default::default();
    drop(member);
    turn.stream(input, native)
}
