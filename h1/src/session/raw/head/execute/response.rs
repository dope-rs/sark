use crate::{
    Cursor,
    server::deadline,
    session::{self, BodySlot, Completion},
    switch,
    wire::{self, head::Connection, parsing::Rejection},
};
use core::mem::take;
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire::Spec,
    },
};
use o3::buffer::{self, write::Sink};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};
use sark_http::payload::{fixed, response::dispatch};

/// # Safety
/// `consumed` is an admitted prefix of this unchanged input and the cursor is exclusive.
unsafe fn advance<'d, const HEAD: bool, K: Copy, A, S, T: switch::Engine<'d>, C>(
    turn: &mut session::raw::Turn<'_, 'd, A, S, T, C, K>,
    life: &mut impl sequence::Mode<K>,
    exchange: exchange::Id<K, u64>,
    input: &mut Cursor<'_, '_>,
    consumed: usize,
    discard: usize,
    next: Connection,
) {
    let prefix = unsafe { buffer::raw::Input::from_parts(input, ..consumed) };
    turn.receive
        .advance(prefix, &mut turn.writer.connection, discard, next);
    if HEAD {
        life.observe(life::Event::InputFinished(exchange));
    }
}

/// # Safety
/// `consumed` is an admitted prefix of this unchanged input and the cursor is exclusive.
pub(super) unsafe fn poll<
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
) {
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
    unsafe { advance::<false, _, _, _, _, _>(turn, life, exchange, input, consumed, 0, next) };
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
    'turn,
    'step,
    'a,
    'w,
    'd,
    const HEAD: bool,
    const N: usize,
    ID,
    W,
    L,
    D,
    S,
>(
    mut native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    fixed: [fixed::Body<'d>; N],
    source: S,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    position: session::raw::Consumption<'_, '_>,
) -> session::Step<'step, 'turn, 'd>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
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
    unsafe { advance::<HEAD, _, _, _, _, _>(turn, life, exchange, input, consumed, discard, next) };
    let body = fixed.first();
    session::commit_bytes(
        life,
        &mut turn.writer.output.session,
        exchange,
        &mut turn.writer.capture,
        body.map(|body| body.len()),
    );
    session::retire(life, exchange, &mut turn.writer.capture, source);
    if let Some(body) = body
        && Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err()
    {
        let (native, done) = native.take();
        return done.finish(turn.complete(input, write::raw::Turn::stage(native, *body), life));
    }
    if discard == 0 || turn.receive.discard == 0 {
        native.again()
    } else {
        let (native, done) = native.take();
        done.finish(turn.finish(input, native, None))
    }
}

/// # Safety
/// The request root has no outstanding projected input borrows.
pub(super) unsafe fn external<'turn, 'd, const HEAD: bool, ID, W, L, D, S>(
    native: BodySlot<'_, 'turn, '_, '_, 'd, session::Lane<'d, D, ID, W, L>>,
    source: S,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    position: session::raw::Consumption<'_, '_>,
) -> Completion<'turn, 'd>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let turn = unsafe { &mut *scope.turn };
    let input = unsafe { &mut *position.input };
    let life = scope.life;
    let exchange = message.exchange;
    let next = message.response.connection();
    let consumed = position.consumed;
    let discard = position.discard;
    unsafe { advance::<HEAD, _, _, _, _, _>(turn, life, exchange, input, consumed, discard, next) };
    if let Some(record) = <L::Response as Capture<dispatch::Sync>>::record(&mut turn.writer.capture)
    {
        let fact = take(record);
        session::copied(life, exchange, fact);
        let (native, len, charge) = write::raw::Staged::measure(native);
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
pub(super) unsafe fn stream<'turn, 'd, const HEAD: bool, ID, W, L, D, Member>(
    native: session::Native<'_, 'turn, '_, '_, 'd, D, ID, W, L>,
    member: Member,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    position: session::raw::Consumption<'_, '_>,
) -> Completion<'turn, 'd>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let turn = unsafe { &mut *scope.turn };
    let input = unsafe { &mut *position.input };
    let life = scope.life;
    let exchange = message.exchange;
    let next = message.response.connection();
    let consumed = position.consumed;
    unsafe { poll::<HEAD, true, _, _, _, _, _>(turn, life, exchange, input, consumed, next) };
    turn.writer.capture = Default::default();
    drop(member);
    turn.stream(input, native)
}
