use crate::{
    Cursor,
    server::deadline,
    session::{self, BodySlot, Completion, serve},
    switch,
    wire::{
        self,
        head::Connection,
        parsing::{Reason, Rejection},
    },
};
use core::mem::take;
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire::Spec,
    },
};
use o3::buffer::write::Sink;
use sark_core::http::payload::{fixed, response::dispatch};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};

fn advance<'a, 'c, 'f, 'd, const HEAD: bool, K: Copy, A, S, T: switch::Engine<'d>, C>(
    turn: &mut serve::Turn<'_, 'd, A, S, T, C, K>,
    life: &mut impl sequence::Mode<K>,
    exchange: exchange::Id<K, u64>,
    position: serve::Consumption<'a, 'c, 'f>,
    next: Connection,
) -> &'a mut Cursor<'c, 'f> {
    let input = turn.receive.advance(
        position.input,
        &mut turn.writer.connection,
        position.discard,
        next,
    );
    if HEAD {
        life.observe(life::Event::InputFinished(exchange));
    }
    input
}

pub(super) fn poll<
    'a,
    'c,
    'f,
    'd,
    const HEAD: bool,
    const STREAM: bool,
    K: Copy,
    L: sequence::Mode<K>,
    A,
    T: switch::Engine<'d>,
    C,
>(
    turn: &mut serve::Turn<'_, 'd, A, L::Session, T, C, K>,
    life: &mut L,
    exchange: exchange::Id<K, u64>,
    position: serve::Consumption<'a, 'c, 'f>,
    next: Connection,
) -> &'a mut Cursor<'c, 'f> {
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
    turn.receive
        .advance(position.input, &mut turn.writer.connection, 0, next)
}

pub(super) fn reject<'d, const HEAD: bool, const POLLED: bool, K: Copy, Source>(
    life: &mut impl sequence::Mode<K>,
    exchange: exchange::Id<K, u64>,
    reason: &mut Option<Reason<'d>>,
    cause: wire::Failure,
    source: Source,
) {
    if POLLED {
        drop(source);
    }
    if POLLED || HEAD {
        *reason = Some(session::reject::<_, _, HEAD>(
            life,
            exchange,
            Rejection::Failed(cause),
        ));
    }
}

pub(super) fn immediate<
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
    mut native: session::Native<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    mut end: usize,
    fixed: [fixed::Body<'d>; N],
    source: S,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: serve::Message<conn::Id<'d, ID>, ()>,
    position: serve::Consumption<'_, '_, '_>,
) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let serve::RequestScope { turn, life } = scope;
    let exchange = message.exchange;
    let next = message.response.connection();
    let discard = position.discard;
    const {
        assert!(N <= 1);
    }
    let input = advance::<HEAD, _, _, _, _, _>(turn, life, exchange, position, next);
    let body = fixed.first();
    session::commit_bytes(
        life,
        &mut turn.writer.output.session,
        exchange,
        &mut turn.writer.capture,
        body.map(|body| body.len()),
    );
    session::retire(life, exchange, &mut turn.writer.capture, source);
    if let Some(body) = body {
        let mut out = native.get_mut().header();
        if Sink::write_slice(&mut out, body.as_slice()).is_err() {
            let staged = write::Turn::stage(native, body.as_slice());
            return session::Step::Break(turn.complete(input, staged, life));
        }
        end = out.len();
    }
    if discard == 0 || turn.receive.discard == 0 {
        session::Step::Continue(session::Next(session::Ready(native), end))
    } else {
        session::Step::Break(turn.finish(input, native, None))
    }
}

pub(super) fn external<'turn, 'd, const HEAD: bool, ID, W, L, D, S>(
    native: BodySlot<'_, 'turn, '_, '_, 'd, session::Lane<'d, D, ID, W, L>>,
    source: S,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: serve::Message<conn::Id<'d, ID>, ()>,
    position: serve::Consumption<'_, '_, '_>,
) -> Completion<'turn, 'd>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let serve::RequestScope { turn, life } = scope;
    let exchange = message.exchange;
    let next = message.response.connection();
    let input = advance::<HEAD, _, _, _, _, _>(turn, life, exchange, position, next);
    if let Some(record) = <L::Response as Capture<dispatch::Sync>>::record(&mut turn.writer.capture)
    {
        let fact = take(record);
        session::copied(life, exchange, fact);
        let (native, len, charge) = write::Staged::measure(native);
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

pub(super) fn stream<'turn, 'd, const HEAD: bool, ID, W, L, D, Member>(
    native: session::Native<'_, 'turn, '_, '_, 'd, D, ID, W, L>,
    member: Member,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: serve::Message<conn::Id<'d, ID>, ()>,
    position: serve::Consumption<'_, '_, '_>,
) -> Completion<'turn, 'd>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let serve::RequestScope { turn, life } = scope;
    let exchange = message.exchange;
    let next = message.response.connection();
    let input = poll::<HEAD, true, _, _, _, _, _>(turn, life, exchange, position, next);
    turn.writer.capture = Default::default();
    drop(member);
    turn.stream(input, native)
}
