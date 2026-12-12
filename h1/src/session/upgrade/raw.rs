use crate::{
    pump,
    server::deadline,
    session,
    switch::{self, Engine},
    wire::parsing::Rejection,
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire::{
            self,
            receive::{self, mode, scoped},
        },
    },
};
use o3::{
    buffer::{
        self, View, hold, resident, segments,
        storage::{self, provided},
        write::Sink,
    },
    mem::slot,
};
use sark_core::{
    duplex::{self, machine},
    life::{self, sequence},
};
use sark_http::{h1::switch::Kind, payload::fixed};
use std::mem::MaybeUninit;

/// # Safety
/// All selected request-field loans have ended before state is observed.
pub(in crate::session) unsafe fn connect<
    'turn,
    'env,
    'step,
    'a,
    'w,
    'd,
    const HEAD: bool,
    const FAMILY: usize,
    const OP: usize,
    ID,
    W,
    L,
    D,
    Source,
>(
    outcome: Result<<D::Route as duplex::Route<'env, D::State>>::Session, crate::wire::Failure>,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    position: session::raw::Consumption<'_, '_>,
    source: Source,
    native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Step<'step, 'turn, 'd>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: session::raw::Head<'env, 'd, ID, W, L, OP>,
    D::Route: duplex::Route<'env, D::State>,
    D: duplex::Construct<<D::Route as duplex::Route<'env, D::State>>::Session, FAMILY>,
    <D as duplex::Construct<<D::Route as duplex::Route<'env, D::State>>::Session, FAMILY>>::Output:
        duplex::Session<'d>,
    D::Switch: switch::Engine<
            'd,
            Raw = machine::Machine<
                'd,
                <D as duplex::Construct<
                    <D::Route as duplex::Route<'env, D::State>>::Session,
                    FAMILY,
                >>::Output,
            >,
        >,
{
    let state = scope.state;
    let turn = unsafe { &mut *scope.turn };
    let input = unsafe { &mut *position.input };
    let life = &mut *scope.life;
    let exchange = message.exchange;
    let raw = match outcome {
        Ok(session) => machine::Machine::new(D::construct(session)),
        Err(error) => {
            drop(source);
            if HEAD {
                return unsafe {
                    scope.reject(input, exchange, (), Rejection::Failed(error), native)
                };
            }
            session::reject::<_, _, false>(
                life,
                exchange,
                Rejection::Failed(error),
                &mut turn.writer.output.reason,
            );
            turn.writer.capture = Default::default();
            return native.idle(turn, unsafe { &*state }, input, life, None);
        }
    };
    let (native, done) = native.take();
    done.finish(unsafe {
        stage::<HEAD, false, D, ID, W, L, _>(
            scope,
            message,
            position.input,
            position.consumed,
            source,
            raw,
            native,
        )
    })
}

pub(in crate::session) unsafe fn stage<
    'turn,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const HEAD: bool,
    const UPGRADE: bool,
    D,
    ID,
    W,
    L,
    S,
>(
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: session::raw::Message<conn::Id<'d, ID>, ()>,
    cursor: *mut crate::Cursor<'_, '_>,
    consumed: usize,
    source: S,
    raw: <D::Switch as switch::Engine<'d>>::Raw,
    mut native: session::Native<'out, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Completion<'turn, 'd>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let state = scope.state;
    let turn = unsafe { &mut *scope.turn };
    let input = unsafe { &mut *cursor };
    let life = scope.life;
    let exchange = message.exchange;
    let response = message.response;
    drop(source);
    if HEAD {
        life.observe(life::Event::InputFinished(exchange));
    }
    life.commit(
        &mut turn.writer.output.session,
        exchange,
        0,
        Default::default(),
    );
    exchange.retire(life, life::Outcome::Completed);
    let advanced = input.advance(consumed);
    if let Err(error) = advanced {
        let error = crate::wire::Failure::Input(error);
        life.diagnostic(&error);
        turn.writer.output.reason = Some(error.body());
        drop(raw);
        turn.writer.rewind(native.get_mut());
        return turn.idle(unsafe { &*state }, input, native, life, None);
    }
    let kind = if UPGRADE {
        Kind::Upgrade
    } else {
        Kind::Connect
    };
    let staged = match turn
        .transitions
        .try_stage(switch::Transition::new(kind, raw))
    {
        Ok(staged) => staged,
        Err(error) => {
            let reason = pump::Reject::Switch {
                actual: error.mode(),
                attempted: error.attempted(),
            };
            drop(error);
            turn.writer.rewind(native.get_mut());
            input.clear();
            turn.writer.output.connection = turn.writer.connection;
            return Err(reason);
        }
    };
    turn.writer.capture = Default::default();
    if !UPGRADE {
        let body = fixed::Body::new(response.version().connect());
        if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
            let native = write::raw::Turn::stage(native, body);
            turn.settle(input, Some(staged))?;
            return Ok(session::publish(
                native,
                life,
                &mut turn.writer.output.session,
                turn.id,
                turn.writer.connection,
            )
            .map(|()| session::Flow::Continue));
        }
    }
    turn.finish(input, native, Some(staged))
}

pub(in crate::session) fn retain<'w, 'd: 'w, D, W, P>(
    slot: machine::Input<'_, 'd, D>,
    head: &scoped::Head<'_, 'w, 'd, W, P>,
    suffix: Option<View<'_, receive::Chunk<'w, 'd, W, provided::raw::Paid<P>, mode::Disabled>>>,
) -> Result<(), hold::Error>
where
    P: resident::Payer,
    W: wire::Spec + 'w,
    D: duplex::Session<'d>,
{
    let mut place = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
    let out = slot::Vacant::new(&mut place);
    let input = match suffix {
        None => View::new(head.input()),
        Some(view) if view.is_empty() => {
            hold::raw::Retain::try_copy(view, *head.budget(), out)?;
            return Ok(());
        }
        Some(view) => view,
    };
    let owner = hold::raw::Retain::try_retain(input, *head.budget(), out)?;
    let shared = unsafe { buffer::raw::Source::nonempty(owner.into_inner()) };
    slot.commit(segments::raw::Data::from(shared));
    Ok(())
}
