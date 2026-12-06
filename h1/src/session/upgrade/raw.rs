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
use o3::buffer::{self, View, hold, resident, segments, storage, write::Sink};
use sark_core::{
    duplex::{self, machine},
    life::{self, sequence},
};
use sark_http::{h1::switch::Kind, payload::fixed};
use std::{mem::MaybeUninit, ops::ControlFlow};

/// # Safety
/// All selected request-field loans have ended before state is observed.
pub(in crate::session) unsafe fn connect<
    'env,
    'out,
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
    position: session::raw::Consumption<'_, '_, impl Sized>,
    source: Source,
    mut native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Step<session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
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
                return ControlFlow::Break(unsafe {
                    scope.reject(input, exchange, (), Rejection::Failed(error), native)
                });
            }
            session::reject::<_, _, false>(
                life,
                exchange,
                Rejection::Failed(error),
                &mut turn.writer.output.reason,
            );
            turn.writer.rewind(&mut native);
            return ControlFlow::Break(turn.idle(unsafe { &*state }, input, native, life));
        }
    };
    ControlFlow::Break(unsafe {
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
    mut native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Completion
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
    turn.receive.ranges.clear();
    if let Err(error) = advanced {
        let error = crate::wire::Failure::Input(error);
        life.diagnostic(&error);
        turn.writer.output.reason = Some(error.body());
        drop(raw);
        turn.writer.rewind(&mut native);
        return turn.idle(unsafe { &*state }, input, native, life);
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
            turn.writer.rewind(&mut native);
            return turn.switched(input, native, Err(reason));
        }
    };
    turn.writer.capture = Default::default();
    if !UPGRADE {
        let body = fixed::Body::new(response.version().connect());
        if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
            let native = write::raw::Output::stage(native, body);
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
    turn.switched(input, native, Ok(staged))
}

pub(in crate::session) fn retain<'w, 'd: 'w, D, W>(
    slot: machine::Input<'_, 'd, D>,
    head: &scoped::Head<'_, 'w, 'd, W>,
    suffix: Option<View<'_, receive::Chunk<'w, 'd, W, mode::Disabled>>>,
) -> Result<(), hold::Error>
where
    W: wire::Spec + 'w,
    D: duplex::Session<'d>,
{
    let mut place = MaybeUninit::<storage::Shared<resident::State<'d>>>::uninit();
    let input = match suffix {
        None => View::new(head.input()),
        Some(view) if view.is_empty() => {
            hold::raw::Retain::try_copy(view, head.budget(), &mut place)?;
            // SAFETY: try_copy initialized the empty owner; the machine keeps its vacant slot.
            unsafe { place.assume_init_drop() };
            return Ok(());
        }
        Some(view) => view,
    };
    hold::raw::Retain::try_retain(input, head.budget(), &mut place)?;
    // SAFETY: Head admits nonempty input; the suffix arm excludes empty views. Retain preserves that exact extent.
    let shared = unsafe { buffer::raw::Source::nonempty(place.assume_init()) };
    slot.commit(segments::raw::Data::from(shared));
    Ok(())
}
