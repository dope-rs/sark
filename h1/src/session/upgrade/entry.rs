use crate::{
    pump,
    server::deadline,
    session::{self, serve},
    switch::{self, Engine},
    wire::parsing::Rejection,
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire,
    },
};
use o3::buffer::write::Sink;
use sark_core::{
    http::h1::switch::Kind,
    life::{self, sequence},
    manifold::duplex::{self, machine},
};

pub(in crate::session) fn connect<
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
    message: serve::Message<conn::Id<'d, ID>, ()>,
    position: session::Prefix<'_, '_, '_>,
    source: Source,
    native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: serve::Head<'env, 'd, ID, W, L, OP>,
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
    let raw = match outcome {
        Ok(session) => machine::Machine::new(D::construct(session)),
        Err(error) => {
            let input = match position {
                Ok(prefix) => prefix.into_parts().0,
                Err(rejected) => rejected.into_parts().0,
            };
            drop(source);
            return scope.turn.denied::<HEAD, _, _, _, _>(
                input,
                scope.life,
                message.exchange,
                (),
                Rejection::Failed(error),
                native,
            );
        }
    };
    drop(source);
    session::Step::Break(stage::<HEAD, false, D, ID, W, L>(
        scope, message, position, raw, native.0,
    ))
}

pub(in crate::session) fn stage<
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
>(
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: serve::Message<conn::Id<'d, ID>, ()>,
    position: session::Prefix<'_, '_, '_>,
    raw: <D::Switch as switch::Engine<'d>>::Raw,
    mut native: session::Native<'out, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Completion<'turn, 'd>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    let serve::RequestScope { turn, life } = scope;
    let exchange = message.exchange;
    let response = message.response;
    let prefix = match position {
        Ok(prefix) => prefix,
        Err(rejected) => {
            let (input, error) = rejected.into_parts();
            let cause = crate::wire::Failure::Input(error.into());
            turn.writer.output.reason = Some(session::reject::<_, _, HEAD>(
                life,
                exchange,
                Rejection::Failed(cause),
            ));
            drop(raw);
            turn.writer.rewind(native.get_mut());
            return turn.idle(None::<&D::Request>, input, native, life, None);
        }
    };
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
    let input: &mut crate::Cursor<'_, '_> = prefix.into();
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
            crate::clear(input);
            turn.writer.output.connection = turn.writer.connection;
            return Err(reason);
        }
    };
    turn.writer.capture = Default::default();
    if !UPGRADE {
        let body = response.version().connect();
        if Sink::write_slice(&mut native.get_mut().header(), body).is_err() {
            let native = write::Turn::stage(native, body);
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
