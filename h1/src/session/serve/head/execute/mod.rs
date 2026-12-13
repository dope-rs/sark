mod response;

use crate::{
    server::deadline,
    session::{self, Ready, output::Activity, serve, upgrade::entry},
    switch,
    wire::{
        self,
        output::{Encoder, Headers, Written, copied, select_gzip},
    },
};
use core::borrow::{Borrow, BorrowMut};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire::Spec,
    },
};
use o3::mem::slot;
use sark_core::{
    http::{
        field::date::Value as _,
        owner::evidence::Cause,
        payload::{
            compress,
            response::dispatch::{self, route::PolicyOf},
        },
    },
    life::{self, response::Capture, sequence},
    manifold::{
        self, Invoke,
        duplex::{self, machine},
        task::StreamSlot,
    },
    request,
    route::{self, Project},
};

pub trait Execute<
    'env,
    'd,
    'step,
    'turn,
    Native,
    const POLLED: bool,
    const FAMILY: usize,
    const CONNECT: bool,
    const OP: usize,
    ID,
    W,
    L,
    D,
    Zip,
    A,
>: Sized where
    D: super::Head<'env, 'd, ID, W, L, OP>,
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    type Reply;

    fn execute<const HEAD: bool, O, Source, Value: BorrowMut<Self>>(
        native: Native,
        source: slot::Occupied<'_, Source>,
        value: Value,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        life: &mut L,
        message: serve::Message<conn::Id<'d, ID>, ()>,
        inputs: serve::Resources<'env, '_, D::State, Zip, A, 0>,
    ) -> (Self::Reply, Source::Kept)
    where
        O: request::Source,
        Source: serve::Origin<D::Schema, D::Storage, O>;

    fn finish<const HEAD: bool, Kept>(
        reply: (Self::Reply, Kept),
        position: session::Prefix<'_, '_, '_>,
        discard: usize,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: serve::Message<conn::Id<'d, ID>, ()>,
    ) -> session::Step<'step, 'turn, 'd>;
}

impl<
    'env,
    'd,
    'step,
    'turn,
    'a,
    'w,
    'zip,
    const POLLED: bool,
    const OP: usize,
    D,
    ID,
    W,
    L,
    V,
    Zip,
    A,
    Key,
    Member,
>
    Execute<
        'env,
        'd,
        'step,
        'turn,
        Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        POLLED,
        0,
        false,
        OP,
        ID,
        W,
        L,
        D,
        &'zip mut Zip,
        A,
    > for V
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: super::Head<'env, 'd, ID, W, L, OP>,
    D::Activity: Activity<Key>,
    D::Route: manifold::Route<D::State, Request = D::Schema>,
    D::Schema: route::Schema<Head = D::Storage>,
    Zip: compress::Compression,
    A: StreamSlot<
            crate::Counted<
                <D::Route as manifold::Route<D::State>>::Stream<'d>,
                <D::Route as manifold::Route<D::State>>::Kind,
            >,
            Owner = Option<(Key, Member)>,
        >,
    L::Response: Capture<dispatch::Sync>,
    for<'value> D::Route: Invoke<'d, D::State, &'value mut V>,
{
    type Reply = Written<'d, (Key, Member), Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>;

    fn execute<const HEAD: bool, O, Source, Value: BorrowMut<V>>(
        native: Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        life: &mut L,
        message: serve::Message<conn::Id<'d, ID>, ()>,
        inputs: serve::Resources<'env, '_, D::State, &'zip mut Zip, A, 0>,
    ) -> (Self::Reply, Source::Kept)
    where
        O: request::Source,
        Source: serve::Origin<D::Schema, D::Storage, O>,
    {
        let mut native = native;
        let exchange = message.exchange;
        let response = message.response;
        let serve::Resources {
            app,
            gzip,
            stream: target,
            quota: [],
        } = inputs;
        let writer = &mut turn.writer;
        let outcome =
            'reply: {
                let head = Borrow::<serve::HeadData<D::Schema, O>>::borrow(&*source);
                let body = BorrowMut::<V>::borrow_mut(&mut value);
                let reply = match <D::Route as Invoke<'d, D::State, &mut V>>::try_invoke::<O>(
                    head, body, app,
                ) {
                    Ok(reply) => reply,
                    Err(error) => {
                        drop(target);
                        let cause = <D::Schema as Project<'d, &mut V>>::reject(error);
                        break 'reply Written::Rejected(native, wire::Failure::Route(cause));
                    }
                };
                let stamp = <D::Output as PolicyOf>::Stamp::load(turn.clock);
                let date = stamp.value();
                let coding = response.coding();
                let gzip = select_gzip::<D::Output, POLLED, _>(coding, gzip);
                if !POLLED
                && coding.allows_plain()
                && gzip.is_none()
                && let Some(head) = <<D::Route as Invoke<'d, D::State, &mut V>>::Response<
                    '_,
                > as dispatch::Emit<'_, 'd, D::Route>>::DECLARED
                && let Some(len) =
                    response.declared::<D::Output, _>(head, date, native.get_mut().header())
            {
                copied::<false>(&mut writer.capture, len, len, Cause::Inline);
                drop(reply);
                drop(target);
                break 'reply Written::Inline(native);
            }
                dispatch::Emit::<'_, 'd, D::Route>::consume(
                    reply,
                    Encoder::<_, _, _, _, _, POLLED> {
                        native: session::Admitted::<_, { session::MINIMUM }>(native),
                        date: Headers::<D::Output>::new(date, response),
                        gzip,
                        id: None,
                        capture: &mut writer.capture,
                        stream: target,
                    },
                )
            };
        if !HEAD
            && !POLLED
            && let Written::Rejected(_, cause) = &outcome
        {
            exchange.retire(life, life::Outcome::Rejected);
            life.diagnostic(cause);
            writer.output.reason = Some(cause.reason());
        }
        drop(value);
        let kept = <Source as serve::Origin<D::Schema, D::Storage, O>>::release(source);
        (outcome, kept)
    }

    fn finish<const HEAD: bool, Kept>(
        (outcome, kept): (Self::Reply, Kept),
        position: session::Prefix<'_, '_, '_>,
        discard: usize,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: serve::Message<conn::Id<'d, ID>, ()>,
    ) -> session::Step<'step, 'turn, 'd> {
        let turn = &mut *scope.turn;
        let life = &mut *scope.life;
        let exchange = message.exchange;
        let writer = &mut turn.writer;
        let ((mut native, done), input, cause) = 'failed: {
            let (slot, rejected) = match (outcome, position) {
                (Written::Inline(native), Ok(input)) => {
                    let advance = serve::Consumption { input, discard };
                    if POLLED {
                        drop(kept);
                        response::poll::<HEAD, false, _, _, _, _, _>(
                            turn,
                            life,
                            exchange,
                            advance,
                            message.response.connection(),
                        );
                        turn.writer.capture = Default::default();
                        return native.again();
                    }
                    return response::immediate::<HEAD, 0, ID, W, L, D, _>(
                        native,
                        [],
                        kept,
                        scope,
                        message,
                        advance,
                    );
                }
                (Written::Fixed(native, body), Ok(input)) => {
                    return response::immediate::<HEAD, 1, ID, W, L, D, _>(
                        native,
                        [body],
                        kept,
                        scope,
                        message,
                        serve::Consumption { input, discard },
                    );
                }
                (Written::External((native, done)), Ok(input)) => {
                    return done.finish(response::external::<HEAD, ID, W, L, D, _>(
                        native,
                        kept,
                        scope,
                        message,
                        serve::Consumption { input, discard },
                    ));
                }
                (Written::Stream(native, (key, member)), position) => {
                    Activity::park(&mut writer.output.active, key);
                    match position {
                        Ok(input) => {
                            drop(kept);
                            let (native, done) = native.take();
                            return done.finish(response::stream::<HEAD, ID, W, L, D, _>(
                                native,
                                member,
                                scope,
                                message,
                                serve::Consumption { input, discard },
                            ));
                        }
                        Err(rejected) => {
                            drop(member);
                            (native.take(), rejected)
                        }
                    }
                }
                (Written::Rejected(native, cause), position) => {
                    let input = match position {
                        Ok(input) => input.into_parts().0,
                        Err(rejected) => rejected.into_parts().0,
                    };
                    break 'failed (native.take(), input, cause);
                }
                (Written::Inline(native) | Written::Fixed(native, _), Err(rejected)) => {
                    (native.take(), rejected)
                }
                (Written::External((staged, done)), Err(rejected)) => {
                    ((write::Staged::clear(staged), done), rejected)
                }
            };
            let (input, error) = rejected.into_parts();
            (slot, input, wire::Failure::Input(error.into()))
        };
        response::reject::<HEAD, POLLED, _, _>(
            life,
            exchange,
            &mut writer.output.reason,
            cause,
            kept,
        );
        writer.rewind(native.get_mut());
        done.finish(turn.idle(None::<&D::Request>, input, native, life, None))
    }
}

impl<'env, 'd, 'step, 'turn, 'a, 'w, const FAMILY: usize, const OP: usize, D, ID, W, L, V>
    Execute<
        'env,
        'd,
        'step,
        'turn,
        Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        true,
        FAMILY,
        true,
        OP,
        ID,
        W,
        L,
        D,
        (),
        (),
    > for V
where
    'd: 'env,
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: super::Head<'env, 'd, ID, W, L, OP>
        + duplex::Construct<<D::Route as duplex::Route<'env, D::State>>::Session, FAMILY>,
    D::Route: duplex::Route<'env, D::State, Request = D::Schema>,
    <D::Route as duplex::Route<'env, D::State>>::Session: duplex::Session<'d>,
    D::Schema: route::Schema<Head = D::Storage>,
    for<'value> D::Schema: Project<'d, &'value mut V>,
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
    type Reply = (
        Result<<D::Route as duplex::Route<'env, D::State>>::Session, wire::Failure>,
        Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    );

    fn execute<const HEAD: bool, O, Source, Value: BorrowMut<V>>(
        native: Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        _: &mut session::Turn<'_, 'd, D, ID, W, L>,
        _: &mut L,
        _: serve::Message<conn::Id<'d, ID>, ()>,
        inputs: serve::Resources<'env, '_, D::State, (), (), 0>,
    ) -> (Self::Reply, Source::Kept)
    where
        O: request::Source,
        Source: serve::Origin<D::Schema, D::Storage, O>,
    {
        let result = <D::Route as duplex::Route<'env, D::State>>::try_open::<O, _, ()>(
            Borrow::<serve::HeadData<D::Schema, O>>::borrow(&*source),
            BorrowMut::<V>::borrow_mut(&mut value),
            inputs.app,
        )
        .map_err(wire::Failure::Route);
        drop(value);
        let source = <Source as serve::Origin<D::Schema, D::Storage, O>>::release(source);
        ((result, native), source)
    }

    fn finish<const HEAD: bool, Kept>(
        ((result, native), source): (Self::Reply, Kept),
        position: session::Prefix<'_, '_, '_>,
        _: usize,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: serve::Message<conn::Id<'d, ID>, ()>,
    ) -> session::Step<'step, 'turn, 'd> {
        entry::connect::<HEAD, FAMILY, OP, ID, W, L, D, _>(
            result, scope, message, position, source, native,
        )
    }
}
