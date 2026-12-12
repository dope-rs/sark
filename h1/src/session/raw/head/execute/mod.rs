mod response;

use crate::{
    server::deadline,
    session::{self, output::Activity, upgrade},
    switch,
    wire::{
        self,
        output::{self, Encoder, Headers, copied, select_gzip},
    },
};
use core::{
    borrow::{Borrow, BorrowMut},
    ptr,
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        listener::conn::{self, write},
        wire::Spec,
    },
};
use o3::mem::slot;
use sark_core::{
    duplex::{self, machine},
    life::{self, response::Capture, sequence},
    manifold::{self, Invoke, task::response::StreamSlot},
    route::{self, Project},
};
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field::date::Value as _,
    owner::evidence::Cause,
    payload::{compress, response::dispatch},
    request,
};

pub trait Execute<
    'env,
    'd,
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
    /// # Safety
    /// Inactive parents; source is ReadHead-issued or disjoint stored head; input/Turn are issuing owners.
    /// Borrow disjoint output fields until value/source consumption ends, then whole owners.
    unsafe fn execute<
        'turn,
        'step,
        'a,
        'w,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<Self>,
    >(
        native: super::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        value: Value,
        advance: session::raw::Consumption<'_, '_>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: session::raw::Message<conn::Id<'d, ID>, ()>,
        inputs: session::raw::Resources<'env, '_, D::State, Zip, A, 0>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        O: request::Source,
        Source: session::raw::Origin<D::Schema, D::Storage, O>;
}

impl<
    'env,
    'd,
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
> Execute<'env, 'd, POLLED, 0, false, OP, ID, W, L, D, &'zip mut Zip, A> for V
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
    unsafe fn execute<
        'turn,
        'step,
        'a,
        'w,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        native: super::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        advance: session::raw::Consumption<'_, '_>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: session::raw::Message<conn::Id<'d, ID>, ()>,
        inputs: session::raw::Resources<'env, '_, D::State, &'zip mut Zip, A, 0>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        O: request::Source,
        Source: session::raw::Origin<D::Schema, D::Storage, O>,
    {
        let mut native = native;
        let cursor = advance.input;
        let turn_ptr = scope.turn;
        let life = &mut *scope.life;
        let exchange = message.exchange;
        let response = message.response;
        let session::raw::Resources {
            app,
            gzip,
            stream: target,
            quota: [],
        } = inputs;
        let kept;
        let native = 'inline: {
            // SAFETY: the issuing Turn has disjoint writer and remaining fields.
            let writer = unsafe { &mut *ptr::addr_of_mut!((*turn_ptr).writer) };
            let head = Borrow::<session::raw::HeadData<D::Schema, O>>::borrow(&*source);
            let body = BorrowMut::<V>::borrow_mut(&mut value);
            let outcome = 'reply: {
                let request = match <D::Schema as Project<'d, &mut V>>::try_view::<O>(head, body) {
                    Ok(request) => request,
                    Err(error) => {
                        drop(target);
                        let cause = <D::Schema as Project<'d, &mut V>>::reject(error);
                        break 'reply output::raw::Written::Rejected(wire::Failure::Route(cause));
                    }
                };
                let reply = <D::Route as Invoke<'d, D::State, &mut V>>::invoke::<O>(request, app);
                // SAFETY: the clock is disjoint from the writer and its output.
                let stamp = <D::Output as PolicyOf>::Stamp::load(unsafe { (*turn_ptr).clock });
                let date = stamp.value();
                let coding = response.coding();
                let gzip = select_gzip::<D::Output, POLLED, _>(coding, gzip);
                'borrowed: {
                    if !POLLED
                            && coding.allows_plain()
                            && gzip.is_none()
                            && let Some(head) = <<D::Route as Invoke<'d, D::State, &mut V>>::Response<
                                '_,
                            > as dispatch::Emit<'_, 'd, D::Route>>::DECLARED
                        {
                            let header = native.get_mut().header();
                            if let Some(len) =
                                response.declared::<D::Output, _>(head, date, header)
                            {
                                copied::<false>(&mut writer.capture, len, len, Cause::Inline);
                                drop(reply);
                                drop(target);
                                break 'borrowed;
                            }
                        }
                    break 'reply dispatch::Emit::<'_, 'd, D::Route>::consume(
                        reply,
                        Encoder::<_, _, _, _, _, POLLED> {
                            native: session::Admitted::<_, { session::MINIMUM }>(native.get_mut()),
                            date: Headers::<D::Output>::new(date, response),
                            gzip,
                            id: None,
                            capture: &mut writer.capture,
                            stream: target,
                        },
                    );
                }
                drop(value);
                kept = <Source as session::raw::Origin<D::Schema, D::Storage, O>>::release(source);
                break 'inline native;
            };
            if !HEAD
                && !POLLED
                && let output::raw::Written::Rejected(cause) = &outcome
            {
                exchange.retire(life, life::Outcome::Rejected);
                life.diagnostic(cause);
                writer.output.reason = Some(cause.body());
            }
            drop(value);
            kept = <Source as session::raw::Origin<D::Schema, D::Storage, O>>::release(source);
            if !POLLED && matches!(&outcome, output::raw::Written::Inline) {
                drop(outcome);
                break 'inline native;
            }
            // SAFETY: any staged body belongs to this output.
            let outcome = unsafe { outcome.retain() };
            match outcome {
                output::raw::Written::Inline => {
                    drop(kept);
                    // SAFETY: the completed reply no longer borrows the writer or input.
                    let (turn, input) = unsafe { (&mut *turn_ptr, &mut *cursor) };
                    unsafe {
                        response::poll::<HEAD, false, _, _, _, _, _>(
                            turn,
                            life,
                            exchange,
                            input,
                            advance.consumed,
                            response.connection(),
                        )
                    };
                    turn.writer.capture = Default::default();
                    return native.again();
                }
                output::raw::Written::Fixed(body) => {
                    return unsafe {
                        response::immediate::<HEAD, 1, ID, W, L, D, _>(
                            native,
                            [body],
                            kept,
                            scope,
                            message,
                            advance,
                        )
                    };
                }
                output::raw::Written::External(()) => {
                    let (native, done) = native.take();
                    return done.finish(unsafe {
                        // SAFETY: the lease was disarmed for this output's own staged body.
                        let native = write::raw::Staged::take_body(native);
                        response::external::<HEAD, ID, W, L, D, _>(
                            native, kept, scope, message, advance,
                        )
                    });
                }
                output::raw::Written::Stream((key, member)) => {
                    Activity::park(&mut writer.output.active, key);
                    drop(kept);
                    let (native, done) = native.take();
                    return done.finish(unsafe {
                        response::stream::<HEAD, ID, W, L, D, _>(
                            native, member, scope, message, advance,
                        )
                    });
                }
                output::raw::Written::Rejected(cause) => {
                    response::reject::<HEAD, POLLED, _, _>(
                        life,
                        exchange,
                        &mut writer.output.reason,
                        cause,
                        kept,
                    );
                    // SAFETY: the rejected reply has released the writer and input loans.
                    let (turn, input) = unsafe { (&mut *turn_ptr, &mut *cursor) };
                    turn.writer.rewind(native.get_mut());
                    return native.idle(turn, unsafe { &*scope.state }, input, life, None);
                }
            }
        };
        unsafe {
            response::immediate::<HEAD, 0, ID, W, L, D, _>(
                native,
                [],
                kept,
                scope,
                message,
                advance,
            )
        }
    }
}

impl<'env, 'd, const FAMILY: usize, const OP: usize, D, ID, W, L, V>
    Execute<'env, 'd, true, FAMILY, true, OP, ID, W, L, D, (), ()> for V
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
    unsafe fn execute<
        'turn,
        'step,
        'a,
        'w,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        native: super::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        advance: session::raw::Consumption<'_, '_>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: session::raw::Message<conn::Id<'d, ID>, ()>,
        inputs: session::raw::Resources<'env, '_, D::State, (), (), 0>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        O: request::Source,
        Source: session::raw::Origin<D::Schema, D::Storage, O>,
    {
        let result = upgrade::open::<D::Route, D::State, O, _>(
            Borrow::<session::raw::HeadData<D::Schema, O>>::borrow(&*source),
            BorrowMut::<V>::borrow_mut(&mut value),
            inputs.app,
        );
        drop(value);
        let source = <Source as session::raw::Origin<D::Schema, D::Storage, O>>::release(source);
        unsafe {
            upgrade::raw::connect::<HEAD, FAMILY, OP, ID, W, L, D, _>(
                result, scope, message, advance, source, native,
            )
        }
    }
}
