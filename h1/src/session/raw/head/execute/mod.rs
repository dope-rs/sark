mod declared;
mod response;

use crate::{
    Cursor,
    route::PolicyOf,
    server::deadline,
    session::{self, output, upgrade},
    switch,
    wire::{
        self,
        head::Connection,
        output::{Encoder, Headers, Mode, Written, copied},
        response::Context,
    },
};
use core::{
    borrow::{Borrow, BorrowMut},
    ops::ControlFlow,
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
    life::{self, exchange, response::Capture, sequence},
    manifold::{self, Invoke, task::response::StreamSlot},
    route::{self, Project},
};
use sark_http::{
    owner::evidence::Cause,
    payload::{compress, response::dispatch},
    request,
};

pub trait Execute<
    'env,
    'd,
    const POLLED: bool,
    const REPEAT: bool,
    const QUOTA: usize,
    const FAMILY: usize,
    const CONNECT: bool,
    const OP: usize,
    ID,
    W,
    L,
    V,
    Zip,
    A,
>: super::Head<'env, 'd, ID, W, L, OP> where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    /// # Safety
    /// Inactive parents; source is ReadHead-issued or disjoint stored head; input/Turn are issuing owners.
    /// Borrow disjoint output fields until value/source consumption ends, then whole owners.
    unsafe fn execute<
        'out,
        'a,
        'w,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        native: super::Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        value: Value,
        input: *mut Cursor<'_, '_>,
        wire: Self::Wire,
        state: *mut Self::Request,
        turn: *mut super::Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: Context,
        app: &'env Self::State,
        date: Self::Date<'_>,
        gzip: Zip,
        quota: [&mut u32; QUOTA],
        target: A,
        consumed: usize,
        discard: usize,
    ) -> ControlFlow<session::Completion, super::Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        O: request::Source,
        Source: session::raw::Origin<Self::Schema, Self::Storage, O>;
}

impl<
    'env,
    'd,
    'zip,
    const POLLED: bool,
    const REPEAT: bool,
    const Q: usize,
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
> Execute<'env, 'd, POLLED, REPEAT, Q, 0, false, OP, ID, W, L, V, &'zip mut Zip, A> for D
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: for<'stamp> super::Head<
            'env,
            'd,
            ID,
            W,
            L,
            OP,
            Wire = *const [u8],
            Date<'stamp> = Option<&'stamp [u8; 29]>,
        >,
    D::Activity: output::Activity<Key>,
    D::Route: manifold::Route<D::State, Request = D::Schema> + PolicyOf,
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
        'out,
        'a,
        'w,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        mut native: super::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        cursor: *mut crate::Cursor<'_, '_>,
        wire: D::Wire,
        state: *mut D::Request,
        turn_ptr: *mut super::Turn<'_, 'd, D, ID, W, L>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: Context,
        app: &'env D::State,
        date: D::Date<'_>,
        gzip: &'zip mut Zip,
        quota: [&mut u32; Q],
        target: A,
        mut consumed: usize,
        discard: usize,
    ) -> ControlFlow<session::Completion, super::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        'd: 'a + 'w,
        O: request::Source,
        Source: session::raw::Origin<D::Schema, D::Storage, O>,
    {
        let (turn, input);
        let mut native = 'failed: {
            let kept;
            let native = 'inline: {
                // SAFETY: the issuing Turn has disjoint writer and remaining fields.
                let writer = unsafe { &mut *ptr::addr_of_mut!((*turn_ptr).writer) };
                let head = Borrow::<session::raw::HeadData<D::Schema, O>>::borrow(&*source);
                let body = BorrowMut::<V>::borrow_mut(&mut value);
                let outcome = 'reply: {
                    let request =
                        match <D::Schema as Project<'d, &mut V>>::try_view::<O>(head, body) {
                            Ok(request) => request,
                            Err(error) => {
                                drop(target);
                                let cause = <D::Schema as Project<'d, &mut V>>::reject(error);
                                break 'reply Written::Rejected(
                                    native,
                                    wire::Failure::Route(cause),
                                );
                            }
                        };
                    let reply =
                        <D::Route as Invoke<'d, D::State, &mut V>>::invoke::<O>(request, app);
                    let policy = <D::Route as PolicyOf>::POLICY;
                    let coding = response.coding();
                    let headers = Headers {
                        value: date,
                        policy,
                        response,
                    };
                    let mode = if POLLED {
                        Mode::new::<false>(policy.mode, coding, gzip)
                    } else {
                        Mode::new::<true>(policy.mode, coding, gzip)
                    };
                    let mut reply = reply;
                    'borrowed: {
                        if !POLLED && coding.allows_plain() && matches!(mode, Mode::Plain) {
                            if let Some(head) = <<D::Route as Invoke<'d, D::State, &mut V>>::Response<
                                '_,
                            > as dispatch::Emit<'_, 'd, D::Route>>::DECLARED
                                && let Some(len) =
                                    declared::write(head, headers, native.get_mut().header())
                            {
                                copied::<false>(&mut writer.capture, len, len, Cause::Inline);
                                drop(reply);
                                drop(target);
                                if FRESH
                                    && REPEAT
                                    && <D::Route as manifold::Route<D::State>>::DECLARATION
                                        .is_some()
                                    && <L as deadline::Mode<'d, ID>>::REPEAT.is_some()
                                    && matches!(response.connection(), Connection::KeepAlive)
                                {
                                    // SAFETY: the input prefix and first response have both been admitted.
                                    unsafe {
                                        declared::repeat(
                                            native.get_mut().header(),
                                            writer.checkpoint,
                                            &*wire,
                                            &mut consumed,
                                            &mut (*turn_ptr).remaining,
                                        )
                                    };
                                }
                                break 'borrowed;
                            }
                            reply = match dispatch::Emit::<'_, 'd, D::Route>::into_exact(reply)
                            {
                                Ok(reply) => {
                                    let result = headers.exact(
                                        native.get_mut().header(),
                                        reply,
                                        &mut writer.capture,
                                    );
                                    let outcome = match result {
                                        Ok(None) => {
                                            drop(target);
                                            break 'borrowed;
                                        }
                                        Ok(Some(body)) => Written::External(
                                            write::raw::Output::stage(native, body),
                                        ),
                                        Err(error) => Written::Rejected(native, error.into()),
                                    };
                                    drop(target);
                                    break 'reply outcome;
                                }
                                Err(reply) => reply,
                            };
                        }
                        break 'reply dispatch::Emit::<'_, 'd, D::Route>::consume(
                            reply,
                            Encoder::<_, _, _, _, POLLED> {
                                native,
                                date: headers,
                                mode,
                                id: None,
                                capture: &mut writer.capture,
                                stream: target,
                            },
                        );
                    }
                    drop(value);
                    kept =
                        <Source as session::raw::Origin<D::Schema, D::Storage, O>>::release(source);
                    // SAFETY: writing the borrowed reply ended its input and writer borrows.
                    (turn, input) = unsafe { (&mut *turn_ptr, &mut *cursor) };
                    break 'inline native;
                };
                if !HEAD
                    && !POLLED
                    && let Written::Rejected(_, cause) = &outcome
                {
                    exchange.retire(life, life::Outcome::Rejected);
                    life.diagnostic(cause);
                    writer.output.reason = Some(cause.body());
                }
                drop(value);
                kept = <Source as session::raw::Origin<D::Schema, D::Storage, O>>::release(source);
                // SAFETY: consumption ended the reply's input and writer borrows.
                (turn, input) = unsafe { (&mut *turn_ptr, &mut *cursor) };
                match outcome {
                    Written::Inline(native) if !POLLED => break 'inline native,
                    Written::Inline(native) => {
                        drop(kept);
                        if response::poll::<HEAD, false, _, _, _, _, _>(
                            turn,
                            life,
                            exchange,
                            input,
                            consumed,
                            response.connection(),
                        )
                        .is_break()
                        {
                            break 'failed native;
                        }
                        turn.writer.capture = Default::default();
                        return ControlFlow::Continue(native);
                    }
                    Written::Fixed(native, body) => {
                        return unsafe {
                            response::immediate::<HEAD, 1, ID, W, L, D, _>(
                                native,
                                [body],
                                kept,
                                state,
                                turn,
                                input,
                                life,
                                id,
                                exchange,
                                response.connection(),
                                consumed,
                                discard,
                            )
                        };
                    }
                    Written::External(native) => {
                        return ControlFlow::Break(unsafe {
                            response::external::<HEAD, ID, W, L, D, _>(
                                native,
                                kept,
                                state,
                                turn,
                                input,
                                life,
                                id,
                                exchange,
                                response.connection(),
                                consumed,
                                discard,
                            )
                        });
                    }
                    Written::Stream(native, (key, member)) => {
                        for credit in quota {
                            *credit -= 1;
                        }
                        output::Activity::park(&mut turn.writer.output.active, key);
                        drop(kept);
                        return ControlFlow::Break(unsafe {
                            response::stream::<HEAD, ID, W, L, D, _>(
                                native,
                                member,
                                state,
                                turn,
                                input,
                                life,
                                id,
                                exchange,
                                response.connection(),
                                consumed,
                            )
                        });
                    }
                    Written::Rejected(native, cause) => {
                        response::reject::<HEAD, POLLED, _, _>(
                            life,
                            exchange,
                            &mut turn.writer.output.reason,
                            cause,
                            kept,
                        );
                        break 'failed native;
                    }
                }
            };
            return unsafe {
                response::immediate::<HEAD, 0, ID, W, L, D, _>(
                    native,
                    [],
                    kept,
                    state,
                    turn,
                    input,
                    life,
                    id,
                    exchange,
                    response.connection(),
                    consumed,
                    discard,
                )
            };
        };
        turn.writer.rewind(&mut native);
        ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) })
    }
}

impl<'env, 'd, const FAMILY: usize, const OP: usize, D, ID, W, L, V>
    Execute<'env, 'd, true, false, 0, FAMILY, true, OP, ID, W, L, V, (), ()> for D
where
    'd: 'env,
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: for<'stamp> super::Head<'env, 'd, ID, W, L, OP, Wire = (), Date<'stamp> = ()>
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
        'out,
        'a,
        'w,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        native: super::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        input: *mut crate::Cursor<'_, '_>,
        _: D::Wire,
        state: *mut D::Request,
        turn: *mut super::Turn<'_, 'd, D, ID, W, L>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: Context,
        app: &'env D::State,
        _: D::Date<'_>,
        _: (),
        _: [&mut u32; 0],
        _: (),
        consumed: usize,
        _: usize,
    ) -> ControlFlow<session::Completion, super::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        'd: 'a + 'w,
        O: request::Source,
        Source: session::raw::Origin<D::Schema, D::Storage, O>,
    {
        let result = upgrade::open::<D::Route, D::State, O, _>(
            Borrow::<session::raw::HeadData<D::Schema, O>>::borrow(&*source),
            BorrowMut::<V>::borrow_mut(&mut value),
            app,
        );
        drop(value);
        let source = <Source as session::raw::Origin<D::Schema, D::Storage, O>>::release(source);
        unsafe {
            upgrade::connect::<HEAD, FAMILY, OP, ID, W, L, D, _>(
                result,
                state,
                &mut *turn,
                &mut *input,
                life,
                id,
                exchange,
                response,
                consumed,
                source,
                native,
            )
        }
    }
}
