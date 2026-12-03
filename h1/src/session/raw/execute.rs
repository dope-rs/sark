use core::{
    borrow::{Borrow, BorrowMut},
    num::NonZero,
    ops::ControlFlow,
    ptr,
};

use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::mem::slot;
use sark_core::{
    duplex::{self, machine},
    life::{
        self, exchange,
        response::{Capture, Record},
        sequence,
    },
    manifold::{self, Content, task::response::StreamSlot},
    route,
};
use sark_http::{
    owner::evidence,
    payload::{compress, response::dispatch},
    request,
};

use crate::{
    Cursor,
    route::PolicyOf,
    server::deadline,
    session::{self, Empty, MINIMUM},
    switch,
    wire::{
        self,
        head::Connection,
        output::{self, Headers, Written},
        response,
    },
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
        'cursor,
        'fresh,
        'turn,
        'out,
        'a,
        'w,
        'stamp,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
        source: slot::Occupied<'_, Source>,
        value: Value,
        input: *mut Cursor<'cursor, 'fresh>,
        wire: Self::Wire,
        state: *mut Self::Request,
        turn: *mut super::Turn<'turn, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: response::Context,
        app: &'env Self::State,
        date: Self::Date<'stamp>,
        gzip: Zip,
        quota: [&mut u32; QUOTA],
        target: A,
        consumed: usize,
        discard: usize,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        O: request::Source,
        Source: super::Origin<Self::Schema, Self::Storage, O>;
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
    D::Activity: session::raw::Activity<Key>,
    D::Route: manifold::Route<D::State, Request = D::Schema> + PolicyOf,
    D::Schema: route::Schema<Head = D::Storage>,
    Zip: compress::Compression,
    A: StreamSlot<
            <D::Route as manifold::Route<D::State>>::Stream<'d>,
            Owner = Option<(Key, Member)>,
        >,
    L::Response: Capture<dispatch::Sync>,
    for<'value> D::Route: manifold::Invoke<'d, D::State, &'value mut V>,
{
    unsafe fn execute<
        'cursor,
        'fresh,
        'turn,
        'out,
        'a,
        'w,
        'stamp,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        input: *mut crate::Cursor<'cursor, 'fresh>,
        wire: D::Wire,
        state: *mut D::Request,
        turn: *mut super::Turn<'turn, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: response::Context,
        app: &'env D::State,
        date: D::Date<'stamp>,
        gzip: &'zip mut Zip,
        quota: [&mut u32; Q],
        target: A,
        mut consumed: usize,
        discard: usize,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    >
    where
        'd: 'a + 'w,
        O: request::Source,
        Source: super::Origin<D::Schema, D::Storage, O>,
    {
        let result = {
            // SAFETY: the issuing Turn has disjoint writer and remaining fields.
            let writer = unsafe { &mut *ptr::addr_of_mut!((*turn).writer) };
            let left = unsafe { &mut *ptr::addr_of_mut!((*turn).remaining) };
            let source = Borrow::<super::HeadData<D::Schema, O>>::borrow(&*source);
            let value = BorrowMut::<V>::borrow_mut(&mut value);
            let input = unsafe { &*wire };
            let consumed = &mut consumed;
            let outcome = 'reply: {
                let request = match <D::Schema as route::Project<'d, &'_ mut V>>::try_view::<O>(
                    source, value,
                ) {
                    Ok(request) => request,
                    Err(error) => {
                        drop(target);
                        break 'reply Written::Rejected(
                            native,
                            wire::Failure::Route(
                                <D::Schema as route::Project<'d, &'_ mut V>>::reject(error),
                            ),
                        );
                    }
                };
                let reply = <D::Route as manifold::Invoke<'d, D::State, &'_ mut V>>::invoke::<O>(
                    request, app,
                );
                let headers = Headers {
                    value: date,
                    server: <D::Route as PolicyOf>::POLICY.server,
                    response,
                };
                let mode = if POLLED {
                    output::Mode::new::<false>(
                        <D::Route as PolicyOf>::POLICY.mode,
                        response.coding(),
                        gzip,
                    )
                } else {
                    output::Mode::new::<true>(
                        <D::Route as PolicyOf>::POLICY.mode,
                        response.coding(),
                        gzip,
                    )
                };
                if !POLLED
                    && let Some(head) = <<D::Route as manifold::Invoke<
                        'd,
                        D::State,
                        &'_ mut V,
                    >>::Response<'_> as dispatch::Response<'_, 'd, D::Route>>::DECLARED
                {
                    use sark_http::payload::response;
                    let (status, prefix, body) = head.parts();
                    if response.coding().identity()
                        && matches!(mode, output::Mode::Plain)
                        && response::Content::new(response.method(), status.as_u16()) == response::Content::Allowed
                        && headers.write(prefix, body, native.get_mut().header()).is_ok()
                    {
                        if let Some(record) = <L::Response as Capture<dispatch::Sync>>::record(&mut writer.capture) {
                            *record = Record::Copied(evidence::Copy {
                                read: body.len(),
                                written: body.len(),
                                cause: evidence::Cause::Inline,
                            });
                        }
                        drop(reply);
                        drop(target);
                        if FRESH
                            && REPEAT
                            && <D::Route as manifold::Route<D::State>>::DECLARATION.is_some()
                            && <L as deadline::Mode<'d, ID>>::REPEAT.is_some()
                            && matches!(response.connection(), Connection::KeepAlive)
                        {
                            let mut out = native.get_mut().header();
                            // SAFETY: this is the admitted nonempty request for the completed response.
                            let (prefix, mut incoming) = unsafe { input.split_at_unchecked(*consumed) };
                            // SAFETY: the successful response includes its nonempty HTTP version.
                            let width = unsafe { NonZero::new_unchecked(out.len() - writer.checkpoint) };
                            let mut room = out.remaining();
                            let mut repeated = 0u32;
                            while repeated < *left && room >= MINIMUM && room >= width.get() {
                                let Some(next) = incoming.strip_prefix(prefix) else {
                                    break;
                                };
                                repeated += 1;
                                room -= width.get();
                                incoming = next;
                            }
                            if let Some(count) = NonZero::new(repeated) {
                                let total = width.get() * count.get() as usize;
                                // SAFETY: the first wire is initialized and the scan admitted total.
                                unsafe { out.repeat(width, total) };
                                *left -= count.get();
                                *consumed += *consumed * count.get() as usize;
                            }
                        }
                        break 'reply Written::Inline(native);
                    }
                }
                <<D::Route as manifold::Invoke<'d, D::State, &'_ mut V>>::Response<'_> as dispatch::Response<'_, 'd, D::Route>>::consume(
                reply, output::Encoder::<_, _, _, _, POLLED> {
                    native, date: headers, mode, id: None, capture: &mut writer.capture, stream: target,
                },
            )
            };
            if !HEAD
                && !POLLED
                && let Written::Rejected(_, cause) = &outcome
            {
                exchange.retire(life, life::Outcome::Rejected);
                life.diagnostic(cause);
                writer.output.reason = Some(cause.body());
            }
            outcome
        };
        drop(value);
        let source = <Source as super::Origin<D::Schema, D::Storage, O>>::release(source);
        unsafe {
            super::publish_response::<HEAD, POLLED, Q, ID, W, L, D, Key, Member, _>(
                result,
                quota,
                state,
                &mut *turn,
                &mut *input,
                life,
                id,
                exchange,
                response,
                consumed,
                discard,
                source,
            )
        }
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
    for<'value> D::Schema: route::Project<'d, &'value mut V>,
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
        'cursor,
        'fresh,
        'turn,
        'out,
        'a,
        'w,
        'stamp,
        const HEAD: bool,
        const FRESH: bool,
        O,
        Source,
        Value: BorrowMut<V>,
    >(
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        source: slot::Occupied<'_, Source>,
        mut value: Value,
        input: *mut crate::Cursor<'cursor, 'fresh>,
        _: D::Wire,
        state: *mut D::Request,
        turn: *mut super::Turn<'turn, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: response::Context,
        app: &'env D::State,
        _: D::Date<'stamp>,
        _: (),
        _: [&mut u32; 0],
        _: (),
        consumed: usize,
        _: usize,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    >
    where
        'd: 'a + 'w,
        O: request::Source,
        Source: super::Origin<D::Schema, D::Storage, O>,
    {
        let result = super::open_duplex_value::<D::Route, D::State, O, _>(
            Borrow::<super::HeadData<D::Schema, O>>::borrow(&*source),
            BorrowMut::<V>::borrow_mut(&mut value),
            app,
        );
        drop(value);
        let source = <Source as super::Origin<D::Schema, D::Storage, O>>::release(source);
        unsafe {
            super::publish_connect::<HEAD, FAMILY, OP, ID, W, L, D, _>(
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
