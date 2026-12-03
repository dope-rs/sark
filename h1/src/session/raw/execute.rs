use core::{
    borrow::{Borrow, BorrowMut},
    ops::ControlFlow,
    ptr,
};

use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire},
};
use o3::mem::slot;
use sark_core::{
    duplex::{self, machine},
    life::{exchange, response::Capture, sequence},
    manifold::{self, Content},
    route,
};
use sark_http::payload::compress;

use crate::{
    Cursor,
    route::PolicyOf,
    server::deadline,
    session::{self, Empty},
    switch,
    wire::{output::Destination, response},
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
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    /// # Safety
    /// Original locals have inactive parent destructors; input and Turn are their issuing owners.
    /// Borrow only disjoint output fields until value/source consumption ends, then whole-owner loans.
    unsafe fn execute<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'view,
        'turn,
        'out,
        'a,
        'w,
        'stamp,
        const FRESH: bool,
        O,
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
        source: slot::Occupied<'_, O::Complete<'view>>,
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
        O: super::Origin<'input, 'cursor, 'fresh, FRESH, Self::Schema, Self::Storage, Self::Line>;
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
> Execute<'env, 'd, POLLED, REPEAT, Q, 0, false, OP, ID, W, L, V, &'zip mut Zip, A> for D
where
    ID: Identity,
    W: wire::Spec + 'd,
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
    D::Activity: session::raw::Activity<A::Key>,
    D::Route: manifold::Route<D::State, Request = D::Schema> + PolicyOf,
    D::Schema: route::Schema<Head = D::Storage>,
    Zip: compress::Compression,
    A: Destination<<D::Route as manifold::Route<D::State>>::Stream<'d>>,
    L::Response: Capture<A::Capture>,
    for<'value> D::Route: manifold::Invoke<'d, D::State, &'value mut V>,
{
    unsafe fn execute<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'view,
        'turn,
        'out,
        'a,
        'w,
        'stamp,
        const FRESH: bool,
        O,
        Value: BorrowMut<V>,
    >(
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        source: slot::Occupied<'_, O::Complete<'view>>,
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
        O: super::Origin<'input, 'cursor, 'fresh, FRESH, D::Schema, D::Storage, D::Line>,
    {
        let result = unsafe {
            (&mut *ptr::addr_of_mut!((*turn).writer))
                .write::<true, FRESH, POLLED, REPEAT, OP, ID, W, L, D, _, Zip, A, _>(
                    Borrow::<super::HeadData<D::Schema, O::Backing<'view>>>::borrow(&*source),
                    BorrowMut::<V>::borrow_mut(&mut value),
                    app,
                    date,
                    response,
                    gzip,
                    &*wire,
                    &mut consumed,
                    &mut *ptr::addr_of_mut!((*turn).remaining),
                    life,
                    exchange,
                    target,
                    native,
                )
        };
        drop(value);
        let source = O::release(source.into_inner());
        unsafe {
            super::publish_response::<true, POLLED, Q, ID, W, L, D, A::Key, A::Member, _>(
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
    W: wire::Spec + 'd,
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
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'view,
        'turn,
        'out,
        'a,
        'w,
        'stamp,
        const FRESH: bool,
        O,
        Value: BorrowMut<V>,
    >(
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        source: slot::Occupied<'_, O::Complete<'view>>,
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
        O: super::Origin<'input, 'cursor, 'fresh, FRESH, D::Schema, D::Storage, D::Line>,
    {
        let result = super::open_duplex_value::<D::Route, D::State, O::Backing<'view>, _>(
            Borrow::<super::HeadData<D::Schema, O::Backing<'view>>>::borrow(&*source),
            BorrowMut::<V>::borrow_mut(&mut value),
            app,
        );
        drop(value);
        let source = O::release(source.into_inner());
        unsafe {
            super::publish_connect::<true, FAMILY, OP, ID, W, L, D, _>(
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
