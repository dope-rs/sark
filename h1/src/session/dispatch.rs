use crate::{
    session::{self, Empty, output},
    switch,
    wire::recv,
};
use core::{ops::ControlFlow, pin::Pin};
use dope::{
    core::driver::route::Identity,
    manifold::network::{conn::egress::exec, listener::conn, wire::Spec},
    net::link::egress::data,
};
use o3::depot::arena::slab;
use sark_core::{
    life::{exchange, sequence},
    manifold::Content,
};
use sark_http::h1::head::line;

pub type Turn<'turn, 'd, D, ID, W, L> = session::raw::Turn<
    'turn,
    'd,
    <D as session::Dispatch<'d, ID, W, L>>::Activity,
    <L as sequence::Mode<conn::Id<'d, ID>>>::Session,
    <D as session::Dispatch<'d, ID, W, L>>::Switch,
    <L as sequence::Mode<conn::Id<'d, ID>>>::Response,
    conn::Id<'d, ID>,
>;

pub(super) type Scope<'s, 'turn, 'd, D, ID, W, L> = session::raw::RequestScope<
    's,
    <D as Dispatch<'d, ID, W, L>>::Request,
    Turn<'turn, 'd, D, ID, W, L>,
    L,
>;

pub type Native<'out, 'a, 'w, 'd, D, ID, W, L> = Empty<
    'out,
    'a,
    'w,
    'd,
    ID,
    W,
    Content<'d, <D as session::Dispatch<'d, ID, W, L>>::Frame>,
    <L as sequence::Mode<conn::Id<'d, ID>>>::TransportTag,
    <D as session::Dispatch<'d, ID, W, L>>::Mode,
>;

pub type Step<N> = ControlFlow<session::Completion, N>;

pub trait Dispatch<'d, ID, W, L>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    type Request: session::Request;
    type Activity: output::Activity;
    type Switch: switch::Engine<'d>;
    type Frame: data::raw::Payload<'d> + 'd;
    type Mode: exec::Mode;
    const METHODS: u8;

    fn dispatch<'out, 'a, 'w>(
        self: Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> Step<Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w;

    fn route<'input, 'cursor, 'fresh, 'out, 'a, 'w>(
        self: Pin<&mut Self>,
        request: line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> Step<Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w;

    fn route_stored<'out, 'a, 'w>(
        self: Pin<&mut Self>,
        request: line::Request<recv::Buffer>,
        input: &mut crate::Cursor<'_, '_>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> Step<Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w;

    type Task;
    type Quotas;

    fn poll_slot<const ACTIVATE: bool>(
        member: slab::raw::Anchored<'_, Self::Task, ID>,
        output: &mut output::raw::Response<'d, Self::Activity, L::Session>,
        quotas: &mut Self::Quotas,
        turn: &mut output::raw::Drive<
            '_,
            '_,
            '_,
            'd,
            ID,
            W,
            Self::Frame,
            L::TransportTag,
            Self::Mode,
            L,
        >,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    ) -> ControlFlow<()>;

    fn audit_input(state: &Self::Request) -> (usize, usize, usize);
    fn audit_active(active: &Self::Activity) -> (usize, usize);

    fn cancel_input(state: &mut Self::Request, life: &mut L);

    fn cancel_slot(
        member: slab::raw::Anchored<'_, Self::Task, ID>,
        active: &mut Self::Activity,
        quotas: &mut Self::Quotas,
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    );

    fn poll<const ACTIVATE: bool>(
        self: Pin<&mut Self>,
        output: &mut output::raw::Response<'d, Self::Activity, L::Session>,
        turn: &mut output::raw::Drive<
            '_,
            '_,
            '_,
            'd,
            ID,
            W,
            Self::Frame,
            L::TransportTag,
            Self::Mode,
            L,
        >,
    ) -> ControlFlow<()>;

    fn cancel(
        self: Pin<&mut Self>,
        output: &mut output::raw::Response<'d, Self::Activity, L::Session>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    );
}
