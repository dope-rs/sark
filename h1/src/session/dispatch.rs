use crate::{
    server::deadline::Head,
    session::{
        self, Completion, Drive, Ready, Step, Turn,
        output::{self, Polling},
    },
    switch,
};
use core::{ops::ControlFlow, pin::Pin};
use dope::manifold::network::conn::setup::Native;
use dope::{
    core::driver::route::Identity,
    manifold::network::{conn::egress::exec, listener::conn, wire::Spec},
    net::link::egress::data,
};
use o3::{depot::arena::slab, mem::slot};
use sark_core::life::{exchange, sequence};
use session::Request as _;

pub(super) fn run<'turn, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
    mut app: Pin<&mut D>,
    input: &mut crate::Cursor<'_, '_>,
    state: &mut D::Request,
    turn: &mut Turn<'_, 'd, D, ID, W, L>,
    life: &mut L,
    mut native: session::Native<'_, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> Completion<'turn, 'd>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
{
    use session::output::Loan;

    let pending = loop {
        turn.writer.remaining -= 1;
        turn.progress.head = Head::Ready;
        let result = slot::Step::run(native, |step| {
            match app.as_mut().step(input, state, turn, life, Loan(step)) {
                ControlFlow::Continue(proof) => ControlFlow::Continue(proof.0),
                ControlFlow::Break(done) => ControlFlow::Break(done.into_inner()),
            }
        });
        native = match result {
            ControlFlow::Continue(owner) => owner,
            ControlFlow::Break(done) => return done,
        };
        if input.as_ref().is_empty() && !state.has_work() {
            break None;
        }
        if turn.writer.batch_step(&native).is_break() {
            break Some(&*state);
        }
    };
    turn.idle(pending, input, native, life, None)
}

pub trait Dispatch<'d, ID, W, L>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    type Request: session::Request;
    type Activity: output::Activity;
    type Switch: switch::Engine<'d>;
    type Frame: data::Payload<'d> + 'd;
    type Mode: exec::Mode;
    type Connection: Native<'d>;

    fn step<'step, 'turn, 'a, 'w>(
        self: Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> Step<'step, 'turn, 'd>
    where
        'd: 'a + 'w;

    fn full<'step, 'turn, 'a, 'w>(
        self: Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: <Self::Request as session::Request>::Empty<'_>,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> Step<'step, 'turn, 'd>
    where
        'd: 'a + 'w;

    fn resume<'step, 'turn, 'a, 'w>(
        self: Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: <Self::Request as session::Request>::Selected<'_>,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> Step<'step, 'turn, 'd>
    where
        'd: 'a + 'w;

    type Task;
    type Quotas;

    fn poll_slot<'turn, const ACTIVATE: bool>(
        member: slab::raw::Anchored<'_, Self::Task, ID>,
        output: &mut output::Response<'d, Self::Activity, L::Session>,
        quotas: &mut Self::Quotas,
        turn: &mut Drive<'_, 'turn, '_, 'd, Self, ID, W, L>,
        polling: Polling<'turn, 'd>,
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

    fn poll<'turn, const ACTIVATE: bool>(
        self: Pin<&mut Self>,
        output: &mut output::Response<'d, Self::Activity, L::Session>,
        turn: &mut Drive<'_, 'turn, '_, 'd, Self, ID, W, L>,
        polling: Polling<'turn, 'd>,
    ) -> ControlFlow<()>;

    fn cancel(
        self: Pin<&mut Self>,
        output: &mut output::Response<'d, Self::Activity, L::Session>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    );
}
