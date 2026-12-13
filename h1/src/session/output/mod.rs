mod activity;
mod response;
mod sealed;
mod turn;

pub use activity::Activity;
pub use response::Response;
pub(in crate::session::output) use sealed::Sealed;
pub use turn::Turn;

use core::convert::Infallible;
use dope::{
    core::{
        driver::{route::Identity, schedule::app},
        io::transfer,
    },
    manifold::network::{conn::egress, listener::conn, wire::Spec},
};
use dope_fiber::task::{
    context::{self, Continue},
    storage::fixed::Id,
};
use o3::{
    buffer::{resident::bound::Bound, segments::scatter, storage::inline, write},
    depot::arena::slab,
    mem::{self, slot},
};
use sark_core::life::{self, audit::Snapshot, exchange, sequence};
use sark_http::payload::response::dispatch::chunk::Chunk;
use sark_task::Quota;

use crate::{
    Content,
    server::deadline::Head,
    session::{self, Completion, Dispatch, Output, Step, request, serve::Started},
    wire::{
        head::Connection,
        output::{Grant, Written},
    },
};

type Selected<'a, F, M, W> = slot::Arm<'a, slot::Leaf<context::Child<F, M>>, W>;

const CRLF: [u8; 2] = *b"\r\n";
const TERMINATOR: [u8; 5] = *b"0\r\n\r\n";
const PREFIX_CAPACITY: usize = size_of::<usize>() * 2 + CRLF.len();

/// One allocation-free H1 chunk frame retaining the original body owner.
#[doc(hidden)]
type Frame<'d> = scatter::ChargedParts<'d, PREFIX_CAPACITY, { CRLF.len() }, { TERMINATOR.len() }>;
type Pending<'d, B, T> = (egress::NonEmpty<Content<'d, Frame<'d>>, B>, T);

pub trait Encode {
    type Frame;
    fn frame(self) -> Self::Frame;
    fn terminator() -> Self::Frame;
}

impl<'d> Encode for Chunk<'d> {
    type Frame = Frame<'d>;

    fn frame(self) -> Self::Frame {
        let body = self.into_owner();
        let len = body.len();
        let digits = (len.ilog2() / 4 + 1) as usize;
        let mut prefix = inline::Bytes::new();
        let mut region = prefix.fit(digits + CRLF.len());
        let mut slots = region.as_mut().iter_mut().rev();
        for (byte, slot) in CRLF.into_iter().rev().zip(&mut slots) {
            *slot = byte;
        }
        let mut value = len.get();
        for slot in slots {
            let digit = (value & 0xf) as u8;
            *slot = if digit < 10 {
                b'0' + digit
            } else {
                b'a' + digit - 10
            };
            value >>= 4;
        }
        region.commit();
        scatter::Parts::new(prefix, body, CRLF).into()
    }

    fn terminator() -> Self::Frame {
        TERMINATOR.into()
    }
}

fn ready<C: Copy, L: sequence::Mode<C>, const FRESH: bool, const SLOTS: usize>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
) {
    if FRESH {
        life.observe(life::Event::TaskPollReady(exchange));
    }
    if (!FRESH || SLOTS != 0)
        && let Some(observer) = life.observer()
    {
        life::Observer::audit(
            observer,
            exchange.connection(),
            Snapshot::default().task_slots(SLOTS),
        );
    }
}

fn reset<A: Default, const Q: usize>(active: &mut A, quota: [&mut u32; Q]) {
    *active = A::default();
    Quota::new(quota).refund();
}

pub enum Polling<'turn, 'd> {
    Wait,
    Ready,
    Admitted(app::Lease<'turn, 'd>),
}

impl<'turn, 'd> Polling<'turn, 'd> {
    pub(in crate::session) fn from_work(work: Option<app::Lease<'turn, 'd>>) -> Self {
        work.map_or(Self::Ready, Self::Admitted)
    }

    pub(in crate::session) fn admit(
        self,
        work: app::Work<'turn, 'd>,
    ) -> Option<Continue<'turn, 'd>> {
        match self {
            Self::Wait => None,
            Self::Ready => Some(work.permit().map_or(Continue::Exhausted, Continue::Permit)),
            Self::Admitted(lease) => Some(Continue::Permit(lease.commit())),
        }
    }

    pub(in crate::session) fn is_enabled(&self) -> bool {
        !matches!(self, Self::Wait)
    }
}

impl From<bool> for Polling<'_, '_> {
    fn from(polling: bool) -> Self {
        if polling { Self::Ready } else { Self::Wait }
    }
}

pub struct Active<I, P = Infallible> {
    key: Option<I>,
    pending: mem::raw::Storage<P>,
}

const _: () = assert!(size_of::<mem::raw::Storage<Infallible>>() == 0);

impl<I, P> Default for Active<I, P> {
    fn default() -> Self {
        Self {
            key: None,
            pending: mem::raw::Storage::new(()),
        }
    }
}

impl<I, P> Activity for Active<I, P> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        self.key.as_ref()
    }

    fn park(&mut self, never: Infallible) {
        match never {}
    }
}

impl<'s, 'd, D, P> Activity<Id<'s, 'd, D>> for Active<Id<'s, 'd, D>, P> {
    type Key = Id<'s, 'd, D>;

    fn key(&self) -> Option<&Self::Key> {
        <Self as Activity>::key(self)
    }

    fn park(&mut self, key: Self::Key) {
        self.key = Some(key);
    }
}

impl<'d, Key, B: Bound, Tag: Copy> Active<Key, Pending<'d, B, Tag>> {
    pub fn audit(&self) -> (usize, usize) {
        let count = usize::from(self.key.is_some());
        let bytes = match self.pending.get() {
            Some((value, _)) => transfer::Len::from_nonzero(value.geometry().wire()).into_raw(),
            None => 0,
        };
        (count, bytes)
    }

    pub fn cancel<ID: Identity, L>(
        &mut self,
        life: &mut L,
        session: &mut L::Session,
        id: conn::Id<'d, ID>,
    ) where
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
    {
        if let Some(value) = self.pending.occupied() {
            let tag = value.get().1;
            value.clear();
            if let Some((owner, charge)) = life.transport(id, tag) {
                life.unstage(session, owner, charge);
            }
        }
    }
}

pub struct Proof<'step, const LIVE: bool>(pub(in crate::session) slot::Resume<'step, LIVE>);

pub struct Progress<'a, Key, Session, V> {
    action: turn::Action<V>,
    key: &'a mut Option<Key>,
    connect: &'a mut Connection,
    session: &'a mut Session,
}

pub struct Loan<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>(
    pub(in crate::session) slot::Step<'step, Output<'turn, 'a, 'w, 'd, D, ID, W, L>>,
)
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L> + ?Sized;

pub struct Done<'step, 'turn, 'd>(Completion<'turn, 'd>, Proof<'step, false>);

impl<'step, 'turn, 'a, 'w, 'd, D, ID, W, L> Grant for Loan<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L> + ?Sized,
{
    type Body = Content<'d, D::Frame>;
    type Staged = (
        session::BodySlot<'step, 'turn, 'a, 'w, 'd, session::Lane<'d, D, ID, W, L>>,
        Proof<'step, false>,
    );

    fn header(&mut self) -> write::raw::Slice<'_, &mut usize> {
        self.get_mut().header()
    }

    fn stage<'r, I>(self, body: impl Into<Self::Body>) -> Written<'r, I, Self> {
        use dope::manifold::network::listener::conn::write::Turn;
        let (native, done) = self.take();
        Written::External((Turn::stage(native, body), done))
    }
}

impl<'step, 'turn, 'a, 'w, 'd, D, ID, W, L> Loan<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L> + ?Sized,
{
    pub fn get_mut(&mut self) -> &mut Output<'turn, 'a, 'w, 'd, D, ID, W, L> {
        self.0.get_mut()
    }

    pub fn again(self) -> Step<'step, 'turn, 'd> {
        Step::Continue(Proof(self.0.resume()))
    }

    pub(in crate::session) fn idle(
        self,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        state: impl request::Pending<D::Request>,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        started: Option<Started>,
    ) -> Step<'step, 'turn, 'd>
    where
        L::TransportTag: 'd,
    {
        let (native, done) = self.take();
        done.finish(turn.idle::<_, _, _, D::Request>(state, input, native, life, started))
    }

    pub fn retain(
        self,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
    ) -> Step<'step, 'turn, 'd>
    where
        L::TransportTag: 'd,
    {
        turn.receive.partial = true;
        turn.progress.head = Head::Pending;
        self.idle(turn, false, input, life, None)
    }

    pub fn take(
        self,
    ) -> (
        session::Native<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        Proof<'step, false>,
    ) {
        let (owner, terminal) = self.0.take();
        (owner, Proof(terminal))
    }
}

impl<'step> Proof<'step, false> {
    pub fn finish<'turn, 'd>(self, result: Completion<'turn, 'd>) -> Step<'step, 'turn, 'd> {
        Step::Break(Done(result, self))
    }
}

impl<'turn, 'd> Done<'_, 'turn, 'd> {
    pub(in crate::session) fn into_inner(self) -> Completion<'turn, 'd> {
        self.0
    }
}

fn release<Flat, Domain, Activity: Default, const N: usize, const Q: usize>(
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) {
    const {
        assert!(N <= 1 && Q <= 1 && (N != 0 || Q == 0));
    }
    for member in members {
        member.discard();
    }
    if N != 0 {
        reset(active, quota);
    }
}
