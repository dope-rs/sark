mod activity;
mod response;
mod sealed;
mod turn;

pub use activity::Activity;
pub use response::Response;
pub(in crate::session::output) use sealed::Sealed;
pub use turn::Turn;

use core::{convert::Infallible, ops::ControlFlow};
use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::{app, ready::Target},
        },
        io::transfer,
    },
    manifold::network::{
        conn::egress,
        listener::conn::{self, write},
        wire::Spec,
    },
};
use o3::{
    buffer::{resident::bound::Bound, segments::scatter, storage::inline},
    depot::arena::slab,
    mem,
};
use sark_core::http::payload::response::dispatch::chunk::Chunk;
use sark_core::life::{self, audit::Snapshot, exchange, sequence};
use sark_core::manifold::task::Quota;

use crate::{
    Content,
    server::deadline::Head,
    session::{self, Completion, Dispatch, MINIMUM, Native, Request as _, request, serve::Started},
    wire::head::Connection,
};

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

fn exhausted<C: Copy, L: sequence::Mode<C>>(
    target: Target<'_>,
    life: &mut L,
    exchange: exchange::Id<C, u64>,
) {
    target.wake();
    if !L::ENABLED {
        life.observe(life::Event::TaskPollPending(exchange));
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

impl<I, P> Activity<(I,)> for Active<I, P> {
    type Key = I;

    fn key(&self) -> Option<&Self::Key> {
        <Self as Activity>::key(self)
    }

    fn park(&mut self, (key,): (I,)) {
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

const LIMIT: u32 = 32;

pub struct Batch(u32);

impl Batch {
    pub const FIRST: Self = Self(LIMIT - 1);
}

pub struct Next<N>(pub(super) N, pub(super) usize);

type Advance<'s, R, N> = ControlFlow<(Next<N>, Option<&'s R>), N>;

pub enum Step<'turn, 'd, N> {
    Continue(Next<N>),
    Break(Completion<'turn, 'd>),
}

impl<'step, 'turn, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>
    Next<Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
{
    pub fn advance<'s>(
        self,
        left: &mut Batch,
        input: &crate::Cursor<'_, '_>,
        state: &'s D::Request,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
    ) -> Advance<'s, D::Request, Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>> {
        if input.as_ref().is_empty() && !state.has_work() {
            return ControlFlow::Break((self, None));
        }
        if left.0 == 0
            || turn.writer.connection == Connection::Close
            || self.1 > write::HEADER_CAPACITY - MINIMUM
        {
            return ControlFlow::Break((self, Some(state)));
        }
        left.0 -= 1;
        turn.writer.checkpoint = self.1;
        ControlFlow::Continue(self.0)
    }

    pub fn finish(
        self,
        pending: Option<&D::Request>,
        input: &mut crate::Cursor<'_, '_>,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        life: &mut L,
    ) -> Completion<'turn, 'd> {
        let Next(Ready(native), _) = self;
        turn.idle(pending, input, native, life, None)
    }
}

pub struct Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>(
    pub(super) Native<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
)
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L> + ?Sized;

impl<'step, 'turn, 'a, 'w, 'd, D, ID, W, L> Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L> + ?Sized,
{
    pub fn admit(self) -> session::Admitted<Native<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>> {
        session::Admitted(self.0)
    }

    pub(super) fn idle(
        self,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        state: impl request::Pending<D::Request>,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        started: Option<Started>,
    ) -> Step<'turn, 'd, Self>
    where
        L::TransportTag: 'd,
    {
        Step::Break(turn.idle::<_, _, _, D::Request>(state, input, self.0, life, started))
    }

    pub fn retain(
        self,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
    ) -> Step<'turn, 'd, Self>
    where
        L::TransportTag: 'd,
    {
        turn.receive.partial = true;
        turn.progress.head = Head::Pending;
        self.idle(turn, false, input, life, None)
    }
}

pub struct Progress<'a, Key, Session, V> {
    action: turn::Action<V>,
    key: &'a mut Option<Key>,
    connect: &'a mut Connection,
    session: &'a mut Session,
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
