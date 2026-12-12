use dope::core::{driver::schedule::app, executor::task::context::Continue};
mod activity;
pub mod raw;

pub use activity::Activity;

use o3::buffer::{
    Residency, hold, resident,
    storage::{self, inline},
};
use sark_core::{
    life::{self, audit::Snapshot, exchange, sequence},
    manifold::task::Quota,
};
use sark_http::payload::response::dispatch::chunk::Chunk;

const CRLF: [u8; 2] = *b"\r\n";
const TERMINATOR: [u8; 5] = *b"0\r\n\r\n";
const PREFIX_CAPACITY: usize = size_of::<usize>() * 2 + CRLF.len();

struct Parts<'d> {
    prefix: inline::Bytes<PREFIX_CAPACITY>,
    body: storage::NonEmpty<storage::Shared<resident::State<'d>>>,
    suffix: [u8; 2],
}

enum Framing<'d> {
    Chunk(Parts<'d>),
    Terminator([u8; 5]),
}

/// One allocation-free H1 chunk frame retaining the original body owner.
#[doc(hidden)]
pub struct Frame<'d> {
    framing: Framing<'d>,
    charge: hold::Charge,
}

impl<'d> Frame<'d> {
    pub fn chunk(body: Chunk<'d>) -> Self {
        let body = body.into_owner();
        let len = body.len();
        let prefix = raw::prefix(len);
        let resident = body.resident();
        let charge = hold::Charge::from_commit(
            prefix.len() + len.get() + CRLF.len(),
            PREFIX_CAPACITY + resident + CRLF.len(),
            2 + usize::from(resident != 0),
        );
        Self {
            framing: Framing::Chunk(Parts {
                prefix,
                body,
                suffix: CRLF,
            }),
            charge,
        }
    }

    pub fn terminator() -> Self {
        Self {
            framing: Framing::Terminator(TERMINATOR),
            charge: hold::Charge::from_owner(TERMINATOR.len(), TERMINATOR.len()),
        }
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
