use o3::{alloc, buffer::segments};
use sark_core::{body::credit, life::audit};

use crate::manifold::requests::{self, entries, exchange};

pub(in crate::manifold) mod input;
mod registry;
pub(in crate::manifold) mod settings;
pub(in crate::manifold) mod timers;

pub(in crate::manifold) struct Book<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold) entries: entries::Entries<'d, A, M, ID>,
    pub(in crate::manifold) body_credit: credit::raw::Account,
    limits: settings::Limits,
    pub(in crate::manifold) segments: o3::mem::raw::Owner<
        o3::buffer::segments::raw::Header<
            o3::buffer::storage::NonEmpty<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        >,
    >,
}

impl<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Book<'d, A, M, ID>
{
    pub(in crate::manifold) fn try_new(plan: settings::Plan) -> Result<Self, alloc::Error> {
        let (slots, cap, limits) = plan.into_parts();
        let cap = cap.get();
        Ok(Self {
            entries: entries::Entries::try_new(slots)?,
            body_credit: credit::raw::Account::new(),
            limits,
            segments: o3::buffer::segments::raw::Header::try_new(segments::Plan {
                segments: cap,
                chains: cap / 2,
            })?,
        })
    }

    /// Exact configured bounds shared by the head and chunk admission paths.
    pub(in crate::manifold) const fn limits(&self) -> settings::Limits {
        self.limits
    }

    pub(in crate::manifold) fn reset<E: credit::Evidence>(
        &mut self,
        id: requests::Id,
        proof: E,
    ) -> Result<exchange::Reset, requests::Error> {
        let live = self.entries.entry(id)?;
        self.body_credit.scope(|mut ledger| {
            // SAFETY: live is selected from this book, which exclusively retains
            // every charged state beside this exact issuing account.
            unsafe { ledger.bind(live) }.reset(&mut ledger, proof)
        })
    }

    pub(in crate::manifold) fn try_finish<'scope, O, D, B>(
        &mut self,
        id: requests::Id,
        app: &A,
        native: crate::manifold::server::Head<'_, 'scope, 'd, A::Plan, O, D, B, ID>,
    ) -> Result<exchange::Termination, requests::Error>
    where
        O: sark_core::life::Mode<
                dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + crate::manifold::server::failure::Sink<
                dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>,
            >,
        D: crate::manifold::server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let live = self.entries.entry(id)?;
        if live.phase() != crate::manifold::Phase::Stopped {
            let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
            native
                .life
                .observe(sark_core::life::Event::InputFinished(flow));
        }
        self.body_credit.scope(|mut ledger| {
            // SAFETY: the selected slot and its only issuing account belong to this book.
            unsafe { ledger.bind(live) }.try_finish(&mut ledger, app, native)
        })
    }

    /// Consumes every entry and its credit and queue roots before certifying closure.
    pub(in crate::manifold) fn drain_owned<C: Copy, O>(
        self,
        app: std::pin::Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> audit::Snapshot
    where
        O: sark_core::life::Mode<C, dope_quic::wire::stream::Id, Retention = M>,
    {
        let Self {
            entries,
            body_credit: mut credit,
            ..
        } = self;
        let residual = credit.scope(|mut ledger| entries.drain(&mut ledger, app, life, handle));
        let held = credit.retained();
        audit::Snapshot::default().request(
            residual.entries,
            held.bytes(),
            held.chunks().into_raw() as usize,
            residual.ready,
        )
    }
}
