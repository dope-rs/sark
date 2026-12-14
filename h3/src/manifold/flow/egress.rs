use dope_quic::{
    conn::{scope, stream::resident::Owner},
    stream,
    wire::stream::{Direction, Id},
};
use sark_core::http::field::metadata::{block, section::rules};
use sark_core::life::{self, mode};

use crate::{
    link::Flush,
    manifold::{self, flow, flow::report},
};

/// Exclusive egress authority borrowed from one HTTP/3 session.
#[repr(transparent)]
pub struct Egress<'session, 'd, P: rules::Policy, H: block::Initial> {
    session: &'session mut manifold::Session<'d, P, H>,
}

impl<'session, 'd, P: rules::Policy, H: block::Initial> Egress<'session, 'd, P, H> {
    pub(in crate::manifold) const fn new(sess: &'session mut manifold::Session<'d, P, H>) -> Self {
        Self { session: sess }
    }

    /// Opens the required local H3 streams through an existing QUIC scope.
    pub fn start_scope<const ID: u8, B, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
    ) -> Result<Id, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let owner = self.session.validate(quic)?;
        Ok(self.start_with(quic, owner, &mut mode::Disabled(()), ())?.0)
    }

    pub(in crate::manifold) fn start_with<'scope, const ID: u8, C: Copy, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, impl stream::Retain<'d>, TRACKED>,
        owner: Owner<'scope>,
        life: &mut impl life::Mode<C, Id>,
        handle: C,
    ) -> Result<(Id, report::Report), manifold::Error> {
        let ctrl = quic.sender().open_handle(Direction::Uni)?;
        let id = ctrl.id();
        self.session
            .h3
            .control()
            .open(manifold::resident_target(ctrl))?;
        let mut net = flow::Transport::new(quic, &mut self.session.receive_credits, owner, None);
        let mut out = net.pump::<true, _, _, _, _>(&mut self.session.h3, life, handle)?;
        if self.session.h3.settings().local().table().get() > 0 {
            let dec = net.scope.sender().open_handle(Direction::Uni)?;
            self.session
                .h3
                .control()
                .open_decoder(manifold::resident_target(dec))?;
            let next = net.pump::<true, _, _, _, _>(&mut self.session.h3, life, handle)?;
            out = out.merged(next);
        }
        Ok((id, out))
    }

    /// Opens one application stream through an existing QUIC scope.
    pub fn open_scope<const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
    ) -> Result<crate::stream::Owned, manifold::Error> {
        let origin = self.session.bind_scope(quic)?.origin();
        self.session.h3.admit()?;
        let handle = quic.sender().open_handle(Direction::Bidi)?;
        handle.try_attach(quic)?;
        Ok(crate::stream::Owned::new(origin, handle.local()))
    }

    /// Flushes one bounded write turn through an existing QUIC scope.
    pub fn flush_scope<const ID: u8, B, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
    ) -> Result<Flush, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let owner = self.session.bind_scope(quic)?.owner();
        self.flush_with::<false, _, _, _>(quic, owner, &mut mode::Disabled(()), ())
            .map(report::Report::flush)
    }

    /// Settles all scheduled writes, reporting only the flush state.
    /// Request queues use `Self::flush_with` to account for pending releases.
    pub fn settle_scope<const ID: u8, B, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
    ) -> Result<Flush, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let owner = self.session.bind_scope(quic)?.owner();
        self.flush_with::<true, _, _, _>(quic, owner, &mut mode::Disabled(()), ())
            .map(report::Report::flush)
    }

    pub(in crate::manifold) fn flush_with<
        'scope,
        const SETTLE: bool,
        const ID: u8,
        C: Copy,
        const TRACKED: usize,
    >(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, impl stream::Retain<'d>, TRACKED>,
        owner: Owner<'scope>,
        life: &mut impl life::Mode<C, Id>,
        handle: C,
    ) -> Result<report::Report, manifold::Error> {
        let mut net = flow::Transport::new(quic, &mut self.session.receive_credits, owner, None);
        net.pump::<SETTLE, _, _, _, _>(&mut self.session.h3, life, handle)
    }
}
