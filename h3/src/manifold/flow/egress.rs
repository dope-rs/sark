use dope_quic::{
    conn::scope,
    stream,
    wire::stream::{Direction, Id},
};
use sark_core::life::{self, mode};
use sark_http::field::metadata::{block, section::rules};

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
        Ok(self.start_as(quic, &mut mode::Disabled, ())?.0)
    }

    pub(in crate::manifold) fn start_with<const ID: u8, B, C: Copy, O: life::Mode<C, Id>>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        self.start_as(quic, life, handle).map(|started| started.1)
    }

    fn start_as<const ID: u8, B, C: Copy, O: life::Mode<C, Id>, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
        life: &mut O,
        handle: C,
    ) -> Result<(Id, report::Report), manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        self.session.validate(quic)?;
        let ctrl = quic.sender().open_handle(Direction::Uni)?;
        let id = ctrl.id();
        self.session
            .h3
            .control()
            .open(manifold::resident_target(ctrl))?;
        let mut out = self.settle_as(quic, life, handle)?;
        if self.session.h3.settings().local().table().get() > 0 {
            let dec = quic.sender().open_handle(Direction::Uni)?;
            self.session
                .h3
                .control()
                .open_decoder(manifold::resident_target(dec))?;
            let next = self.settle_as(quic, life, handle)?;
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
        Ok(self.flush_with(quic, &mut mode::Disabled, ())?.flush())
    }

    /// Settles all scheduled writes, reporting only the flush state.
    /// Request queues use [`Self::flush_with`] to account for pending releases.
    pub fn settle_scope<const ID: u8, B, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
    ) -> Result<Flush, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let report = self.settle_as(quic, &mut mode::Disabled, ())?;
        Ok(report.flush())
    }

    pub(in crate::manifold) fn flush_with<
        const ID: u8,
        B,
        C: Copy,
        O: life::Mode<C, Id>,
        const TRACKED: usize,
    >(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let owner = self.session.bind_scope(quic)?.owner();
        let mut net = flow::Transport::new(quic, &mut self.session.receive_credits, owner, None);
        net.pump::<P, H, C, O>(&mut self.session.h3, life, handle)
    }

    pub(in crate::manifold) fn settle_as<
        const ID: u8,
        B,
        C: Copy,
        O: life::Mode<C, Id>,
        const TRACKED: usize,
    >(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let owner = self.session.bind_scope(quic)?.owner();
        let mut net = flow::Transport::new(quic, &mut self.session.receive_credits, owner, None);
        let mut report = net.pump::<P, H, C, O>(&mut self.session.h3, life, handle)?;
        while report.flush() == Flush::Pending {
            report = report.merged(net.pump::<P, H, C, O>(&mut self.session.h3, life, handle)?);
        }
        Ok(report)
    }
}
