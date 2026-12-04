//! Statically selected H3 lifecycle and owner projection.

use dope_quic::{
    conn::{
        id, scope,
        stream::{Error, resident},
    },
    errors, stream,
    wire::stream::{Id, Kind},
};
use o3::buffer::hold::{self, evidence::Mode};
use resident::Local;
use sark_core::life::{self, Observer as _, audit, exchange, mode, owners};
use sark_http::{
    field::metadata::{block, section::rules},
    owner::{self, cause},
};
use send::admit;
use stream::{release, send};

use crate::{
    conn::io::write::budget,
    frame,
    manifold::{self, Diagnostic},
};

/// Owner-bound capability for projecting one H3 lifecycle effect.
#[repr(C)]
pub struct Projection<'a, O, C> {
    observer: &'a mut O,
    handle: C,
}

/// All H3 session roots have been destroyed and their release callbacks completed.
/// This excludes request credit and payload aliases transferred to QUIC.
#[must_use]
pub struct Closed(());

impl Closed {
    pub(in crate::manifold) fn apply(self, snapshot: audit::Snapshot) -> audit::Snapshot {
        snapshot.conn_ready(0).h3_bytes(0)
    }
}

impl<'a, O, C> Projection<'a, O, C> {
    pub const fn new(observer: &'a mut O, handle: C) -> Self {
        Self { observer, handle }
    }
}

impl<C: Copy, O: life::Mode<C, Id>> Projection<'_, O, C> {
    pub fn close<P: rules::Policy, H: block::Initial>(
        self,
        session: manifold::Session<'_, P, H>,
    ) -> Closed {
        if O::ENABLED {
            let mut queues = session.h3.queues;
            let order = [budget::WriteClass::Critical, budget::WriteClass::Regular]
                .map(|class| (class.lane(), ()));
            while let Some((id, charge)) = queues
                .writes
                .take_first(order)
                .map(|((), (write, _))| (write.stream_id(), write.retained()))
            {
                Projection::new(self.observer, self.handle).unstage(owner::Effect::new(
                    id,
                    charge,
                    owner::Change::StagingReleased(cause::Staging::Closed),
                ));
            }
        } else {
            drop(session);
        }
        Closed(())
    }

    pub(in crate::manifold) fn admitted(self, charge: hold::Charge, id: Id) {
        if !O::ENABLED || id.kind() != Kind::ClientBidi {
            return;
        }
        let mut sink = owners::Sink::new(self.observer, self.handle);
        sink.apply(owner::Effect::new(id, charge, owner::Change::Handoff));
    }

    pub(in crate::manifold) fn retired(self, id: Id, charge: hold::Charge, cause: cause::Staging) {
        if O::ENABLED && !charge.is_empty() {
            self.unstage(owner::Effect::new(
                id,
                charge,
                owner::Change::StagingReleased(cause),
            ));
        }
    }

    pub(in crate::manifold) fn discarded(self, charge: hold::Charge, id: Id, gone: admit::Cause) {
        if !O::ENABLED {
            return;
        }
        let cause = match gone {
            admit::Cause::PeerRetired => cause::Staging::PeerRetired,
            admit::Cause::Reset => cause::Staging::Reset,
            admit::Cause::Finished | admit::Cause::Retired => cause::Staging::Closed,
        };
        self.unstage(owner::Effect::new(
            id,
            charge,
            owner::Change::StagingReleased(cause),
        ));
    }

    pub(in crate::manifold) fn unstage(self, effect: owner::Effect<Id>) {
        if !O::ENABLED {
            return;
        }
        if effect.key().kind() == Kind::ClientBidi {
            let mut sink = owners::Sink::new(self.observer, self.handle);
            sink.apply(effect);
        }
    }
}

impl<C: Copy, O: life::Mode<C, Id>> release::Observer for Projection<'_, O, C>
where
    O::Retention: release::Mode,
{
    type Mode = O::Retention;
    const ENABLED: bool = O::ENABLED;

    fn release(
        &mut self,
        _: (),
        proof: <O::Retention as Mode>::Projection,
        source: admit::Source,
        gone: release::Cause,
    ) {
        let id = source.id();
        if id.kind() != Kind::ClientBidi {
            return;
        }
        let cause = match gone {
            release::Cause::Acked => cause::Transport::Acked,
            release::Cause::ResetAcked => return,
            release::Cause::Stopped => cause::Transport::Stopped,
            release::Cause::Reset => cause::Transport::Reset,
            release::Cause::Closed => cause::Transport::Closed,
            release::Cause::PeerRetired => cause::Transport::PeerRetired,
        };
        if O::ENABLED {
            owners::Projection::new(self.observer).apply(owner::Effect::new(
                exchange::Id::new(self.handle, id),
                proof.into(),
                owner::Change::TransportReleased(cause),
            ));
        }
    }
}

const _: () = assert!(
    core::mem::size_of::<Projection<'static, mode::Disabled, u64>>()
        == core::mem::size_of::<(&mut mode::Disabled, u64)>()
);

enum Reset {
    Foreign(resident::Foreign),
    Stale(resident::Stale),
    Stream(Error),
}

impl Reset {
    fn code<C: Copy, O: life::Mode<C, Id>>(
        self,
        view: &mut Projection<'_, O, C>,
    ) -> frame::ErrorCode {
        if let Some(observer) = view.observer.observer() {
            let cause = match &self {
                Self::Foreign(error) => Diagnostic::ResetForeign(error),
                Self::Stale(error) => Diagnostic::ResetStale(error),
                Self::Stream(error) => Diagnostic::ResetStream(error),
            };
            observer.diagnostic(&cause);
        }
        match self {
            Self::Foreign(_) | Self::Stale(_) | Self::Stream(_) => frame::ErrorCode::Internal,
        }
    }
}

impl From<resident::Error> for Reset {
    fn from(error: resident::Error) -> Self {
        match error {
            resident::Error::Stream(error) => Self::Stream(error),
            resident::Error::Stale(error) => Self::Stale(error),
        }
    }
}

impl<'a, 'd, const ID: u8, O> Projection<'a, O, id::Handle<id::Driver<'d>, ID>>
where
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    O::Retention: release::Mode,
{
    pub(in crate::manifold) fn reset_bound<'conn, B: stream::Recv>(
        mut self,
        quic: &mut scope::Access<'conn, 'd, ID, B>,
        handle: resident::Handle<'conn>,
        code: frame::ErrorCode,
    ) {
        let code = errors::Code::from_u16(code.wire_code());
        if let Err(error) = quic.sender().try_reset(handle, code, &mut self) {
            manifold::close_connection_scoped(quic, Reset::from(error).code(&mut self));
        }
    }

    pub(in crate::manifold) fn reset<B: stream::Recv>(
        mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        target: crate::stream::Target,
        code: frame::ErrorCode,
    ) {
        if let Err(error) = self.try_reset(quic, target, code) {
            manifold::close_connection_scoped(quic, error.code(&mut self));
        }
    }

    fn try_reset<B: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        target: crate::stream::Target,
        code: frame::ErrorCode,
    ) -> Result<(), Reset> {
        let code = errors::Code::from_u16(code.wire_code());
        let origin = quic.registry().origin();
        let id = target.stream_id();
        if let Some(key) = target.key() {
            let local = Local::new(id, key);
            let owner = resident::Owner::try_new(quic, origin).map_err(Reset::Foreign)?;
            let bound = owner.bind(quic, local).map_err(Reset::Stale)?;
            quic.sender()
                .try_reset(bound, code, self)
                .map_err(Reset::from)?;
            return Ok(());
        }
        let id = quic.registry().resolve_send(id).map_err(Reset::Stream)?;
        quic.sender().reset(id, code, self).map_err(Reset::Stream)?;
        Ok(())
    }
}
