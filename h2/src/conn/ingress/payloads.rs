use o3::buffer::storage::Shared;
use o3::{
    alloc,
    buffer::{
        self, hold,
        pool::{self, owners, state},
        resident,
        segments::{self, queue},
        storage::NonEmpty,
    },
    mem::raw::Owner,
};
use sark_core::life::session;

use crate::conn::{self, event};

#[derive(Clone, Copy)]
pub(in crate::conn) struct Plan {
    pub(in crate::conn) permits: pool::Width<1>,
    pub(in crate::conn) segments: segments::Plan,
}

pub(super) struct Store<'d> {
    permits: pool::Pool<state::Uninit, owners::Plain<pool::Width<1>>>,
    segments: Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
}

impl<'d> Store<'d> {
    pub(super) fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            permits: pool::Pool::try_from(plan.permits)?,
            segments: segments::raw::Header::try_new(plan.segments)?,
        })
    }

    pub(super) fn try_retain<C: session::Storage + Into<Shared<resident::State<'d>>>>(
        &self,
        bytes: queue::Slice<'_, C>,
        policy: &hold::Retention<C>,
    ) -> Result<event::DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let mut payload = event::DataPayload {
            bytes: event::Buf::new(),
            permit,
        };
        unsafe {
            self.segments.get().try_bound(
                &bytes,
                policy,
                crate::INGRESS_RETENTION,
                &mut payload.bytes.root,
                &mut payload.bytes.key,
            )?;
        }
        Ok(payload)
    }

    pub(super) fn try_scoped<S: hold::raw::Retain<'d> + ?Sized>(
        &self,
        view: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
        choice: bool,
    ) -> Result<event::DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let mut payload = event::DataPayload {
            bytes: event::Buf::new(),
            permit,
        };
        unsafe {
            self.segments.get().try_retain::<S, conn::Error>(
                view,
                budget,
                choice,
                &mut payload.bytes.root,
                &mut payload.bytes.key,
            )?;
        }
        Ok(payload)
    }

    fn try_permit(&self) -> Result<event::Permit, conn::Error> {
        let limit = self.permits.slots();
        let used = limit - self.permits.available();
        Ok(self
            .permits
            .acquire()
            .ok_or(conn::Error::PayloadFull { used, limit })?
            .freeze())
    }
}

impl<'d, R, F, C, A, E> conn::machine::Connection<'d, R, F, C, A, E>
where
    R: crate::Role,
    F: sark_http::field::metadata::section::rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: sark_http::field::metadata::section::rules::Push,
    E: event::Evidence,
{
    pub(crate) fn ingress_root(&self) -> &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>> {
        self.ingress.input.payloads.segments.get()
    }
}
