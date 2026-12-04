use o3::{
    alloc,
    buffer::{
        self, hold,
        pool::{self, owners, state},
        resident,
        segments::{self, queue},
        storage,
        write::consume,
    },
    mem,
};
use sark_core::life::session;

use crate::conn::{self, event};

use crate::conn::ingress::input::{Frame, Plan, Source};

pub(super) struct Store<'d> {
    permits: pool::Pool<state::Uninit, owners::Plain<pool::Width<1>>>,
    pub(super) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

impl<'d> Store<'d> {
    pub(super) fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            permits: pool::Pool::try_from(plan.permits)?,
            segments: segments::raw::Header::try_new(plan.segments)?,
        })
    }

    pub(super) fn try_retain<C: session::Storage + Into<storage::Shared<resident::State<'d>>>>(
        &self,
        bytes: queue::Slice<'_, C>,
        policy: &hold::Retention<C>,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let mut payload = event::raw::DataPayload {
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

    fn try_scoped<S: hold::raw::Retain<'d> + ?Sized>(
        &self,
        view: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
        choice: bool,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let mut payload = event::raw::DataPayload {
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

    fn try_permit(
        &self,
    ) -> Result<pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>, conn::Error>
    {
        let limit = self.permits.slots();
        let used = limit - self.permits.available();
        Ok(self
            .permits
            .acquire()
            .ok_or(conn::Error::PayloadFull { used, limit })?
            .freeze())
    }
}

pub(crate) struct Borrowed<'a, 'd, R: hold::raw::Retain<'d>> {
    pub(super) source: &'a R,
    pub(super) budget: &'a resident::Budget<'d>,
    pub(super) bytes: &'a [u8],
    pub(super) offset: usize,
    pub(super) consumed: &'a mut usize,
    pub(super) payloads: &'a Store<'d>,
}

impl<'d, R: hold::raw::Retain<'d>> Source<'d, storage::Shared<resident::State<'d>>>
    for Borrowed<'_, 'd, R>
{
    fn copy<const N: usize>(&self, start: usize, target: &mut [u8; N]) -> Result<(), conn::Error> {
        let bytes = self
            .bytes
            .get(start..)
            .and_then(<[u8]>::first_chunk::<N>)
            .ok_or(conn::Error::InputRange {
                offset: start,
                need: N,
                have: self.bytes.len(),
            })?;
        *target = *bytes;
        Ok(())
    }

    fn retain_data(
        &self,
        start: usize,
        len: usize,
    ) -> Result<event::raw::DataPayload<'d>, conn::Error> {
        let end = start
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or(conn::Error::InputRange {
                offset: start,
                need: len,
                have: self.bytes.len(),
            })?;
        let source = buffer::View::new(self.source)
            .try_get(self.offset + start..self.offset + end)
            .map_err(hold::Error::from)?;
        let choice = crate::INGRESS_RETENTION.can_share(source.len(), &source);
        self.payloads.try_scoped(source, self.budget, choice)
    }

    fn prepare(
        &mut self,
        total: usize,
    ) -> Result<Frame<'_, storage::Shared<resident::State<'d>>>, conn::Error> {
        consume::Error::check(total, self.bytes.len()).map_err(conn::Error::Consume)?;
        Ok(Frame::Borrowed {
            consumed: self.consumed,
            total: self.offset + total,
        })
    }
}
