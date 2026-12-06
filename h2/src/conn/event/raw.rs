use std::{convert, ops::Deref};

use o3::{
    alloc,
    buffer::{
        self, hold, pool,
        pool::{owners, state},
        resident,
        segments::{self, queue},
        storage,
        storage::inline,
    },
    mem,
};

use sark_core::{duplex::input, life::session};

use crate::conn::{self, ingress::input::Plan};

#[derive(Debug)]
pub struct Buf<'d>(segments::raw::Retained<'d>);

impl Buf<'_> {
    pub(crate) const fn new() -> Self {
        Self(segments::raw::Retained::new())
    }
}

type Data<'d> = segments::raw::Data<'d, convert::Infallible, convert::Infallible>;
type Permit = pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>;

#[derive(Debug)]
pub struct DataPayload<'d> {
    bytes: segments::raw::Retained<'d>,
    permit: Permit,
}

pub(in crate::conn) struct Payloads<'d> {
    permits: pool::Pool<state::Uninit, owners::Plain<pool::Width<1>>>,
    pub(in crate::conn) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

impl<'d> Payloads<'d> {
    pub(in crate::conn) fn try_new(plan: Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            permits: pool::Pool::try_from(plan.permits)?,
            segments: segments::raw::Header::try_new(plan.segments)?,
        })
    }

    pub(in crate::conn) fn try_retain<
        C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    >(
        &self,
        bytes: queue::Slice<'_, C>,
        policy: &hold::Retention<C>,
    ) -> Result<DataPayload<'d>, conn::Error> {
        let mut payload = self.try_empty()?;
        // SAFETY: this permit created an empty destination for this frame.
        unsafe {
            self.segments.get().try_bound(
                &bytes,
                policy,
                crate::INGRESS_RETENTION,
                &mut payload.bytes,
            )?;
        }
        Ok(payload)
    }

    pub(in crate::conn) fn try_scoped<S: hold::raw::Retain<'d> + ?Sized>(
        &self,
        view: buffer::View<'_, S>,
        budget: &resident::Budget<'d>,
    ) -> Result<DataPayload<'d>, conn::Error> {
        let choice = crate::INGRESS_RETENTION.can_share(view.len(), &view);
        let mut payload = self.try_empty()?;
        // SAFETY: this permit created an empty destination for this frame.
        unsafe {
            self.segments.get().try_retain::<S, conn::Error>(
                view,
                budget,
                choice,
                &mut payload.bytes,
            )?;
        }
        Ok(payload)
    }

    fn try_empty(&self) -> Result<DataPayload<'d>, conn::Error> {
        let Some(permit) = self.permits.acquire() else {
            let limit = self.permits.slots();
            return Err(conn::Error::PayloadFull { used: limit, limit });
        };
        Ok(DataPayload {
            bytes: segments::raw::Retained::new(),
            permit: permit.freeze(),
        })
    }
}

impl<'d> DataPayload<'d> {
    pub fn discard(self) {
        drop(self);
    }

    pub(crate) fn into_parts(mut self) -> (Option<Data<'d>>, Permit) {
        (self.bytes.take(), self.permit)
    }

    pub fn copy_prefix<const CAP: usize, L: buffer::raw::Length>(
        &mut self,
        bytes: &mut inline::Bytes<CAP, L>,
    ) {
        self.bytes.copy_prefix(bytes);
    }

    /// # Safety
    /// The target's pool is distinct from the input's native connection pool.
    pub unsafe fn move_prefix(
        &mut self,
        target: &mut segments::raw::Retained<'d>,
        first: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        limit: usize,
    ) -> Result<usize, segments::Error> {
        unsafe { self.bytes.try_move(target, first, limit) }
    }
}

impl<'d> Deref for DataPayload<'d> {
    type Target = segments::raw::Retained<'d>;

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = DataPayload<'d>;
    type Error = segments::Error;
    type Receipt = ();

    fn state(&self) -> input::Buffer {
        if self.0.is_empty() {
            input::Buffer::Empty
        } else {
            input::Buffer::Queued
        }
    }

    fn push(
        &mut self,
        mut input: Self::Input,
    ) -> Result<(), mem::Rejected<Self::Input, Self::Error>> {
        // SAFETY: the private generated row receives only DATA from its original H2 connection.
        match unsafe { self.0.try_join(&mut input.bytes) } {
            Ok(()) => Ok(()),
            Err(error) => Err(mem::Rejected::new(input, error)),
        }
    }

    fn take(&mut self) -> input::Take<'d, Self::Receipt> {
        match self.0.take() {
            None => input::Take::Empty,
            Some(input) => input::Take::Item {
                input: input.into_inline(),
                receipt: (),
            },
        }
    }
}
