use o3::buffer::{self, hold, resident, storage, write::consume};

use crate::conn::{
    self, event,
    ingress::input::{Frame, Source},
};

pub(crate) struct Borrowed<'a, 'd, R: hold::raw::Retain<'d>> {
    pub(super) source: buffer::View<'a, R>,
    pub(super) budget: &'a resident::Budget<'d, R::Payer>,
    pub(super) consumed: &'a mut usize,
    pub(super) payloads: &'a event::Payloads<'d>,
}

impl<'d, R: hold::raw::Retain<'d>> Source<'d, storage::Shared<resident::State<'d>>>
    for Borrowed<'_, 'd, R>
{
    fn copy<const N: usize>(&self, start: usize, target: &mut [u8; N]) -> Result<(), conn::Error> {
        let bytes = self
            .source
            .as_slice()
            .get(start..)
            .and_then(<[u8]>::first_chunk::<N>)
            .ok_or(conn::Error::InputRange {
                offset: start,
                need: N,
                have: self.source.len(),
            })?;
        *target = *bytes;
        Ok(())
    }

    fn retain_data(&self, start: usize, len: usize) -> Result<event::DataPayload<'d>, conn::Error> {
        let source = start
            .checked_add(len)
            .and_then(|end| self.source.get(start..end))
            .ok_or(conn::Error::InputRange {
                offset: start,
                need: len,
                have: self.source.len(),
            })?;
        self.payloads.try_scoped(source, self.budget)
    }

    fn prepare(
        &mut self,
        total: usize,
    ) -> Result<Frame<'_, storage::Shared<resident::State<'d>>>, conn::Error> {
        consume::Error::check(total, self.source.len()).map_err(conn::Error::Consume)?;
        Ok(Frame::Borrowed {
            total: *self.consumed + total,
            consumed: self.consumed,
        })
    }
}
