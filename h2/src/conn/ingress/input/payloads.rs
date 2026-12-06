use o3::buffer::{self, hold, resident, storage, write::consume};

use crate::conn::{
    self, event,
    ingress::input::{Frame, Source},
};

pub(crate) struct Borrowed<'a, 'd, R: hold::raw::Retain<'d>> {
    pub(super) source: &'a R,
    pub(super) budget: &'a resident::Budget<'d>,
    pub(super) bytes: &'a [u8],
    pub(super) offset: usize,
    pub(super) consumed: &'a mut usize,
    pub(super) payloads: &'a event::raw::Payloads<'d>,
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
        self.payloads.try_scoped(source, self.budget)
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
