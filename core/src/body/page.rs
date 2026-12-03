use crate::body::{
    Contiguous, Segmented, flow,
    ingress::{Error, MAX_CHUNK_PAYLOAD_RANGES, Ranges},
};
use o3::{
    buffer::{resident, segments, storage},
    mem::Rejected,
};

pub trait Page<'d, C: flow::raw::Buffer<'d>>: Sized {
    fn start(ranges: &mut Ranges) -> Self;
    fn is_full(&self, ranges: &Ranges) -> bool;
    fn record(&mut self, ranges: &mut Ranges, start: u16, end: u16) -> Result<(), Error>;
    fn flush(
        &mut self,
        ranges: &mut Ranges,
        retained: &mut Option<segments::raw::Data<'d>>,
        current: C::Parts,
        page: storage::Owned,
    ) -> Result<C::Parts, Error>;
}

impl<'d> Page<'d, Segmented> for () {
    fn start(ranges: &mut Ranges) {
        ranges.clear();
    }
    fn is_full(&self, ranges: &Ranges) -> bool {
        ranges.len() == MAX_CHUNK_PAYLOAD_RANGES
    }
    fn record(&mut self, ranges: &mut Ranges, start: u16, end: u16) -> Result<(), Error> {
        ranges.push(start, end)
    }
    fn flush(
        &mut self,
        ranges: &mut Ranges,
        retained: &mut Option<segments::raw::Data<'d>>,
        _: (),
        page: storage::Owned,
    ) -> Result<(), Error> {
        ranges.flush(page.freeze(), retained)
    }
}

impl<'d> Page<'d, Contiguous> for u16 {
    fn start(_: &mut Ranges) -> Self {
        0
    }
    fn is_full(&self, _: &Ranges) -> bool {
        usize::from(*self) == MAX_CHUNK_PAYLOAD_RANGES
    }
    fn record(&mut self, _: &mut Ranges, start: u16, end: u16) -> Result<(), Error> {
        if start != end {
            *self += 1;
        }
        Ok(())
    }
    fn flush(
        &mut self,
        _: &mut Ranges,
        retained: &mut Option<segments::raw::Data<'d>>,
        current: segments::Count,
        page: storage::Owned,
    ) -> Result<segments::Count, Error> {
        let added = segments::Count::new(u32::from(*self).max(1));
        let next = <Contiguous as flow::raw::Buffer<'d>>::add_parts(current, added)
            .map_err(Error::Assembly)?;
        let page = page.freeze();
        *self = 0;
        if let Some(source) =
            segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(page))
        {
            segments::raw::Data::try_extend(retained, source).map_err(Rejected::discard)?;
        }
        Ok(next)
    }
}
