use crate::body::{
    Contiguous, Segmented, flow,
    ingress::{Error, MAX_CHUNK_PAYLOAD_RANGES, Ranges, Shape},
};
use o3::{
    buffer::{resident, segments, storage},
    mem::Rejected,
};

pub trait Page<'d, C: flow::Buffer<'d>>: Default {
    fn next_shape(&mut self, ranges: &mut Ranges) -> Shape;
    fn record(&mut self, ranges: &mut Ranges, end: usize) -> Result<(), Error>;
    fn flush(
        &mut self,
        ranges: &mut Ranges,
        retained: &mut Option<segments::raw::Data<'d>>,
        current: C::Parts,
        page: storage::Owned,
    ) -> Result<C::Parts, Error>;
}

impl<'d> Page<'d, Segmented> for segments::raw::Partition {
    fn next_shape(&mut self, ranges: &mut Ranges) -> Shape {
        if self.count() == MAX_CHUNK_PAYLOAD_RANGES {
            self.clear(&mut ranges.0);
            return Shape::Flat;
        }
        Shape::Segmented
    }
    fn record(&mut self, ranges: &mut Ranges, end: usize) -> Result<(), Error> {
        self.try_push(end as u16, &mut ranges.0)
    }
    fn flush(
        &mut self,
        ranges: &mut Ranges,
        retained: &mut Option<segments::raw::Data<'d>>,
        _: (),
        page: storage::Owned,
    ) -> Result<(), Error> {
        let result = self.try_retain::<Error>(page.freeze());
        self.clear(&mut ranges.0);
        if let Some(source) = result? {
            segments::raw::Data::try_extend(retained, source).map_err(Rejected::discard)?;
        }
        Ok(())
    }
}

impl<'d> Page<'d, Contiguous> for u16 {
    fn next_shape(&mut self, _: &mut Ranges) -> Shape {
        if usize::from(*self) == MAX_CHUNK_PAYLOAD_RANGES {
            *self = 0;
            return Shape::Flat;
        }
        Shape::Segmented
    }
    fn record(&mut self, _: &mut Ranges, _: usize) -> Result<(), Error> {
        *self += 1;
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
        let next =
            <Contiguous as flow::Buffer<'d>>::add_parts(current, added).map_err(Error::Assembly)?;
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
