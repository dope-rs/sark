use crate::body::{
    self, admit, credit,
    flow::{self, PushError},
    ingress::{Error, Ranges, Shape},
};
use core::{marker::PhantomData, num::NonZero, ptr};
use o3::{
    buffer::segments,
    mem::{Rejected, slot},
};
use sark_http::h1::chunk::Boundary;
use segments::assembly;

pub trait Ingress<'d, C: flow::raw::Buffer<'d>>: Sized {
    fn retained_len(&self) -> usize;
    fn audit_chunks(&self) -> usize;

    /// # Safety
    /// The parser completed and flushed this owner; len is its admitted logical body length.
    unsafe fn complete<'a>(
        source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a;

    fn start<'a>(
        slot: slot::raw::Vacant<'a, Self>,
        ranges: &mut Ranges,
        shape: Shape,
    ) -> slot::Occupied<'a, Self>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn push_flat(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        body_len: NonZero<usize>,
    ) -> Result<(), Error>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn push_segment(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        boundary: Boundary,
    ) -> Result<(), Error>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn flush(&mut self, ranges: &mut Ranges) -> Result<(), Error>;

    /// # Safety
    /// The issuing parser completed and flushed this exact owner before publication.
    unsafe fn into_body<'a, B: admit::Extent>(
        source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        flow::raw::Receiver<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, body::Error>,
    >;

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        receiver: &mut flow::raw::Receiver<'d, C, (), (), admit::Open, C::Parts, B>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: flow::raw::Buffer<'d>;

    fn push_to<
        D: flow::raw::Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Origin,
        E: credit::Evidence,
    >(
        &mut self,
        receiver: &mut credit::raw::Loan<
            &mut flow::raw::Receiver<'d, D, (), (), admit::Open, C::Credit, B>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>>;
}

impl<'d, C> Ingress<'d, C> for ()
where
    C: flow::raw::Buffer<'d, Storage<(), ()> = (), Credit = (), Parts = ()>,
{
    fn retained_len(&self) -> usize {
        0
    }
    fn audit_chunks(&self) -> usize {
        0
    }
    unsafe fn complete<'a>(
        mut source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a,
    {
        let value = ptr::from_mut(source.get_mut());
        // SAFETY: the complete unit owner contains exactly this unit storage.
        unsafe { C::complete::<(), (), _>(source, value, scan, &(), len) }
    }
    fn start<'a>(
        slot: slot::raw::Vacant<'a, Self>,
        _: &mut Ranges,
        _: Shape,
    ) -> slot::Occupied<'a, Self> {
        slot.insert(())
    }
    unsafe fn push_flat(
        &mut self,
        _: &mut Ranges,
        _: &[u8],
        _: NonZero<usize>,
    ) -> Result<(), Error> {
        Ok(())
    }
    unsafe fn push_segment(&mut self, _: &mut Ranges, _: &[u8], _: Boundary) -> Result<(), Error> {
        Ok(())
    }
    unsafe fn flush(&mut self, _: &mut Ranges) -> Result<(), Error> {
        Ok(())
    }

    unsafe fn into_body<'a, B: admit::Extent>(
        source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        flow::raw::Receiver<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, body::Error>,
    > {
        if let Err(error) = track.try_storage(0) {
            return Err(Rejected::new(source, error));
        }
        drop(source);
        Ok(flow::raw::Receiver {
            source: (),
            length: body::Len(track.len()),
            scan,
            account: (),
            marker: PhantomData,
        })
    }

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        _: &mut flow::raw::Receiver<'d, C, (), (), admit::Open, (), B>,
        _: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: flow::raw::Buffer<'d>,
    {
        Ok(())
    }

    fn push_to<
        D: flow::raw::Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Origin,
        E: credit::Evidence,
    >(
        &mut self,
        _: &mut credit::raw::Loan<
            &mut flow::raw::Receiver<'d, D, (), (), admit::Open, C::Credit, B>,
            O,
        >,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
        _: credit::Limits,
        _: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>> {
        Ok(())
    }
}
