use crate::body::ingress::Boundary;
use crate::body::{
    self, admit, credit,
    flow::{self, PushError},
    ingress::{Error, Ranges, Shape},
};
use core::{borrow::BorrowMut, num::NonZero};
use o3::{
    buffer::{
        segments::{Count, assembly},
        storage,
    },
    mem::{Rejected, slot},
};

pub trait Ingress<'d, C: flow::Buffer<'d>>: Sized {
    type Completed<'a>: BorrowMut<C::Output<(), ()>>
    where
        Self: 'a;
    fn retained_len(&self) -> usize;
    fn audit_chunks(&self) -> usize;

    fn complete<'a>(
        source: flow::Flushed<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> flow::Transition<Self::Completed<'a>, flow::Flushed<'a, Self>, C::Error>;

    fn start<G>(slot: slot::Vacant<'_, Self, G>, shape: Shape) -> slot::Occupied<'_, Self, G>;

    fn push_flat(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        body_len: NonZero<usize>,
    ) -> Result<(), Error>;

    fn push_segment(
        &mut self,
        ranges: &mut Ranges,
        part: storage::NonEmpty<&[u8]>,
        boundary: Boundary,
    ) -> Result<(), Error>;

    fn flush(&mut self, ranges: &mut Ranges) -> Result<(), Error>;

    fn into_body<'a, B: admit::Extent>(
        source: flow::Flushed<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> body::Projection<'d, C, flow::Flushed<'a, Self>>;

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        receiver: &mut flow::Receiver<'d, C, (), (), admit::Open, C::Parts, B>,
        event: &mut E,
    ) -> Result<(), PushError<flow::Segments<'d>, assembly::Error>>
    where
        C: flow::Buffer<'d>;

    fn push_to<
        D: flow::Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Domain,
        E: credit::Evidence,
    >(
        &mut self,
        receiver: &mut flow::Loan<'_, 'd, D, (), (), admit::Open, O, B>,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: <O::Total as credit::Balance>::Ceiling,
    ) -> Result<(), PushError<flow::Segments<'d>, D::PushError>>;
}

impl<'d, C> Ingress<'d, C> for ()
where
    C: flow::Buffer<'d, Storage<(), ()> = (), Credit = (), Parts = ()>,
{
    type Completed<'a> = C::Completed<(), (), flow::Flushed<'a, Self>>;

    fn retained_len(&self) -> usize {
        0
    }
    fn audit_chunks(&self) -> usize {
        0
    }
    fn complete<'a>(
        source: flow::Flushed<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> flow::Transition<Self::Completed<'a>, flow::Flushed<'a, Self>, C::Error> {
        C::complete::<(), (), _>(source, scan, &Count::EMPTY, len)
    }
    fn start<G>(slot: slot::Vacant<'_, Self, G>, _: Shape) -> slot::Occupied<'_, Self, G> {
        slot.insert(())
    }
    fn push_flat(&mut self, _: &mut Ranges, _: &[u8], _: NonZero<usize>) -> Result<(), Error> {
        Ok(())
    }
    fn push_segment(
        &mut self,
        _: &mut Ranges,
        _: storage::NonEmpty<&[u8]>,
        _: Boundary,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn flush(&mut self, _: &mut Ranges) -> Result<(), Error> {
        Ok(())
    }

    fn into_body<'a, B: admit::Extent>(
        source: flow::Flushed<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> body::Projection<'d, C, flow::Flushed<'a, Self>> {
        if let Err(error) = track.try_storage(0) {
            return Err(Rejected::new(source, error));
        }
        drop(source);
        Ok(flow::Receiver {
            source: (),
            length: body::Len(track.len()),
            scan,
            account: (),
        })
    }

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        _: &mut flow::Receiver<'d, C, (), (), admit::Open, (), B>,
        _: &mut E,
    ) -> Result<(), PushError<flow::Segments<'d>, assembly::Error>>
    where
        C: flow::Buffer<'d>,
    {
        Ok(())
    }

    fn push_to<
        D: flow::Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Domain,
        E: credit::Evidence,
    >(
        &mut self,
        _: &mut flow::Loan<'_, 'd, D, (), (), admit::Open, O, B>,
        _: &mut credit::Ledger<'_, O>,
        _: &mut E,
        _: credit::Limits,
        _: <O::Total as credit::Balance>::Ceiling,
    ) -> Result<(), PushError<flow::Segments<'d>, D::PushError>> {
        Ok(())
    }
}
