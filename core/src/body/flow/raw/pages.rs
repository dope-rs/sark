use crate::body::{
    self, Page, admit,
    credit::{self, Balance},
    flow::{self, PushError},
    ingress::{self, Error, PAGE, PAGE_BYTES, Ranges, Shape},
};
use core::{
    mem::{align_of, size_of, take},
    num::NonZero,
    ptr,
};
use o3::{
    buffer::{
        segments, storage,
        write::{Fill, SpareExt as _},
    },
    mem::{Rejected, slot},
};
use sark_http::h1::chunk::Boundary;
use segments::assembly;

pub struct Pages<'d, C: flow::raw::Buffer<'d>, P> {
    pub(in crate::body) retained: Option<segments::raw::Data<'d>>,
    pub(in crate::body) parts: C::Parts,
    pub(in crate::body) staging: Option<storage::Owned>,
    pub(in crate::body) page_parts: P,
    segment_start: Option<u16>,
    shape: Shape,
}

impl<'d, C, P> flow::raw::Ingress<'d, C> for Pages<'d, C, P>
where
    C: flow::raw::Buffer<'d, Storage<(), ()> = Option<segments::raw::Data<'d>>>,
    P: Page<'d, C>,
{
    unsafe fn complete<'a>(
        mut source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> body::Transition<C::Completed<'a, (), ()>, slot::Occupied<'a, Self>, C::Error>
    where
        C: 'a,
        'd: 'a,
    {
        let parts = source.parts;
        let pointer = ptr::from_mut(source.get_mut());
        let field = unsafe { ptr::addr_of_mut!((*pointer).retained) };
        // SAFETY: the retained field belongs to this parent; the disjoint fields are retired below.
        let value = unsafe { C::complete::<(), (), _>(source, field, scan, &parts, len) }?;
        // SAFETY: completion transferred retained only, and the parent destructor is inactive.
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*pointer).staging));
            ptr::drop_in_place(ptr::addr_of_mut!((*pointer).page_parts));
        }
        Ok(value)
    }

    unsafe fn into_body<'a, B: admit::Extent>(
        mut source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> body::Projection<'d, C, slot::Occupied<'a, Self>> {
        if let Err(error) = track.try_storage(
            source
                .retained
                .as_ref()
                .map_or(0, |source| source.len().get()),
        ) {
            return Err(Rejected::new(source, error));
        }
        let ingress = source.get_mut();
        let source = ingress.retained.take();
        let parts = take(&mut ingress.parts);
        Ok(flow::raw::Receiver {
            source,
            length: body::Len(track.len()),
            scan,
            account: parts,
        })
    }

    fn retained_len(&self) -> usize {
        self.retained
            .as_ref()
            .map_or(0, |source| source.len().get())
            + self.staging_len()
    }

    fn audit_chunks(&self) -> usize {
        const { assert!(usize::BITS >= u32::BITS) };
        let retained = Self::amount(&self.retained, &self.parts)
            .chunks()
            .into_raw() as usize;
        retained + usize::from(self.staging.is_some())
    }

    fn start<'a>(
        slot: slot::Vacant<'a, Self>,
        ranges: &mut Ranges,
        shape: Shape,
    ) -> slot::Occupied<'a, Self> {
        let parts = C::Parts::default();
        let page = <P as Page<'d, C>>::start(ranges);
        slot.insert(Self {
            retained: None,
            parts,
            staging: None,
            page_parts: page,
            segment_start: None,
            shape,
        })
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn push_flat(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        body_len: NonZero<usize>,
    ) -> Result<(), Error> {
        let Ok(part) = storage::NonEmpty::try_new(part) else {
            return Ok(());
        };
        self.push_bytes(ranges, part, body_len.min(PAGE), &mut [])
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn push_segment(
        &mut self,
        ranges: &mut Ranges,
        part: storage::NonEmpty<&[u8]>,
        boundary: Boundary,
    ) -> Result<(), Error> {
        if self.segment_start.is_none()
            && <P as Page<'d, C>>::is_full(&self.page_parts, ranges)
            && let Shape::Segmented = self.shape
        {
            self.shape = Shape::Flat;
            self.page_parts = <P as Page<'d, C>>::start(ranges);
        }
        if let Shape::Flat = self.shape {
            return self.push_bytes(ranges, part, PAGE, &mut []);
        }
        let start = match self.segment_start.take() {
            Some(start) => start,
            None => self.staging_len() as u16,
        };
        let mut starts = [start];
        self.push_bytes(ranges, part, PAGE, &mut starts)?;
        let [start] = starts;
        match boundary {
            Boundary::End => {
                if let Some(page) = &self.staging {
                    <P as Page<'d, C>>::record(
                        &mut self.page_parts,
                        ranges,
                        start,
                        page.len() as u16,
                    )?;
                }
            }
            Boundary::More => self.segment_start = Some(start),
        }
        Ok(())
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn flush(&mut self, ranges: &mut Ranges) -> Result<(), Error> {
        let Some(page) = self.staging.take() else {
            return Ok(());
        };
        let next = <P as Page<'d, C>>::flush(
            &mut self.page_parts,
            ranges,
            &mut self.retained,
            self.parts,
            page,
        )?;
        self.parts = next;
        Ok(())
    }

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        receiver: &mut flow::raw::Receiver<'d, C, (), (), admit::Open, C::Parts, B>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: flow::raw::Buffer<'d>,
    {
        let source = self.retained.take();
        let parts = take(&mut self.parts);
        let next = receiver
            .length
            .try_advance(source.as_ref().map_or(0, |source| source.len().get()))
            .map_err(PushError::Body)?;
        let total = match C::add_parts(receiver.account, parts) {
            Ok(total) => total,
            Err(error) => return Err(PushError::Codec(Rejected::new(source, error))),
        };
        let amount = Self::amount(&source, &parts);
        <C as flow::raw::Buffer<'d>>::push(&mut receiver.source, &mut receiver.scan, source)
            .map_err(PushError::Codec)?;
        receiver.account = total;
        amount.reserved(event);
        next.commit();
        Ok(())
    }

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
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>> {
        let source = self.retained.take();
        let parts = take(&mut self.parts);
        let flow::raw::Receiver {
            length: track,
            account: credit,
            scan,
            source: codec,
        } = receiver.value;
        let next = track
            .try_advance(source.as_ref().map_or(0, |source| source.len().get()))
            .map_err(PushError::Body)?;
        let change = credit
            .reserve(ledger.amount(), Self::amount(&source, &parts), rmax, cmax)
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        Into::<credit::Amount>::into(change).reserved(event);
        D::push(codec, scan, source).map_err(PushError::Codec)?;
        next.commit();
        Ok(())
    }
}

impl<'d, C, P> Pages<'d, C, P>
where
    C: flow::raw::Buffer<'d, Storage<(), ()> = Option<segments::raw::Data<'d>>>,
    P: Page<'d, C>,
{
    fn amount(source: &Option<segments::raw::Data<'d>>, parts: &C::Parts) -> credit::Amount {
        match source {
            Some(data) => C::retained::<(), ()>(source, data.len().get(), parts),
            None => credit::Amount::default(),
        }
    }

    fn push_bytes<const N: usize>(
        &mut self,
        ranges: &mut Ranges,
        part: storage::NonEmpty<&[u8]>,
        capacity: NonZero<usize>,
        starts: &mut [u16; N],
    ) -> Result<(), Error> {
        let mut part = part.into_storage();
        loop {
            if let Fill::Full = self.try_fill(&mut part, capacity)? {
                if let [start] = starts.as_mut_slice() {
                    <P as Page<'d, C>>::record(
                        &mut self.page_parts,
                        ranges,
                        *start,
                        PAGE_BYTES as u16,
                    )?;
                    *start = 0;
                }
                // SAFETY: callers pass the original ranges from push_flat or push_segment.
                unsafe {
                    flow::raw::Ingress::flush(self, ranges)?;
                }
            }
            if part.is_empty() {
                return Ok(());
            }
        }
    }

    fn try_fill(&mut self, part: &mut &[u8], capacity: NonZero<usize>) -> Result<Fill, Error> {
        let page = match &mut self.staging {
            Some(page) => page,
            slot @ None => {
                slot.insert(storage::Owned::try_with(capacity.get()).map_err(Error::Storage)?)
            }
        };
        Ok(page.spare().drain(part))
    }

    fn staging_len(&self) -> usize {
        self.staging.as_ref().map_or(0, |page| page.len())
    }
}

const _: () = {
    assert!(size_of::<Shape>() == size_of::<bool>());
    assert!(align_of::<Shape>() == align_of::<bool>());
    assert!(PAGE_BYTES <= u16::MAX as usize);
    assert!(ingress::MAX_CHUNK_PAYLOAD_RANGES < u16::MAX as usize);
    assert!(size_of::<Ranges>() == size_of::<(Vec<(u16, u16)>, Option<u16>)>());
};
