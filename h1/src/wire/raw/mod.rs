use std::{borrow::Borrow, mem, num::NonZero};

use o3::{
    buffer::{
        bytes::window::Snapshot,
        segments,
        storage::{self, range},
        write::Sink as _,
    },
    mem::slot,
};
use sark_core::body::{
    Intake, flow,
    ingress::{self, Ranges, Shape},
};
use sark_core::{
    request::{self, Read, Values, Wire, frame::proof},
    route,
};
use sark_http::{
    field::head::{Flags, MAX_HEADER_LINE_BYTES},
    h1::{
        chunk::{self, Boundary},
        field::{self, syntax},
        head::{
            self,
            line::{Parts, Request},
        },
    },
    request::Layout,
};

use crate::{
    View,
    wire::{
        Failure, InputError,
        body::{Complete, Decode, Payload},
        head::Header,
        recv,
    },
};

mod seal;
pub(in crate::wire::raw) use seal::Seal;

pub(crate) struct Borrowed<'frame> {
    source: &'frame Chunked,
}

impl<'frame> Borrowed<'frame> {
    pub(crate) fn len(&self) -> usize {
        self.source.decoder.body_bytes()
    }

    pub(crate) fn into_ranges(self) -> &'frame [(u32, u32)] {
        &self.source.ranges
    }
}

pub struct Chunked {
    decoder: chunk::Framer,
    ranges: Vec<(u32, u32)>,
    boundary: Boundary,
}

#[derive(Clone, Copy)]
pub enum Flow {
    Borrowed,
    Streamed,
}

impl Default for Chunked {
    fn default() -> Self {
        Self {
            decoder: chunk::Framer::new(),
            ranges: Vec::new(),
            boundary: Boundary::End,
        }
    }
}

impl Chunked {
    /// # Safety
    /// Pages is vacant in the issuing request root; ranges is its unchanged companion.
    /// Ok leaves pages initialized; Err leaves it vacant.
    pub unsafe fn decode<'d, C: flow::raw::Codec<'d>>(
        &mut self,
        input: crate::View<'_>,
        head: usize,
        max: usize,
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut mem::MaybeUninit<<C::Buffer as flow::raw::Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Result<Option<(usize, Flow)>, Decode> {
        let Some(suffix) = input.as_slice().get(head..) else {
            return Err(Decode::Framing);
        };
        self.decoder = chunk::Framer::new();
        self.boundary = Boundary::End;
        self.ranges.clear();
        if <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Retain {
            let cap = max.min(crate::MAX_CHUNK_PAYLOAD_RANGES);
            if self.ranges.capacity() < cap {
                self.ranges
                    .try_reserve_exact(cap)
                    .map_err(Decode::Reserve)?;
            }
        }
        let mut pages = flow::raw::Ingress::<'d, C::Buffer>::start(
            slot::raw::Vacant::new(pages),
            ranges,
            Shape::Segmented,
        );
        // SAFETY: drive receives this initialized owner and its unchanged ranges.
        let result =
            unsafe { self.drive::<C, true>(input, suffix, limits, scan, pages.get_mut(), ranges) }?;
        drop(pages.into_uninit());
        Ok(result)
    }

    unsafe fn drive<'d, C: flow::raw::Codec<'d>, const FIRST: bool>(
        &mut self,
        input: crate::View<'_>,
        mut suffix: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<(usize, Flow)>, Decode> {
        let req = input.as_slice();
        let mut flow = if FIRST {
            Flow::Borrowed
        } else {
            Flow::Streamed
        };
        if <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Discard {
            let scanned = match self.decoder.scan(suffix, limits) {
                Ok(scanned) => scanned,
                Err(error) => return Err(Decode::Wire(error)),
            };
            if !scanned.is_complete() {
                return Ok(None);
            }
            let end = req.len() - suffix.len() + scanned.into_slice().len();
            return Ok(Some((end, flow)));
        }
        let consumed = loop {
            let event = match self.decoder.decode(suffix, limits, usize::MAX) {
                Ok(event) => event,
                Err(error) => return Err(Decode::Wire(error)),
            };
            let used = match &event {
                chunk::Fragment::More(consumed) => *consumed,
                chunk::Fragment::Trailer(consumed)
                | chunk::Fragment::Data { consumed, .. }
                | chunk::Fragment::Complete { consumed, .. } => consumed.get(),
            };
            let Some(rest) = suffix.get(used..) else {
                return Err(Decode::Framing);
            };
            suffix = rest;
            let end = req.len() - suffix.len();
            match event {
                chunk::Fragment::More(_) | chunk::Fragment::Trailer(_) => {
                    if let Flow::Borrowed = flow {
                        // SAFETY: promotion uses this drive's original pair.
                        unsafe {
                            self.promote::<C>(input, pages, ranges)?;
                        }
                    }
                    return Ok(None);
                }
                chunk::Fragment::Data {
                    bytes, boundary, ..
                } => {
                    if bytes.is_empty() {
                        continue;
                    }
                    if <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Scan {
                        <C::Buffer as flow::raw::Buffer<'d>>::scan(scan, bytes);
                    } else if let Flow::Streamed = flow {
                        // SAFETY: both storage fields belong to the current request.
                        unsafe {
                            flow::raw::Ingress::<'d, C::Buffer>::push_segment(
                                pages, ranges, bytes, boundary,
                            )?;
                        }
                    } else if self.ranges.len() == crate::MAX_CHUNK_PAYLOAD_RANGES {
                        // SAFETY: promotion uses this drive's original pair.
                        unsafe {
                            self.promote::<C>(input, pages, ranges)?;
                        }
                        flow = Flow::Streamed;
                        // SAFETY: both storage fields belong to the current request.
                        unsafe {
                            flow::raw::Ingress::<'d, C::Buffer>::push_segment(
                                pages, ranges, bytes, boundary,
                            )?;
                        }
                    } else {
                        self.push_range(end - bytes.len(), end, boundary)?;
                    }
                }
                chunk::Fragment::Complete { .. } => break end,
            }
        };
        Ok(Some((consumed, flow)))
    }

    /// # Safety
    /// Pages and ranges retain the association established by decode.
    pub unsafe fn resume<'d, C: flow::raw::Codec<'d>>(
        &mut self,
        wire: &[u8],
        limits: &chunk::Limit,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, Decode> {
        // SAFETY: the caller preserves the same pending root between turns.
        let frame = unsafe {
            self.drive::<C, false>(
                crate::View::Borrowed(wire),
                wire,
                limits,
                scan,
                pages,
                ranges,
            )?
        };
        match frame {
            Some((consumed, _)) => Ok(Some(Complete {
                consumed,
                body_len: self.decoder.body_bytes(),
            })),
            None => Ok(None),
        }
    }

    /// # Safety
    /// Decode completed with this flow and the unchanged pages/ranges pair.
    pub(crate) unsafe fn payload<'ranges, 'pages, 'd, C: flow::raw::Codec<'d>>(
        &'ranges self,
        flow: Flow,
        mut pages: slot::Occupied<'pages, <C::Buffer as flow::raw::Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Result<Payload<'ranges, 'pages, 'd, C>, Decode> {
        Ok(match (<C::Buffer as flow::raw::Buffer<'d>>::INTAKE, flow) {
            (Intake::Retain, Flow::Borrowed) => {
                drop(pages);
                Payload::Chunked(Borrowed { source: self })
            }
            (Intake::Retain, Flow::Streamed) => {
                unsafe {
                    flow::raw::Ingress::<'d, C::Buffer>::flush(pages.get_mut(), ranges)?;
                }
                Payload::Streamed(pages)
            }
            (Intake::Discard | Intake::Scan, _) => {
                drop(pages);
                Payload::Discarded(self.decoder.body_bytes())
            }
        })
    }

    unsafe fn promote<'d, C: flow::raw::Codec<'d>>(
        &mut self,
        input: crate::View<'_>,
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<(), Decode> {
        if <C::Buffer as flow::raw::Buffer<'d>>::INTAKE == Intake::Retain {
            let req = input.as_slice();
            let count = self.ranges.len();
            for (index, &(start, end)) in self.ranges.iter().enumerate() {
                // SAFETY: Framer produced these ranges from this same input;
                // only the first drive promotes before returning.
                let part = unsafe { req.get_unchecked(start as usize..end as usize) };
                let boundary = if index + 1 == count {
                    self.boundary
                } else {
                    Boundary::End
                };
                // SAFETY: this is the issuing root's original pair.
                unsafe {
                    flow::raw::Ingress::<'d, C::Buffer>::push_segment(
                        pages, ranges, part, boundary,
                    )?;
                }
            }
            self.ranges.clear();
        }
        Ok(())
    }

    fn push_range(&mut self, start: usize, end: usize, boundary: Boundary) -> Result<(), Decode> {
        let maximum = u32::MAX as usize;
        if start > maximum || end > maximum {
            return Err(Decode::Range {
                start,
                end,
                maximum,
            });
        }
        let start = start as u32;
        let end = end as u32;
        if let Some(last) = self.ranges.last_mut()
            && last.1 == start
        {
            last.1 = end;
        } else {
            self.ranges.push((start, end));
        }
        self.boundary = boundary;
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Flow>() == 1);
    assert!(mem::size_of::<Borrowed<'static>>() == mem::size_of::<usize>());
};

pub struct Fixed {
    left: NonZero<usize>,
}

impl Fixed {
    /// # Safety
    /// Pages is vacant in the issuing request root; ranges is its unchanged companion.
    /// Ok leaves pages initialized; Err leaves it vacant.
    pub unsafe fn begin<'d, C: flow::raw::Codec<'d>>(
        bytes: &[u8],
        declared: NonZero<usize>,
        left: NonZero<usize>,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut mem::MaybeUninit<<C::Buffer as flow::raw::Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Result<Self, ingress::Error> {
        let mut pages = flow::raw::Ingress::<'d, C::Buffer>::start(
            slot::raw::Vacant::new(pages),
            ranges,
            Shape::Flat,
        );
        match <C::Buffer as flow::raw::Buffer<'d>>::INTAKE {
            Intake::Discard => {}
            Intake::Scan => <C::Buffer as flow::raw::Buffer<'d>>::scan(scan, bytes),
            Intake::Retain => {
                // SAFETY: the caller owns the unchanged request-root pair.
                unsafe {
                    flow::raw::Ingress::<'d, C::Buffer>::push_flat(
                        pages.get_mut(),
                        ranges,
                        bytes,
                        declared,
                    )?;
                }
            }
        }
        drop(pages.into_uninit());
        Ok(Self { left })
    }

    /// # Safety
    /// Pages and ranges retain the association established by begin.
    pub unsafe fn resume<'d, C: flow::raw::Codec<'d>>(
        &mut self,
        wire: &[u8],
        declared: NonZero<usize>,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, ingress::Error> {
        let data = match wire.get(..self.left.get()) {
            Some(data) => data,
            None => wire,
        };
        match <C::Buffer as flow::raw::Buffer<'d>>::INTAKE {
            Intake::Discard => {}
            Intake::Scan => <C::Buffer as flow::raw::Buffer<'d>>::scan(scan, data),
            Intake::Retain => {
                // SAFETY: the original root keeps both fields exclusively borrowed.
                unsafe {
                    flow::raw::Ingress::<'d, C::Buffer>::push_flat(pages, ranges, data, declared)?;
                }
            }
        }
        if let Some(left) = NonZero::new(self.left.get() - data.len()) {
            self.left = left;
            return Ok(None);
        }
        Ok(Some(Complete {
            consumed: data.len(),
            body_len: declared.get(),
        }))
    }
}

const _: () = {
    assert!(mem::size_of::<Fixed>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Fixed>() == mem::align_of::<usize>());
    assert!(!mem::needs_drop::<Fixed>());
};

trait Line {
    fn retained(&self) -> (usize, usize);
}

impl Line for Request<recv::Buffer> {
    fn retained(&self) -> (usize, usize) {
        (self.as_ref().len(), 1)
    }
}

impl Line for Parts {
    fn retained(&self) -> (usize, usize) {
        (0, 0)
    }
}

pub trait Storage<R: route::Schema, L>: Seal<L> + Read<R> {
    const CAPTURE_WIRE: bool;

    type Source: Borrow<Parts>
        + Borrow<L>
        + From<Request<recv::Buffer>>
        + for<'a, 'b, 'p> TryFrom<
            (&'a Request<&'b [u8], &'p Parts>, NonZero<usize>),
            Error = Self::CaptureError,
        >;
    type Token: Default;
    type CaptureError: Into<storage::AllocError>;
    type Owner;

    fn append<'a>(
        source: &mut <Self as Storage<R, L>>::Source,
        input: &'a [u8],
    ) -> Result<&'a [u8], storage::AllocError>;

    fn field<'a, E>(
        source: &'a <Self as Storage<R, L>>::Source,
        token: &'a mut Self::Token,
        input: &'a [u8],
        base: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, E>>;

    fn pending<E>(
        token: &mut Self::Token,
        input: &[u8],
        base: usize,
        start: usize,
    ) -> Result<(), head::Error<R::Error, E>>;

    fn resume<A: head::Admission, const NEGOTIATE: bool>(
        header: &mut Header<
            <Self as Storage<R, L>>::Source,
            Self::Token,
            R::RawHeaders,
            A,
            R::RawParams,
            Flags,
        >,
        input: &[u8],
        base: usize,
    ) -> Result<Option<field::End>, head::Error<R::Error, A::Error>> {
        let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
        let prefix = &input[..input.len().min(maximum.saturating_sub(base))];
        let prefix = Self::append(&mut header.source, prefix).map_err(head::Error::Storage)?;
        loop {
            let offset = header.cursor.next() - base;
            let unread = match prefix.get(offset..) {
                Some(bytes) => bytes,
                None => &[],
            };
            match header.cursor.read(unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
                    let wire = Self::field::<A::Error>(
                        &header.source,
                        &mut header.token,
                        prefix,
                        base,
                        &line,
                    )?;
                    let entry = line.bind(wire).map_err(head::Error::Syntax)?;
                    field::apply::<R, A, NEGOTIATE>(
                        &mut header.raw,
                        &mut header.admission,
                        &mut header.canonical,
                        &mut header.flags,
                        entry,
                        Borrow::<Parts>::borrow(&header.source).version(),
                    )?;
                }
                field::Progress::More => {
                    if input.len() > prefix.len() {
                        return Err(head::Error::Length {
                            len: base.saturating_add(input.len()),
                        });
                    }
                    Self::pending::<A::Error>(
                        &mut header.token,
                        prefix,
                        base,
                        header.cursor.field_start(),
                    )?;
                    return Ok(None);
                }
                field::Progress::End(end) => return Ok(Some(end)),
            }
        }
    }

    fn retained(source: &<Self as Storage<R, L>>::Source, token: &Self::Token) -> (usize, usize);
    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(Self::Owner, Option<segments::raw::Data<'d>>), Failure>;

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<Self::Owner, Failure>;

    /// # Safety
    /// Layout and fields must describe the exact retained wire owner.
    unsafe fn owned(
        owner: Self::Owner,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure>;
}

impl<R: route::Schema, L: Line> Storage<R, L> for Wire
where
    Request<recv::Buffer>: Borrow<L>,
{
    const CAPTURE_WIRE: bool = true;

    type Source = Request<recv::Buffer>;
    type Token = ();
    type CaptureError = storage::AllocError;
    type Owner = storage::Shared;

    fn append<'a>(
        source: &mut Request<recv::Buffer>,
        input: &'a [u8],
    ) -> Result<&'a [u8], storage::AllocError> {
        let prefix = match head::through_end(source.as_ref(), input) {
            Some(prefix) => prefix,
            None => input,
        };
        source.write_slice(prefix)?;
        Ok(prefix)
    }

    fn field<'a, E>(
        source: &'a Request<recv::Buffer>,
        _: &'a mut (),
        _: &'a [u8],
        _: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, E>> {
        source
            .as_ref()
            .get(line.start()..line.wire_end())
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))
    }

    fn pending<E>(
        _: &mut (),
        _: &[u8],
        _: usize,
        _: usize,
    ) -> Result<(), head::Error<R::Error, E>> {
        Ok(())
    }

    fn retained(source: &Request<recv::Buffer>, _: &()) -> (usize, usize) {
        (source.as_ref().len(), 1)
    }

    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(storage::Shared, Option<segments::raw::Data<'d>>), Failure> {
        use o3::buffer::{raw::Segment, resident, segments};
        let hold = input.try_retain_prefix(consumed).map_err(Failure::Input)?;
        let (head, tail) = Segment::try_split(hold, start)
            .map_err(|(error, _)| Failure::Bind(request::BindError::Retain(error)))?;
        let body = match tail {
            Some(tail) => {
                segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(tail))
            }
            None => None,
        };
        Ok((head, body))
    }

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<storage::Shared, Failure> {
        let range = 0..len.get() as usize;
        match source.try_get(range.clone()) {
            Ok(Some(owner)) => Ok(owner),
            Ok(None) => Err(Failure::Input(InputError::Range(range::Error::new(
                range,
                source.len(),
            )))),
            Err(error) => Err(Failure::Input(InputError::Share(error))),
        }
    }

    unsafe fn owned(
        owner: storage::Shared,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure> {
        // SAFETY: the caller transferred the unchanged admitted head owner.
        unsafe { request::raw::Parsed::try_bind(owner, layout, params, raw) }
            .map_err(|rejected| Failure::Bind(rejected.discard()))
    }
}

impl<R, L, T, E> Storage<R, L> for Values<T>
where
    E: Into<storage::AllocError>,
    R: route::Schema<Frame = proof::Maybe, RawParams = ()>,
    T: From<R::RawHeaders> + Copy,
    L: Line + Borrow<Parts> + From<Request<recv::Buffer>>,
    for<'a, 'b, 'p> L: TryFrom<(&'a Request<&'b [u8], &'p Parts>, NonZero<usize>), Error = E>,
{
    const CAPTURE_WIRE: bool = false;

    type Source = L;
    type Token = Snapshot<{ MAX_HEADER_LINE_BYTES + 2 }>;
    type CaptureError = E;
    type Owner = ();

    fn append<'a>(_: &mut L, input: &'a [u8]) -> Result<&'a [u8], storage::AllocError> {
        Ok(input)
    }

    fn field<'a, A>(
        _: &'a L,
        token: &'a mut Self::Token,
        input: &'a [u8],
        base: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, A>> {
        let end = line
            .wire_end()
            .checked_sub(base)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        if line.start() < base {
            let suffix = input
                .get(..end)
                .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
            token.write_slice(suffix).map_err(head::Error::Storage)?;
            Ok(<Self::Token as AsRef<[u8]>>::as_ref(token))
        } else {
            token.clear();
            let start = line.start() - base;
            input
                .get(start..end)
                .ok_or(head::Error::Syntax(syntax::Error::Invalid))
        }
    }

    fn pending<A>(
        token: &mut Self::Token,
        input: &[u8],
        base: usize,
        start: usize,
    ) -> Result<(), head::Error<R::Error, A>> {
        let offset = if start >= base {
            token.clear();
            start - base
        } else {
            0
        };
        let suffix = input
            .get(offset..)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        token.write_slice(suffix).map_err(head::Error::Storage)
    }

    fn retained(source: &L, token: &Self::Token) -> (usize, usize) {
        let (bytes, chunks) = Line::retained(source);
        let pending = token.as_ref().len();
        (bytes + pending, chunks + usize::from(pending != 0))
    }

    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<((), Option<segments::raw::Data<'d>>), Failure> {
        use o3::buffer::{resident, segments};
        let body = input
            .try_get(start..consumed)
            .map_err(|error| Failure::Input(InputError::Range(error)))?
            .try_retain()
            .map_err(Failure::Input)?;
        let body = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(body));
        Ok(((), body))
    }

    fn shared(_: &storage::Shared, _: NonZero<u32>) -> Result<(), Failure> {
        Ok(())
    }

    unsafe fn owned(_: (), _: Layout, _: (), raw: R::RawHeaders) -> Result<T, Failure> {
        Ok(T::from(raw))
    }
}
