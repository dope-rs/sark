use crate::body::{self, admit, flow};
use core::{marker::PhantomData, num::NonZero};
use o3::{buffer::segments, mem::Rejected};

/// Linear length proof coupled to its admission phase.
///
#[derive(Debug)]
#[repr(C)]
pub struct Track<P, B: admit::Extent = usize> {
    bound: B,
    kind: B::Kind,
    retention: admit::Retention,
    _phase: P,
    pub(super) len: usize,
}

impl<P, B: admit::Extent> AsRef<usize> for Track<P, B> {
    fn as_ref(&self) -> &usize {
        &self.len
    }
}

impl<P, B: admit::Extent> Track<P, B> {
    pub fn bound(&self) -> usize {
        self.bound.value()
    }

    pub const fn len(&self) -> usize {
        self.len
    }

    pub const fn retention(&self) -> admit::Retention {
        self.retention
    }

    pub(in crate::body) fn try_storage(&self, seen: usize) -> Result<(), body::Error> {
        let valid = match self.retention() {
            admit::Retention::Discarded => seen == 0,
            admit::Retention::Retained => seen == self.len(),
        };
        if valid {
            Ok(())
        } else {
            Err(body::Error::SegmentMismatch)
        }
    }

    pub(in crate::body) fn try_check(&self) -> Result<(), body::Error> {
        if B::is_exact(self.kind) && self.len != self.bound() {
            return Err(body::Error::LengthMismatch {
                actual: self.len,
                declared: self.bound(),
            });
        }
        Ok(())
    }

    fn try_next(&self, added: usize) -> Result<usize, body::Error> {
        let next = self.len.checked_add(added).ok_or(body::Error::Overflow {
            current: self.len,
            added,
        })?;
        if next > self.bound() {
            return Err(if B::is_exact(self.kind) {
                body::Error::LengthMismatch {
                    actual: next,
                    declared: self.bound(),
                }
            } else {
                body::Error::TooLarge {
                    actual: next,
                    limit: self.bound(),
                }
            });
        }
        Ok(next)
    }
}

impl<B: admit::Extent> Track<admit::Open, B> {
    pub fn new(bound: admit::Bound<B>, mode: admit::Retention) -> Self {
        Self {
            bound: bound.value,
            kind: bound.kind,
            retention: mode,
            _phase: admit::Open,
            len: 0,
        }
    }

    pub(super) fn try_admit(
        mut self,
        len: usize,
    ) -> Result<Track<admit::Finished, B>, body::Error> {
        self.len = self.try_next(len)?;
        self.try_complete()
    }

    pub(super) fn try_complete(self) -> Result<Track<admit::Finished, B>, body::Error> {
        self.try_check()?;
        Ok(Track {
            bound: self.bound,
            kind: self.kind,
            retention: self.retention,
            _phase: admit::Finished,
            len: self.len,
        })
    }

    pub fn advance(&mut self, added: usize) -> Result<(), body::Error> {
        self.try_advance(added)?.commit();
        Ok(())
    }

    pub(in crate::body) fn try_advance(
        &mut self,
        added: usize,
    ) -> Result<admit::Advance<'_, admit::Open, B>, body::Error> {
        let next = self.try_next(added)?;
        Ok(admit::Advance { track: self, next })
    }

    pub(in crate::body) fn try_exact(&mut self, len: usize) -> Result<(), body::Error> {
        match self.retention() {
            admit::Retention::Retained if self.len != len => Err(body::Error::SegmentMismatch),
            admit::Retention::Retained => Ok(()),
            admit::Retention::Discarded => {
                let added = len
                    .checked_sub(self.len)
                    .ok_or(body::Error::SegmentMismatch)?;
                self.try_advance(added)?.commit();
                Ok(())
            }
        }
    }
}

impl Track<admit::Open, NonZero<usize>> {
    pub const fn declared(&self) -> NonZero<usize> {
        self.bound
    }
}

impl Track<admit::Finished, NonZero<usize>> {
    pub fn fixed(bound: &admit::Bound<NonZero<usize>>, mode: admit::Retention) -> Self {
        Self {
            bound: bound.value,
            kind: bound.kind,
            retention: mode,
            _phase: admit::Finished,
            len: bound.value.get(),
        }
    }
}

const _: () = {
    use core::mem::size_of;
    assert!(size_of::<Track<admit::Open>>() == 3 * size_of::<usize>());
    assert!(size_of::<Track<admit::Finished>>() == 3 * size_of::<usize>());
    assert!(size_of::<Option<Track<admit::Open>>>() == size_of::<Track<admit::Open>>());
    assert!(size_of::<Option<Track<admit::Finished>>>() == size_of::<Track<admit::Finished>>());
};

impl<B: admit::Extent> Track<admit::Finished, B> {
    pub fn try_body<'d, C: flow::raw::Buffer<'d>, I: Copy, R: Copy>(
        self,
        source: segments::raw::Data<'d, I, R>,
    ) -> Result<
        flow::raw::Receiver<'d, C, I, R, admit::Buffered, C::Parts>,
        Rejected<(Self, segments::raw::Data<'d, I, R>), body::Error>,
    > {
        let len = self.len();
        if let Err(error) = self.try_storage(source.len().get()) {
            return Err(Rejected::new((self, source), error));
        }
        let mut account = C::Parts::default();
        Ok(flow::raw::Receiver {
            source: C::from_source(source, &mut account),
            length: body::Len(len),
            scan: C::Scan::default(),
            account,
            marker: PhantomData,
        })
    }

    pub fn try_empty<'d, C: flow::raw::Buffer<'d>, I: Copy, R: Copy>(
        self,
        scan: C::Scan,
    ) -> Result<
        flow::raw::Receiver<'d, C, I, R, admit::Buffered, C::Parts>,
        Rejected<Self, body::Error>,
    > {
        if let Err(error) = self.try_storage(0) {
            return Err(Rejected::new(self, error));
        }
        Ok(flow::raw::Receiver {
            source: Default::default(),
            length: body::Len(self.len()),
            scan,
            account: C::Parts::default(),
            marker: PhantomData,
        })
    }
}
