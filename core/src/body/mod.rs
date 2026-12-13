use crate::http::{field::text, payload::response};
use core::num::NonZero;
use core::ops::Range;

use o3::buffer::{self, hold, resident, segments, storage};
use o3::mem::{Rejected, slot};

pub mod admit;
pub mod credit;
pub mod flow;
pub mod ingress;
mod page;
mod seal;

type Buffered<'d, C, I = (), R = ()> =
    flow::Receiver<'d, C, I, R, admit::Buffered, <C as flow::Buffer<'d>>::Parts>;
type Transition<T, O, E = Error> = Result<T, Rejected<O, E>>;
type Projection<'d, C, O, I = (), R = ()> = Transition<Buffered<'d, C, I, R>, O>;

pub(in crate::body) use page::Page;
pub(in crate::body) use seal::Seal;

pub const DEFAULT_MAX_REQUEST_CHUNKS: usize = 4 * 1024;
pub const DEFAULT_MAX_CONNECTION_CHUNKS: usize = 16 * 1024;
pub const DEFAULT_BUILD_STEP_BUDGET: NonZero<usize> =
    NonZero::<usize>::MIN.saturating_add(4 * 1024 - 1);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Intake {
    Discard,
    Scan,
    Retain,
}

impl Intake {
    pub const fn retention(self) -> admit::Retention {
        match self {
            Self::Discard | Self::Scan => admit::Retention::Discarded,
            Self::Retain => admit::Retention::Retained,
        }
    }
}

pub enum Contiguous {}
pub enum Segmented {}

#[derive(Clone, Copy, Debug)]
pub struct AsciiU64 {
    value: Result<u64, text::IntError>,
}

impl Default for AsciiU64 {
    fn default() -> Self {
        Self {
            value: Err(text::IntError::Empty),
        }
    }
}

impl From<AsciiU64> for Result<u64, text::IntError> {
    fn from(value: AsciiU64) -> Self {
        value.value
    }
}

pub trait Release: Sized {
    fn amount(&self) -> credit::Amount;
}

impl<T: Copy, P, H, B: Release> Release for slot::Product<T, P, H, B> {
    fn amount(&self) -> credit::Amount {
        self.body.amount()
    }
}

pub trait Policy<'d, Ranges: Copy + 'd>: response::Body<'d, Ranges> {
    type Part: AsRef<[u8]> + response::Body<'d, Ranges>;

    fn count(&self) -> segments::Count;
    fn segment(&self, index: usize) -> Option<&[u8]>;
    fn project(self, index: usize, range: Range<usize>) -> Option<Self::Part>;
}

impl<'a, 'd, I: Copy, R: Copy + 'd> Policy<'d, R>
    for &'a mut Option<segments::raw::Data<'d, I, R>>
{
    type Part = segments::raw::View<'a, 'd, R>;

    fn count(&self) -> segments::Count {
        match (**self).as_ref() {
            Some(source) => segments::Count::new(source.count().get()),
            None => segments::Count::EMPTY,
        }
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        (**self).as_ref()?.into_iter().nth(index)
    }
    fn project(self, index: usize, range: Range<usize>) -> Option<Self::Part> {
        segments::raw::View::new(self.as_mut()?, index)?.project(range)
    }
}

impl<'frame, 'd, Ranges: Copy + 'd> Policy<'d, Ranges> for &mut &'frame [u8] {
    type Part = &'frame [u8];

    fn count(&self) -> segments::Count {
        segments::Count::new(u32::from(!self.is_empty()))
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        (index == 0 && !self.is_empty()).then_some(**self)
    }
    fn project(self, index: usize, range: Range<usize>) -> Option<Self::Part> {
        if index != 0 || self.is_empty() {
            return None;
        }
        (**self).get(range)
    }
}

impl<'a, 'd, N: buffer::raw::Length, Ranges: Copy + 'd> Policy<'d, Ranges>
    for &'a mut hold::raw::Set<'_, &[u8], N>
{
    type Part = &'a [u8];

    fn count(&self) -> segments::Count {
        (**self).count()
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        let part = (**self).get(index)?;
        Some(part.as_slice())
    }
    fn project(self, index: usize, range: Range<usize>) -> Option<Self::Part> {
        self.get(index)?.as_slice().get(range)
    }
}

impl<'a, 'd, Ranges: Copy + 'd> Policy<'d, Ranges>
    for &'a mut storage::Shared<resident::State<'d>>
{
    type Part = buffer::raw::Input<&'a mut storage::Shared<resident::State<'d>>, Range<usize>>;

    fn count(&self) -> segments::Count {
        segments::Count::new(u32::from(!self.is_empty()))
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        (index == 0 && !self.is_empty()).then_some((**self).as_ref())
    }
    fn project(self, index: usize, range: Range<usize>) -> Option<Self::Part> {
        buffer::raw::Input::from(self).project(index, range)
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Len(usize);

impl Len {
    pub const fn len(&self) -> usize {
        self.0
    }

    pub const fn is_empty(&self) -> bool {
        self.0 == 0
    }
}

impl AsRef<usize> for Len {
    fn as_ref(&self) -> &usize {
        &self.0
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    TooLarge { actual: usize, limit: usize },
    LengthMismatch { actual: usize, declared: usize },
    Overflow { current: usize, added: usize },
    InputFinished,
    SegmentMismatch,
    Credit(credit::Error),
}
