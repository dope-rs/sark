use core::num::NonZero;

use o3::{buffer::segments, mem::Rejected};

pub mod admit;
pub mod ascii_u64;
pub mod credit;
pub mod flow;
pub mod ingress;
pub mod stream;

pub use ascii_u64::AsciiU64;
pub use flow::PushError;
pub use stream::{Buffer, Codec, Intake};

pub const DEFAULT_MAX_REQUEST_CHUNKS: usize = 4 * 1024;
pub const DEFAULT_MAX_CONNECTION_CHUNKS: usize = 16 * 1024;
pub const DEFAULT_BUILD_STEP_BUDGET: NonZero<usize> =
    NonZero::<usize>::MIN.saturating_add(4 * 1024 - 1);

pub enum Contiguous {}
pub enum Segmented {}

pub trait Release: Sized {
    fn release<O: credit::Origin>(
        loan: credit::raw::Loan<o3::mem::slot::Occupied<'_, Self>, O>,
    ) -> credit::Release<O>;
}

pub trait Policy<'d, Ranges: Copy + 'd>: sark_http::payload::response::Body<'d, Ranges> {
    type Part: AsRef<[u8]> + sark_http::payload::response::Body<'d, Ranges>;

    fn count(&self) -> o3::buffer::segments::Count;
    fn segment(&self, index: usize) -> Option<&[u8]>;
    fn project(self, index: usize, range: core::ops::Range<usize>) -> Option<Self::Part>;
}

impl<'a, 'd, I: Copy, R: Copy + 'd> Policy<'d, R>
    for &'a mut Option<o3::buffer::segments::raw::Data<'d, I, R>>
{
    type Part = o3::buffer::segments::raw::View<'a, 'd, R>;

    fn count(&self) -> o3::buffer::segments::Count {
        match (**self).as_ref() {
            Some(source) => o3::buffer::segments::Count::new(source.count().get()),
            None => o3::buffer::segments::Count::EMPTY,
        }
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        (**self).as_ref()?.into_iter().nth(index)
    }
    fn project(self, index: usize, range: core::ops::Range<usize>) -> Option<Self::Part> {
        o3::buffer::segments::raw::View::new(self.as_mut()?, index)?.project(range)
    }
}

impl<'a, 'frame, 'd, Ranges: Copy + 'd> Policy<'d, Ranges> for &'a mut &'frame [u8] {
    type Part = &'frame [u8];

    fn count(&self) -> o3::buffer::segments::Count {
        o3::buffer::segments::Count::new(u32::from(!self.is_empty()))
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        (index == 0 && !self.is_empty()).then_some(**self)
    }
    fn project(self, index: usize, range: core::ops::Range<usize>) -> Option<Self::Part> {
        if index != 0 || self.is_empty() {
            return None;
        }
        (**self).get(range)
    }
}

impl<'a, 'ranges, 'frame, 'd, N: o3::buffer::raw::Length, Ranges: Copy + 'd> Policy<'d, Ranges>
    for &'a mut o3::buffer::hold::raw::Set<'ranges, &'frame [u8], N>
{
    type Part = &'a [u8];

    fn count(&self) -> o3::buffer::segments::Count {
        (**self).count()
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        let part = (**self).get(index)?;
        Some(part.as_slice())
    }
    fn project(self, index: usize, range: core::ops::Range<usize>) -> Option<Self::Part> {
        self.get(index)?.as_slice().get(range)
    }
}

impl<'a, 'd, Ranges: Copy + 'd> Policy<'d, Ranges> for &'a mut o3::buffer::storage::Shared<o3::buffer::resident::State<'d>> {
    type Part =
        o3::buffer::raw::Input<&'a mut o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>, core::ops::Range<usize>>;

    fn count(&self) -> o3::buffer::segments::Count {
        o3::buffer::segments::Count::new(u32::from(!self.is_empty()))
    }
    fn segment(&self, index: usize) -> Option<&[u8]> {
        (index == 0 && !self.is_empty()).then_some((**self).as_ref())
    }
    fn project(self, index: usize, range: core::ops::Range<usize>) -> Option<Self::Part> {
        o3::buffer::raw::Input::from(self).project(index, range)
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Len(usize);

impl Len {
    pub const fn len(&self) -> usize {
        self.0
    }
}

#[repr(C)]
pub struct Body<
    'd,
    C: Codec<'d>,
    I: Copy = (),
    R: Copy = (),
    P: admit::Phase = admit::Open,
    A = <<C as Codec<'d>>::Buffer as Buffer<'d>>::Credit,
    B: admit::Extent = usize,
> {
    source: P::Storage<'d, C, I, R>,
    scan: <C::Buffer as Buffer<'d>>::Scan,
    length: P::Track<B>,
    account: A,
    marker: core::marker::PhantomData<fn(C, segments::raw::Data<'d, I, R>, P, B) -> (C, segments::raw::Data<'d, I, R>, P, B)>,
}
impl<'d, C: Codec<'d>, I: Copy, R: Copy, P: admit::Phase, A, B: admit::Extent>
    Body<'d, C, I, R, P, A, B>
{
    pub fn len(&self) -> usize {
        P::len::<B>(&self.length)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn scan(&mut self) -> &mut <C::Buffer as Buffer<'d>>::Scan {
        &mut self.scan
    }
}
impl<'d, C: Codec<'d>, I: Copy, R: Copy, A, B: admit::Extent> Body<'d, C, I, R, admit::Open, A, B> {
    pub fn max_body(&self) -> usize {
        self.length.bound()
    }
    pub fn discard(&mut self, len: usize) -> Result<(), Error> {
        self.length.try_advance(len)?.commit();
        Ok(())
    }
}
impl<'d, C: Codec<'d>, I: Copy, R: Copy, A> Body<'d, C, I, R, admit::Open, A, NonZero<usize>> {
    pub const fn declared(&self) -> NonZero<usize> {
        self.length.declared()
    }
}
impl<'d, C: Codec<'d>, I: Copy, R: Copy, P: admit::Phase, A: credit::Balance, B: admit::Extent>
    Release for Body<'d, C, I, R, P, A, B>
{
    fn release<O: credit::Origin>(
        loan: credit::raw::Loan<o3::mem::slot::Occupied<'_, Self>, O>,
    ) -> credit::Release<O> {
        let credit::raw::Loan { value, origin } = loan;
        let amount = credit::Balance::amount(value.account);
        drop(value);
        credit::Release::new(amount, origin)
    }
}
pub fn try_new<'d, C: Buffer<'d>, I: Copy, R: Copy, B: admit::Extent>(
    proof: admit::Track<admit::Finished, B>,
    source: segments::raw::Data<'d, I, R>,
) -> Result<
    Body<'d, C, I, R, admit::Buffered, C::Parts>,
    Rejected<(admit::Track<admit::Finished, B>, segments::raw::Data<'d, I, R>), Error>,
> {
    let len = proof.len();
    if let Err(error) = proof.try_storage(source.len().get()) {
        return Err(Rejected::new((proof, source), error));
    }
    let account = C::source_parts(&source);
    Ok(Body {
        source: C::from_source(source),
        length: len,
        scan: C::Scan::default(),
        account,
        marker: core::marker::PhantomData,
    })
}
pub fn try_empty<'d, C: Buffer<'d>, I: Copy, R: Copy, B: admit::Extent>(
    proof: admit::Track<admit::Finished, B>,
    scan: C::Scan,
) -> Result<
    Body<'d, C, I, R, admit::Buffered, C::Parts>,
    Rejected<admit::Track<admit::Finished, B>, Error>,
> {
    if let Err(error) = proof.try_storage(0) {
        return Err(Rejected::new(proof, error));
    }
    Ok(Body {
        source: C::empty::<I, R>(),
        length: proof.len(),
        scan,
        account: C::Parts::default(),
        marker: core::marker::PhantomData,
    })
}
pub fn empty<'a, 'd, C: Buffer<'d>, I: Copy, R: Copy>(
    output: o3::mem::slot::raw::Vacant<'a, Body<'d, C, I, R, admit::Buffered>>,
    _: admit::Empty,
) -> o3::mem::slot::Occupied<'a, Body<'d, C, I, R, admit::Buffered>> {
    output.insert(Body {
        source: C::empty::<I, R>(),
        length: 0,
        scan: C::Scan::default(),
        account: C::Credit::default(),
        marker: core::marker::PhantomData,
    })
}
impl<'d, C: Buffer<'d>, I: Copy, R: Copy, P, B: admit::Extent> Body<'d, C, I, R, P, C::Parts, B>
where
    P: admit::Phase<Storage<'d, C, I, R> = C::Storage<I, R>>,
{
    pub fn retained(&self) -> credit::Amount {
        C::retained::<I, R>(&self.source, self.len(), &self.account)
    }
    pub fn release_buffered(owner: o3::mem::slot::Occupied<'_, Self>) -> credit::Amount {
        let amount = owner.retained();
        drop(owner);
        amount
    }
}
impl<'d, I: Copy, R: Copy, A> Body<'d, Segmented, I, R, admit::Buffered, A> {
    pub fn into_source(self) -> Option<segments::raw::Data<'d, I, R>> {
        self.source
    }
    pub fn into_parts(self) -> (Option<segments::raw::Data<'d, I, R>>, usize) {
        (self.source, self.length)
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
