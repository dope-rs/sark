use crate::h1::{
    head::request::{Route, offers},
    switch,
};
use o3::buffer::{
    self, pool,
    pool::{CreateError, LayoutError, owners},
    write::{self, Commit, Sink as _, SpareExt as _, consume},
};

mod sealed;

#[derive(Clone, Copy)]
#[repr(C)]
pub(in crate::h1::head::request) struct Layout {
    pub(in crate::h1::head::request) method: u16,
    pub(in crate::h1::head::request) end: u16,
    pub(in crate::h1::head::request) head: u16,
    pub(in crate::h1::head::request) intent: switch::Intent,
}

impl Layout {
    pub(in crate::h1::head::request) const BYTES: usize = size_of::<Self>();
    const MAX: usize = (1 << 13) - 1;

    pub(in crate::h1::head::request) fn encode(self) -> [u8; Self::BYTES] {
        let [a, b] = self.method.to_ne_bytes();
        let [c, d] = self.end.to_ne_bytes();
        let [e, f] = self.head.to_ne_bytes();
        [a, b, c, d, e, f, self.intent as u8, 0]
    }
}

pub struct Pool {
    inner: pool::Pool,
}

impl Pool {
    pub fn try_new(slots: usize, capacity: usize) -> Result<Self, CreateError> {
        if capacity > Layout::MAX {
            return Err(CreateError::Layout(LayoutError::CapacityTooLarge));
        }
        Ok(Self {
            inner: pool::Pool::try_new(slots, capacity + Layout::BYTES)?,
        })
    }

    pub fn open(&self) -> Option<Open<'_>> {
        Some(Open {
            bytes: self.inner.borrow()?,
        })
    }

    pub fn slots(&self) -> usize {
        self.inner.slots()
    }

    pub fn available(&self) -> usize {
        self.inner.available()
    }
}

const _: () = assert!(size_of::<Layout>() == 8);
const _: () = assert!(size_of::<Pool>() == size_of::<usize>());

type Lease<'d> = pool::Span<owners::Plain<pool::Layout>, pool::Borrowed<'d>>;

pub struct Open<'d> {
    bytes: Lease<'d>,
}

impl<'d> Open<'d> {
    pub fn buffer(mut self, source: &[u8]) -> Result<Buf<'d>, consume::Error> {
        let mut out = self.bytes.spare();
        out.write_slices([[0; Layout::BYTES].as_slice(), source])?;
        Commit::commit(out);
        Ok(Buf { bytes: self.bytes })
    }

    pub fn seal(mut self, route: Route<&[u8]>) -> Result<Meta<'d>, consume::Error> {
        let method = route.method().as_bytes();
        let target = route.target().as_bytes();
        let layout = Layout {
            method: method.len() as u16,
            end: (method.len() + target.len()) as u16,
            head: 0,
            intent: route.transition(),
        };
        let mut out = self.bytes.spare();
        out.write_slices([layout.encode().as_slice(), method, target])?;
        if let Some(offers) = offers::View::from_route(route) {
            offers.write_into(&mut out)?;
        }
        Commit::commit(out);
        Ok(Meta {
            buf: Buf { bytes: self.bytes },
        })
    }
}

const _: () = assert!(size_of::<Open<'_>>() == 2 * size_of::<usize>());

pub struct Buf<'d> {
    bytes: Lease<'d>,
}

impl write::Sink for Buf<'_> {
    type Error = consume::Error;

    fn write_slice(&mut self, source: &[u8]) -> Result<(), Self::Error> {
        let mut out = self.bytes.spare();
        out.write_slice(source)?;
        Commit::commit(out);
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, sources: [&[u8]; N]) -> Result<(), Self::Error> {
        let mut out = self.bytes.spare();
        out.write_slices(sources)?;
        Commit::commit(out);
        Ok(())
    }
}

// SAFETY: the unique lease preserves its range and bytes through shared access;
// every Sink operation only appends to its initialized suffix.
unsafe impl buffer::raw::Source for Buf<'_> {}

const _: () = assert!(size_of::<Buf<'static>>() == 2 * size_of::<usize>());

impl AsRef<[u8]> for Buf<'_> {
    fn as_ref(&self) -> &[u8] {
        sealed::wire(self).1
    }
}

impl<'d> Buf<'d> {
    pub(in crate::h1::head::request) fn seal(mut self, layout: Layout) -> Meta<'d> {
        sealed::write(&mut self, layout);
        Meta { buf: self }
    }
}

/// Request-head authority retained for exactly one upstream response lifetime.
pub struct Meta<'d> {
    buf: Buf<'d>,
}

impl Meta<'_> {
    pub fn method(&self) -> &str {
        sealed::parts(self).0
    }

    pub fn target(&self) -> &str {
        sealed::parts(self).1
    }

    pub fn transition(&self) -> switch::Intent {
        sealed::layout(self).intent
    }

    pub fn select(
        &self,
        selected: &[u8],
    ) -> Result<Option<switch::Selection>, switch::UpgradeError> {
        sealed::offers(self)
            .map(|offers| switch::Selection::from_offers(offers, selected))
            .transpose()
    }
}

const _: () = assert!(size_of::<Meta<'static>>() == 2 * size_of::<usize>());
